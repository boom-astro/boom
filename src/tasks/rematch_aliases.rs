use super::context::TaskContext;
use super::ledger::{MutationTarget, Operation};
use crate::alert::{mean_position, survey_ids_within, MAX_SURVEY_MATCHES, XMATCH_SURVEYS};
use crate::utils::{
    db::{index_cuts, merge_filters, shard_filters},
    enums::Survey,
    spatial::get_opt_f64_from_doc,
};
use futures::{StreamExt, TryStreamExt};
use mongodb::{
    bson::{doc, Bson, Document},
    options::{Hint, UpdateOneModel, WriteModel},
    Collection, Database, Namespace,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use utoipa::ToSchema;

pub const TASK_TYPE: &str = "rematch_aliases";

const STAGING_COLLECTION: &str = "aliases_rematch";
const MAX_CONCURRENCY: usize = 256;
const MAX_SCAN_SHARDS: usize = 64;
const PAGE: i64 = 1_000;

fn default_concurrency() -> usize {
    32
}

fn default_scan_shards() -> usize {
    8
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct RematchAliasesParams {
    /// Objects matched at once.
    #[serde(default = "default_concurrency")]
    pub concurrency: usize,
    /// Parallel scans when emptying aliases that no longer match.
    #[serde(default = "default_scan_shards")]
    pub scan_shards: usize,
    /// Count what would change without writing it.
    #[serde(default)]
    pub dry_run: bool,
}

impl RematchAliasesParams {
    pub fn validate_params(&self) -> Result<(), String> {
        if self.concurrency == 0 || self.concurrency > MAX_CONCURRENCY {
            return Err(format!(
                "concurrency must be between 1 and {MAX_CONCURRENCY}"
            ));
        }
        if self.scan_shards == 0 || self.scan_shards > MAX_SCAN_SHARDS {
            return Err(format!(
                "scan_shards must be between 1 and {MAX_SCAN_SHARDS}"
            ));
        }
        Ok(())
    }
}

fn failed(e: impl std::fmt::Display) -> super::TaskError {
    super::TaskError::Failed(e.to_string())
}

fn aux(db: &Database, survey: &Survey) -> Collection<Document> {
    db.collection(&format!("{survey}_alerts_aux"))
}

fn key(survey: &str, id: &str) -> String {
    format!("{survey}|{id}")
}

fn position(record: &Document) -> Option<(f64, f64)> {
    let detections: Vec<(f64, f64)> = record
        .get_array("prv_candidates")
        .into_iter()
        .flatten()
        .filter_map(Bson::as_document)
        .filter_map(|p| {
            Some((
                get_opt_f64_from_doc(p, "ra")?,
                get_opt_f64_from_doc(p, "dec")?,
            ))
        })
        .collect();
    mean_position(detections).or_else(|| {
        let coordinates = record
            .get_document("coordinates")
            .ok()?
            .get_document("radec_geojson")
            .ok()?
            .get_array("coordinates")
            .ok()?;
        Some((
            coordinates.first()?.as_f64()? + 180.0,
            coordinates.get(1)?.as_f64()?,
        ))
    })
}

fn ids<'a>(aliases: &'a Document, survey: &Survey) -> impl Iterator<Item = &'a str> {
    aliases
        .get_array(survey.as_str())
        .into_iter()
        .flatten()
        .filter_map(Bson::as_str)
}

fn keys_of(aliases: &Document) -> Vec<String> {
    let mut keys = Vec::new();
    for survey in XMATCH_SURVEYS.iter() {
        for id in ids(aliases, survey) {
            keys.push(key(survey.as_str(), id));
        }
    }
    keys
}

fn rebuilt(survey: &Survey, direct: &Document, linked: &[&Document]) -> Document {
    let mut aliases = Document::new();
    for target in XMATCH_SURVEYS.iter().filter(|s| *s != survey) {
        let mut found: Vec<&str> = Vec::new();
        for source in std::iter::once(direct).chain(linked.iter().copied()) {
            for id in ids(source, target) {
                if !found.contains(&id) {
                    found.push(id);
                }
            }
        }
        found.truncate(MAX_SURVEY_MATCHES);
        aliases.insert(target.as_str(), found);
    }
    aliases
}

fn same(stored: &Document, aliases: &Document) -> bool {
    XMATCH_SURVEYS
        .iter()
        .all(|s| ids(stored, s).collect::<HashSet<_>>() == ids(aliases, s).collect::<HashSet<_>>())
}

async fn page(
    collection: &Collection<Document>,
    filter: &Document,
    after: Option<&Bson>,
    projection: Document,
) -> Result<Vec<Document>, super::TaskError> {
    let filter = match after {
        Some(id) => merge_filters(filter, &doc! { "_id": { "$gt": id.clone() } }),
        None => filter.clone(),
    };
    collection
        .find(filter)
        .projection(projection)
        .sort(doc! { "_id": 1 })
        .hint(Hint::Keys(doc! { "_id": 1 }))
        .limit(PAGE)
        .batch_size(PAGE as u32)
        .await
        .map_err(failed)?
        .try_collect::<Vec<Document>>()
        .await
        .map_err(failed)
}

fn upsert_link(
    ns: &Namespace,
    survey: &Survey,
    id: &str,
    target: &Survey,
    ids: Vec<String>,
) -> WriteModel {
    let mut add = Document::new();
    add.insert(
        format!("aliases.{}", target.as_str()),
        doc! { "$each": ids },
    );
    WriteModel::UpdateOne(
        UpdateOneModel::builder()
            .namespace(ns.clone())
            .filter(doc! { "_id": key(survey.as_str(), id) })
            .update(doc! {
                "$setOnInsert": { "survey": survey.as_str(), "object": id },
                "$addToSet": add,
            })
            .upsert(true)
            .build(),
    )
}

async fn match_survey(
    ctx: &TaskContext,
    db: &Database,
    staging: &Namespace,
    survey: &Survey,
    targets: &[Survey],
    concurrency: usize,
) -> Result<u64, super::TaskError> {
    let collection = aux(db, survey);
    let target_collections: Vec<(Survey, Collection<Document>)> =
        targets.iter().map(|t| (t.clone(), aux(db, t))).collect();
    let estimated = collection.estimated_document_count().await.unwrap_or(0);
    let projection = doc! {
        "prv_candidates.ra": 1,
        "prv_candidates.dec": 1,
        "coordinates.radec_geojson.coordinates": 1,
    };
    let (mut after, mut scanned, mut matched) = (None, 0u64, 0u64);
    loop {
        if ctx.is_canceled() {
            return Err(super::TaskError::Canceled);
        }
        let records = page(&collection, &doc! {}, after.as_ref(), projection.clone()).await?;
        let last = (records.len() as i64) < PAGE;
        after = records.last().and_then(|r| r.get("_id").cloned());

        let target_collections = &target_collections;
        let found: Vec<(String, Vec<(Survey, Vec<String>)>)> = futures::stream::iter(
            records
                .iter()
                .filter_map(|r| Some((r.get_str("_id").ok()?, position(r)?))),
        )
        .map(|(id, (ra, dec))| async move {
            let mut matches = Vec::new();
            for (target, target_collection) in target_collections {
                let ids = survey_ids_within(survey, ra, dec, target, target_collection).await?;
                if !ids.is_empty() {
                    matches.push((target.clone(), ids));
                }
            }
            Ok::<_, mongodb::error::Error>((id.to_string(), matches))
        })
        .buffer_unordered(concurrency)
        .try_collect()
        .await
        .map_err(failed)?;

        let mut models = Vec::new();
        for (id, matches) in &found {
            for (target, ids) in matches {
                models.push(upsert_link(staging, survey, id, target, ids.clone()));
                for other in ids {
                    models.push(upsert_link(
                        staging,
                        target,
                        other,
                        survey,
                        vec![id.clone()],
                    ));
                }
            }
        }
        if !models.is_empty() {
            db.client()
                .bulk_write(models)
                .ordered(false)
                .await
                .map_err(failed)?;
        }

        scanned += records.len() as u64;
        matched += found.iter().filter(|(_, m)| !m.is_empty()).count() as u64;
        ctx.progress(
            scanned,
            estimated.max(scanned),
            format!("{survey}: {scanned} object(s) matched against the other surveys"),
        )
        .await;
        if last {
            return Ok(matched);
        }
    }
}

async fn write_survey(
    ctx: &TaskContext,
    db: &Database,
    staging: &Collection<Document>,
    survey: &Survey,
    dry_run: bool,
) -> Result<(u64, u64), super::TaskError> {
    let collection = aux(db, survey);
    let ns = collection.namespace();
    let range = doc! { "_id": {
        "$gte": key(survey.as_str(), ""),
        "$lt": format!("{}}}", survey.as_str()),
    } };
    let (mut after, mut linked, mut rewritten) = (None, 0u64, 0u64);
    loop {
        if ctx.is_canceled() {
            return Err(super::TaskError::Canceled);
        }
        let groups = page(
            staging,
            &range,
            after.as_ref(),
            doc! { "object": 1, "aliases": 1 },
        )
        .await?;
        let last = (groups.len() as i64) < PAGE;
        after = groups.last().and_then(|g| g.get("_id").cloned());

        let counterparts: Vec<String> = groups
            .iter()
            .filter_map(|g| g.get_document("aliases").ok())
            .flat_map(keys_of)
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();
        let neighbors: HashMap<String, Document> = staging
            .find(doc! { "_id": { "$in": counterparts } })
            .projection(doc! { "aliases": 1 })
            .await
            .map_err(failed)?
            .try_collect::<Vec<Document>>()
            .await
            .map_err(failed)?
            .into_iter()
            .filter_map(|d| {
                let aliases = d.get_document("aliases").ok()?.clone();
                Some((d.get_str("_id").ok()?.to_string(), aliases))
            })
            .collect();

        let objects: Vec<&str> = groups
            .iter()
            .filter_map(|g| g.get_str("object").ok())
            .collect();
        let stored: HashMap<String, Document> = collection
            .find(doc! { "_id": { "$in": objects } })
            .projection(doc! { "aliases": 1 })
            .await
            .map_err(failed)?
            .try_collect::<Vec<Document>>()
            .await
            .map_err(failed)?
            .into_iter()
            .filter_map(|d| {
                let aliases = d.get_document("aliases").cloned().unwrap_or_default();
                Some((d.get_str("_id").ok()?.to_string(), aliases))
            })
            .collect();

        let mut models = Vec::new();
        for group in &groups {
            let (Ok(id), Ok(direct)) = (group.get_str("object"), group.get_document("aliases"))
            else {
                continue;
            };
            let Some(current) = stored.get(id) else {
                continue;
            };
            let hops: Vec<&Document> = keys_of(direct)
                .iter()
                .filter_map(|k| neighbors.get(k))
                .collect();
            let aliases = rebuilt(survey, direct, &hops);
            linked += 1;
            if same(current, &aliases) {
                continue;
            }
            rewritten += 1;
            models.push(WriteModel::UpdateOne(
                UpdateOneModel::builder()
                    .namespace(ns.clone())
                    .filter(doc! { "_id": id })
                    .update(doc! { "$set": { "aliases": aliases }, "$inc": { "version": 1 } })
                    .build(),
            ));
        }
        if !dry_run && !models.is_empty() {
            db.client()
                .bulk_write(models)
                .ordered(false)
                .await
                .map_err(failed)?;
        }
        ctx.progress(
            linked,
            linked,
            format!("{survey}: {rewritten} of {linked} linked object(s) rewritten"),
        )
        .await;
        if last {
            return Ok((linked, rewritten));
        }
    }
}

async fn empty_unlinked(
    ctx: &TaskContext,
    db: &Database,
    staging: &Collection<Document>,
    survey: &Survey,
    scan_shards: usize,
    dry_run: bool,
) -> Result<u64, super::TaskError> {
    let collection = aux(db, survey);
    let with_aliases: Vec<Document> = XMATCH_SURVEYS
        .iter()
        .filter(|s| *s != survey)
        .map(|s| {
            let mut exists = Document::new();
            exists.insert(
                format!("aliases.{}.0", s.as_str()),
                doc! { "$exists": true },
            );
            exists
        })
        .collect();
    let filter = doc! { "$or": with_aliases };
    let empty = rebuilt(survey, &Document::new(), &[]);
    let estimated = collection
        .estimated_document_count()
        .await
        .map_err(failed)?;
    if estimated == 0 {
        return Ok(0);
    }
    let cuts = index_cuts(&collection, scan_shards, "_id", estimated)
        .await
        .map_err(failed)?;
    let shards = shard_filters("_id", &cuts);

    let emptied = futures::future::try_join_all(shards.iter().map(|shard| {
        let (collection, empty) = (&collection, &empty);
        let filter = merge_filters(&filter, shard);
        async move {
            let (mut after, mut emptied) = (None, 0u64);
            loop {
                if ctx.is_canceled() {
                    return Err(super::TaskError::Canceled);
                }
                let records = page(collection, &filter, after.as_ref(), doc! { "_id": 1 }).await?;
                let last = (records.len() as i64) < PAGE;
                after = records.last().and_then(|r| r.get("_id").cloned());

                let ids: Vec<&str> = records
                    .iter()
                    .filter_map(|r| r.get_str("_id").ok())
                    .collect();
                let keys: Vec<String> = ids.iter().map(|id| key(survey.as_str(), id)).collect();
                let kept: HashSet<String> = staging
                    .find(doc! { "_id": { "$in": keys } })
                    .projection(doc! { "_id": 1 })
                    .await
                    .map_err(failed)?
                    .try_collect::<Vec<Document>>()
                    .await
                    .map_err(failed)?
                    .iter()
                    .filter_map(|d| d.get_str("_id").ok().map(String::from))
                    .collect();
                let unlinked: Vec<&str> = ids
                    .into_iter()
                    .filter(|id| !kept.contains(&key(survey.as_str(), id)))
                    .collect();
                if !dry_run && !unlinked.is_empty() {
                    collection
                        .update_many(
                            doc! { "_id": { "$in": unlinked.clone() } },
                            doc! { "$set": { "aliases": empty.clone() }, "$inc": { "version": 1 } },
                        )
                        .await
                        .map_err(failed)?;
                }
                emptied += unlinked.len() as u64;
                if last {
                    return Ok::<u64, super::TaskError>(emptied);
                }
            }
        }
    }))
    .await?
    .into_iter()
    .sum();
    Ok(emptied)
}

pub async fn run(
    ctx: &TaskContext,
    params: RematchAliasesParams,
) -> Result<serde_json::Value, super::TaskError> {
    params
        .validate_params()
        .map_err(super::TaskError::InvalidParams)?;

    let db = ctx.db().clone();
    let staging: Collection<Document> = db.collection(STAGING_COLLECTION);
    staging.drop().await.map_err(failed)?;
    let staging_ns = staging.namespace();

    let drivers: Vec<Survey> = XMATCH_SURVEYS
        .iter()
        .filter(|s| **s != Survey::Ztf)
        .cloned()
        .collect();
    let mut summary = serde_json::Map::new();
    for (i, survey) in drivers.iter().enumerate() {
        let targets: Vec<Survey> = std::iter::once(Survey::Ztf)
            .chain(drivers[i + 1..].iter().cloned())
            .collect();
        ctx.info(format!("matching {survey} objects against {targets:?}"));
        let matched =
            match_survey(ctx, &db, &staging_ns, survey, &targets, params.concurrency).await?;
        summary.insert(format!("{survey}_matched"), matched.into());
    }

    for survey in XMATCH_SURVEYS.iter() {
        ctx.info(format!(
            "rebuilding {survey} aliases{}",
            if params.dry_run { " (dry run)" } else { "" }
        ));
        let (linked, rewritten) = write_survey(ctx, &db, &staging, survey, params.dry_run).await?;
        let emptied = empty_unlinked(
            ctx,
            &db,
            &staging,
            survey,
            params.scan_shards,
            params.dry_run,
        )
        .await?;
        ctx.info(format!(
            "{survey}: {linked} linked, {rewritten} rewritten, {emptied} emptied"
        ));
        summary.insert(
            survey.to_string(),
            serde_json::json!({ "linked": linked, "rewritten": rewritten, "emptied": emptied }),
        );
        if !params.dry_run && rewritten + emptied > 0 {
            ctx.record_mutation(
                MutationTarget {
                    database: db.name().to_string(),
                    collection: format!("{survey}_alerts_aux"),
                    catalog: None,
                    survey: Some(survey.to_string().to_lowercase()),
                },
                Operation::Recompute,
                doc! {
                    "field": "aliases",
                    "rewritten": rewritten as i64,
                    "emptied": emptied as i64,
                    "code_version": mongodb::bson::to_bson(&super::ledger::CodeVersion::current())
                        .unwrap_or(Bson::Null),
                },
            )
            .await;
        }
    }

    staging.drop().await.map_err(failed)?;
    summary.insert("dry_run".to_string(), params.dry_run.into());
    Ok(serde_json::Value::Object(summary))
}
