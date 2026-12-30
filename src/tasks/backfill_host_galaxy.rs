//! Fill in `host_galaxy` on a survey's `alerts_aux` records, and its copy
//! (`properties.hosted`, `properties.best_host`) on their alerts.
//!
//! Association is a pure function of the galaxy cross-matches already stored on
//! each record, so this reads `cross_matches` rather than re-querying the
//! catalogs. Records written before `host_galaxy.enabled` was turned on, or
//! before the galaxy catalogs were added to `crossmatch.<survey>`, have no field
//! at all; a change to the scoring parameters instead leaves a stale one.
//!
//! A record whose cross-matches predate the galaxy catalogs needs
//! `reprocess_crossmatch` over NED and LSDR10 first: without those entries there
//! is nothing to associate against and this writes an empty association.
//!
//! Records are read as raw documents rather than deserialized into a typed
//! struct, because the collection contains records whose `coordinates` or
//! `cross_matches` are not the shape the current code expects. Typed, one of
//! those ends the whole run on a deserialization error; here it is counted,
//! named in the log, and left without a `host_galaxy`.

use super::context::TaskContext;
use super::ledger::{MutationTarget, Operation};
use crate::conf::CatalogXmatchConfig;
use crate::utils::{
    db::{index_cuts, merge_filters, shard_filters},
    enums::Survey,
    host::{self, HostGalaxyAssociation, HostGalaxyConfig, HostSummary, StoredHostCandidate},
    spatial::get_opt_f64_from_doc,
};
use futures::{StreamExt, TryStreamExt};
use mongodb::{
    bson::{doc, from_bson, to_bson, Bson, Document},
    options::{Hint, UpdateManyModel, UpdateOneModel, WriteModel},
    Namespace,
};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tokio::task::JoinSet;
use utoipa::ToSchema;

/// Stable identifier for this task type.
pub const TASK_TYPE: &str = "backfill_host_galaxy";

const MAX_BATCH_SIZE: usize = 100_000;
const MAX_PROCESSES: usize = 64;
const QUEUE_MULTIPLIER: usize = 2;
/// Sample size for the preflight check that the galaxy catalogs are present.
const CATALOG_PROBE_SAMPLE: i64 = 1_000;
/// How many records to scan between progress publishes.
const PROGRESS_EVERY: u64 = 50_000;
const NO_HOST_RANGES: usize = 4_096;
const SCAN_PAGE: i64 = 1_000;

fn default_batch_size() -> usize {
    5_000
}

fn default_processes() -> usize {
    4
}

fn default_scan_shards() -> usize {
    1
}

/// What a client may ask for.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct BackfillHostGalaxyParams {
    pub survey: Survey,
    /// Records accumulated per worker before a bulk write.
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Parallel association workers.
    #[serde(default = "default_processes")]
    pub processes: usize,
    #[serde(default = "default_scan_shards")]
    pub scan_shards: usize,
    #[serde(default)]
    pub no_host_pass: bool,
    /// Skip records that already carry a `host_galaxy`, which makes an
    /// interrupted run resumable. Leave it off to rescore everything after a
    /// change to the association parameters.
    #[serde(default)]
    pub skip_existing: bool,
    /// Only records with a Legacy row lacking r flux and `nobs_r`, re-read from its catalog first.
    #[serde(default)]
    pub refresh_without_r: bool,
    /// Every record, with NED and Legacy rows missing a projection column re-read from their catalog first.
    #[serde(default)]
    pub refresh_missing_columns: bool,
    /// Report what would be written without writing it.
    #[serde(default)]
    pub dry_run: bool,
    /// Only these records, rather than the whole collection.
    #[serde(default)]
    pub object_ids: Vec<String>,
}

impl BackfillHostGalaxyParams {
    pub fn validate_params(&self) -> Result<(), String> {
        if self.batch_size == 0 || self.batch_size > MAX_BATCH_SIZE {
            return Err(format!("batch_size must be between 1 and {MAX_BATCH_SIZE}"));
        }
        if self.processes == 0 || self.processes > MAX_PROCESSES {
            return Err(format!("processes must be between 1 and {MAX_PROCESSES}"));
        }
        if self.scan_shards == 0 || self.scan_shards > MAX_PROCESSES {
            return Err(format!("scan_shards must be between 1 and {MAX_PROCESSES}"));
        }
        if self.no_host_pass && (self.skip_existing || !self.object_ids.is_empty()) {
            return Err(
                "no_host_pass needs every record scanned, not skip_existing or object_ids"
                    .to_string(),
            );
        }
        if self.no_host_pass && self.refresh_without_r {
            return Err(
                "no_host_pass needs every record scanned, not refresh_without_r".to_string(),
            );
        }
        if self.refresh_without_r && self.refresh_missing_columns {
            return Err(
                "refresh_missing_columns already re-reads the rows refresh_without_r selects"
                    .to_string(),
            );
        }
        Ok(())
    }
}

/// `coordinates.radec_geojson.coordinates` is `[ra - 180, dec]`.
///
/// `None` for a record whose position is missing, the wrong shape, or not
/// finite, which is a record this task leaves alone rather than one that ends
/// the run.
fn position(record: &Document) -> Option<(f64, f64)> {
    let point = record
        .get_document("coordinates")
        .ok()?
        .get_document("radec_geojson")
        .ok()?
        .get_array("coordinates")
        .ok()?;
    let [ra, dec] = point.as_slice() else {
        return None;
    };
    let (ra, dec) = (ra.as_f64()? + 180.0, dec.as_f64()?);
    (ra.is_finite() && dec.is_finite()).then_some((ra, dec))
}

/// The galaxy catalogs' rows off a raw `cross_matches`, or `None` if the field
/// is not the shape association expects.
///
/// An absent `cross_matches` is an empty map rather than a rejection: a record
/// that has never been crossmatched has no host to find, and that is a fact
/// about the record, not a defect in it.
fn galaxy_matches(
    cross_matches: Option<Bson>,
    catalogs: &[&str],
) -> Option<HashMap<String, Vec<Document>>> {
    let mut cross_matches = match cross_matches {
        None => return Some(HashMap::new()),
        Some(Bson::Document(cross_matches)) => cross_matches,
        Some(_) => return None,
    };
    let mut matches = HashMap::new();
    for catalog in catalogs {
        let Some(rows) = cross_matches.remove(*catalog) else {
            continue;
        };
        let Bson::Array(rows) = rows else {
            return None;
        };
        let rows = rows
            .into_iter()
            .map(|row| match row {
                Bson::Document(row) => Some(row),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()?;
        matches.insert(catalog.to_string(), rows);
    }
    Some(matches)
}

/// What the enrichment workers copy from `host_galaxy` onto each alert.
fn alert_host_fields(
    survey: &Survey,
    best_host: Option<&StoredHostCandidate>,
) -> Result<Document, mongodb::bson::ser::Error> {
    let mut fields = doc! { "properties.hosted": best_host.is_some() };
    if matches!(survey, Survey::Ztf | Survey::Lsst) {
        let best_host = best_host.map(HostSummary::from);
        fields.insert("properties.best_host", to_bson(&best_host)?);
    }
    Ok(fields)
}

fn failed(e: impl std::fmt::Display) -> super::TaskError {
    super::TaskError::Failed(e.to_string())
}

#[derive(Clone, Copy)]
enum StaleRow {
    WithoutR,
    MissingColumns,
}

#[derive(Clone)]
struct RowRefresh {
    catalog: String,
    collection: mongodb::Collection<Document>,
    projection: Document,
    stale: StaleRow,
}

fn missing_column(row: &Document, projection: &Document) -> bool {
    projection.iter().any(|(name, include)| {
        name != "_id"
            && !matches!(
                include,
                Bson::Int32(0) | Bson::Int64(0) | Bson::Boolean(false)
            )
            && !row.contains_key(name)
    })
}

fn without_r(row: &Document, star_types: &[String]) -> bool {
    let star = row
        .get_str("objtype")
        .is_ok_and(|t| star_types.iter().any(|s| s.eq_ignore_ascii_case(t)));
    !star
        && !row.contains_key("nobs_r")
        && !get_opt_f64_from_doc(row, "flux_r").is_some_and(|f| f > 0.0)
}

fn without_r_filter(catalog: &str, star_types: &[String]) -> Document {
    doc! { format!("cross_matches.{catalog}"): { "$elemMatch": {
        "nobs_r": { "$exists": false },
        "flux_r": { "$not": { "$gt": 0 } },
        "objtype": { "$nin": star_types.to_vec() },
    } } }
}

async fn refresh_rows(
    refreshes: &[RowRefresh],
    star_types: &[String],
    matches: &mut HashMap<String, Vec<Document>>,
) -> Result<(Document, Vec<Bson>), mongodb::error::Error> {
    let mut set = Document::new();
    let mut array_filters = Vec::new();
    for refresh in refreshes {
        let Some(rows) = matches.get_mut(&refresh.catalog) else {
            continue;
        };
        let ids: Vec<Bson> = rows
            .iter()
            .filter(|row| match refresh.stale {
                StaleRow::WithoutR => without_r(row, star_types),
                StaleRow::MissingColumns => missing_column(row, &refresh.projection),
            })
            .filter_map(|row| row.get("_id").cloned())
            .collect();
        if ids.is_empty() {
            continue;
        }
        let sources: HashMap<String, Document> = refresh
            .collection
            .find(doc! { "_id": { "$in": ids } })
            .projection(refresh.projection.clone())
            .await?
            .try_collect::<Vec<Document>>()
            .await?
            .into_iter()
            .filter_map(|mut source| Some((source.remove("_id")?.to_string(), source)))
            .collect();
        let mut assigned = HashSet::new();
        for row in rows.iter_mut() {
            let Some(id) = row.get("_id").cloned() else {
                continue;
            };
            let Some(source) = sources.get(&id.to_string()) else {
                continue;
            };
            let first = assigned.insert(id.to_string());
            let k = array_filters.len();
            let mut added = false;
            for (name, value) in source {
                if row.contains_key(name) {
                    continue;
                }
                if first {
                    set.insert(
                        format!("cross_matches.{}.$[r{k}].{name}", refresh.catalog),
                        value.clone(),
                    );
                }
                row.insert(name.clone(), value.clone());
                added = true;
            }
            if first && added {
                array_filters.push(Bson::Document(doc! { format!("r{k}._id"): id }));
            }
        }
    }
    Ok((set, array_filters))
}

/// Warn when no sampled record carries a shape column, which produces a run
/// that writes empty associations over the whole collection.
///
/// A bare `cross_matches.NED` is not enough: that key predates host association
/// and its rows were projected without `Diam`, so they carry no extent to score.
async fn probe_catalogs(
    ctx: &TaskContext,
    collection: &mongodb::Collection<Document>,
    config: &HostGalaxyConfig,
) {
    let present = vec![
        doc! { format!("cross_matches.{}.Diam", config.ned_catalog): { "$exists": true } },
        doc! { format!("cross_matches.{}", config.ls_dr10_catalog): { "$exists": true } },
        doc! { format!("cross_matches.{}", config.ls_dr9_catalog): { "$exists": true } },
    ];
    let found = collection
        .aggregate(vec![
            doc! { "$sample": { "size": CATALOG_PROBE_SAMPLE } },
            doc! { "$match": { "$or": present } },
            doc! { "$limit": 1 },
        ])
        .await;
    match found {
        Ok(mut cursor) => match cursor.try_next().await {
            Ok(None) => ctx.warn(format!(
                "none of {} sampled records carry {}.Diam, {} or {}; run reprocess_crossmatch over \
                 the galaxy catalogs first, or every association will be empty",
                CATALOG_PROBE_SAMPLE, config.ned_catalog, config.ls_dr10_catalog, config.ls_dr9_catalog
            )),
            Ok(Some(_)) => {}
            Err(e) => ctx.warn(format!("catalog probe failed, continuing: {e}")),
        },
        Err(e) => ctx.warn(format!("catalog probe failed, continuing: {e}")),
    }
}

/// Associate and write one worker's share of the stream.
#[allow(clippy::too_many_arguments)]
async fn worker(
    ctx: TaskContext,
    rx: async_channel::Receiver<Document>,
    client: mongodb::Client,
    aux_ns: Namespace,
    alerts_ns: Namespace,
    config: HostGalaxyConfig,
    xmatch_configs: Vec<CatalogXmatchConfig>,
    survey: Survey,
    batch_size: usize,
    dry_run: bool,
    no_host_pass: bool,
    refreshes: Vec<RowRefresh>,
) -> Result<(u64, u64, u64), super::TaskError> {
    let catalogs: Vec<&str> = [
        config.ned_catalog.as_str(),
        config.ls_dr10_catalog.as_str(),
        config.ls_dr9_catalog.as_str(),
        config.desi_catalog.as_str(),
    ]
    .into_iter()
    .chain(config.deep_fields.iter().map(|d| d.catalog.as_str()))
    .collect();
    // Photometry is read from the same database the records come from.
    let db = client.database(&aux_ns.db);
    let mut batch: Vec<WriteModel> = Vec::with_capacity(2 * batch_size);
    let mut pending = 0u64;
    let mut pending_aux = 0u64;
    let mut written = 0u64;
    let mut alert_objects = 0u64;
    let mut unreadable = 0u64;
    // Named in the log, but only the first few: a systematic problem would
    // otherwise write one line per record into the run's logs.
    let say = |ctx: &TaskContext, unreadable: u64, msg: String| {
        if unreadable <= 5 {
            ctx.warn(msg);
        }
    };

    while let Ok(mut record) = rx.recv().await {
        let Some(object_id) = record.remove("_id") else {
            continue;
        };
        let stored = record
            .remove("host_galaxy")
            .and_then(|stored| from_bson::<HostGalaxyAssociation>(stored).ok());
        let Some((ra, dec)) = position(&record) else {
            unreadable += 1;
            say(
                &ctx,
                unreadable,
                format!("{object_id}: unreadable coordinates, left without host_galaxy"),
            );
            continue;
        };
        let Some(mut matches) = galaxy_matches(record.remove("cross_matches"), &catalogs) else {
            unreadable += 1;
            say(
                &ctx,
                unreadable,
                format!("{object_id}: unreadable cross_matches, left without host_galaxy"),
            );
            continue;
        };
        let (mut set, array_filters) =
            refresh_rows(&refreshes, &config.star_type_values, &mut matches)
                .await
                .map_err(failed)?;
        let object_name = match &object_id {
            Bson::String(name) => name.clone(),
            other => other.to_string(),
        };
        // `enabled` is checked once up front, so this is always `Some`.
        let Some(association) = host::associate_with_photometry(
            ra,
            dec,
            &matches,
            &config,
            &xmatch_configs,
            &survey,
            &object_name,
            &db,
        )
        .await
        else {
            continue;
        };
        let changed = stored.as_ref() != Some(&association) || !set.is_empty();
        if !changed && association.best_host.is_none() {
            continue;
        }
        let encode = || -> Result<_, mongodb::bson::ser::Error> {
            Ok((
                to_bson(&association)?,
                alert_host_fields(&survey, association.best_host.as_ref())?,
            ))
        };
        let (value, alert_fields) = match encode() {
            Ok(v) => v,
            Err(e) => {
                unreadable += 1;
                say(
                    &ctx,
                    unreadable,
                    format!("{object_id}: failed to encode the association, skipping: {e}"),
                );
                continue;
            }
        };
        if changed {
            set.insert("host_galaxy", value);
            let update = if array_filters.is_empty() {
                UpdateOneModel::builder()
                    .namespace(aux_ns.clone())
                    .filter(doc! { "_id": object_id.clone() })
                    .update(doc! { "$set": set })
                    .build()
            } else {
                UpdateOneModel::builder()
                    .namespace(aux_ns.clone())
                    .filter(doc! { "_id": object_id.clone() })
                    .update(doc! { "$set": set })
                    .array_filters(array_filters)
                    .build()
            };
            batch.push(WriteModel::UpdateOne(update));
            pending_aux += 1;
        }
        let differs: Vec<Document> = alert_fields
            .iter()
            .map(|(field, value)| doc! { field.as_str(): { "$ne": value.clone() } })
            .collect();
        // Alerts not enriched yet have no `properties` to complete.
        let mut alerts_filter =
            doc! { "objectId": object_id, "properties": { "$type": "object" }, "$or": differs };
        if no_host_pass && association.best_host.is_none() {
            alerts_filter.insert("properties.hosted", true);
        }
        batch.push(WriteModel::UpdateMany(
            UpdateManyModel::builder()
                .namespace(alerts_ns.clone())
                .filter(alerts_filter)
                .update(doc! { "$set": alert_fields })
                .build(),
        ));
        pending += 1;

        if pending >= batch_size as u64 {
            // Checked at the batch boundary: each association is independently
            // correct, so stopping here leaves a state that is easy to describe
            // -- some records scored, the rest untouched.
            if ctx.is_canceled() {
                ctx.warn(format!(
                    "canceled after writing {written} record(s) in this worker; what is \
                     written stays, and re-running with skip_existing resumes"
                ));
                return Err(super::TaskError::Canceled);
            }
            if dry_run {
                batch.clear();
            } else {
                client
                    .bulk_write(std::mem::take(&mut batch))
                    .ordered(false)
                    .await
                    .map_err(failed)?;
            }
            written += std::mem::take(&mut pending_aux);
            alert_objects += std::mem::take(&mut pending);
        }
    }

    if !batch.is_empty() {
        if !dry_run {
            client
                .bulk_write(batch)
                .ordered(false)
                .await
                .map_err(failed)?;
        }
        written += pending_aux;
        alert_objects += pending;
    }
    Ok((written, alert_objects, unreadable))
}

/// In `_id` order, so each page is dirtied once rather than once per alert.
async fn set_no_host(
    ctx: &TaskContext,
    alerts: &mongodb::Collection<Document>,
    survey: &Survey,
    concurrency: usize,
) -> (u64, Result<(), super::TaskError>) {
    let fields = match alert_host_fields(survey, None) {
        Ok(fields) => fields,
        Err(e) => return (0, Err(failed(e))),
    };
    let mut filter = doc! { "properties": { "$type": "object" } };
    if matches!(survey, Survey::Ztf | Survey::Lsst) {
        filter.insert(
            "$or",
            vec![
                doc! { "properties.hosted": Bson::Null },
                doc! { "properties.best_host": { "$exists": false } },
            ],
        );
    } else {
        filter.insert("properties.hosted", Bson::Null);
    }
    let estimated = alerts.estimated_document_count().await.unwrap_or(0);
    ctx.info(format!(
        "no-host pass: cutting {NO_HOST_RANGES} ranges on the _id index of {}",
        alerts.name()
    ));
    let cuts = match index_cuts(alerts, NO_HOST_RANGES, "_id", estimated).await {
        Ok(cuts) => cuts,
        Err(e) => return (0, Err(failed(e))),
    };
    let ranges = shard_filters("_id", &cuts);
    let total = ranges.len() as u64;
    let (done, modified) = (AtomicU64::new(0), AtomicU64::new(0));
    let result = futures::stream::iter(ranges.iter().map(|range| {
        let (filter, fields) = (merge_filters(&filter, range), fields.clone());
        let (done, modified) = (&done, &modified);
        async move {
            if ctx.is_canceled() {
                return Err(super::TaskError::Canceled);
            }
            let written = alerts
                .update_many(filter, doc! { "$set": fields })
                .hint(Hint::Keys(doc! { "_id": 1 }))
                .await
                .map_err(failed)?
                .modified_count;
            let m = modified.fetch_add(written, Ordering::Relaxed) + written;
            let d = done.fetch_add(1, Ordering::Relaxed) + 1;
            ctx.progress(
                d,
                total,
                format!("no-host pass: {d}/{total} ranges, {m} alert(s) set"),
            )
            .await;
            Ok(())
        }
    }))
    .buffer_unordered(concurrency)
    .try_collect::<Vec<()>>()
    .await
    .map(|_| ());
    (modified.load(Ordering::Relaxed), result)
}

pub async fn run(
    ctx: &TaskContext,
    params: BackfillHostGalaxyParams,
) -> Result<serde_json::Value, super::TaskError> {
    params
        .validate_params()
        .map_err(super::TaskError::InvalidParams)?;

    let config = ctx.config().host_galaxy.for_survey(&params.survey);
    if !config.enabled {
        // Running with it off would write an association from parameters the
        // pipeline is not using, which is worse than doing nothing.
        return Err(super::TaskError::InvalidParams(
            "host_galaxy.enabled is false in this deployment's config".to_string(),
        ));
    }

    let db = ctx.db().clone();
    let aux_name = format!("{}_alerts_aux", params.survey);
    let probe: mongodb::Collection<Document> = db.collection(&aux_name);
    probe_catalogs(ctx, &probe, &config).await;

    let aux_collection: mongodb::Collection<Document> = db.collection(&aux_name);
    let estimated = aux_collection.estimated_document_count().await.unwrap_or(0);
    ctx.info(format!(
        "associating hosts on {aux_name}: ~{estimated} record(s), {} worker(s){}",
        params.processes,
        if params.dry_run {
            " (dry run, nothing will be written)"
        } else {
            ""
        }
    ));

    let aux_ns = Namespace {
        db: db.name().to_string(),
        coll: aux_name.clone(),
    };
    let alerts_name = format!("{}_alerts", params.survey);
    let alerts_ns = Namespace {
        db: db.name().to_string(),
        coll: alerts_name.clone(),
    };
    let xmatch_configs = ctx
        .config()
        .crossmatch
        .get(&params.survey)
        .cloned()
        .unwrap_or_default();
    let refreshing = params.refresh_without_r || params.refresh_missing_columns;
    let stale = if params.refresh_missing_columns {
        StaleRow::MissingColumns
    } else {
        StaleRow::WithoutR
    };
    let mut refreshed_catalogs = vec![&config.ls_dr10_catalog, &config.ls_dr9_catalog];
    if params.refresh_missing_columns {
        refreshed_catalogs.push(&config.ned_catalog);
    }
    let refreshes: Vec<RowRefresh> = if refreshing {
        xmatch_configs
            .iter()
            .filter(|xmatch| refreshed_catalogs.contains(&&xmatch.catalog))
            .map(|xmatch| RowRefresh {
                catalog: xmatch.catalog.clone(),
                collection: db.collection(xmatch.collection.as_deref().unwrap_or(&xmatch.catalog)),
                projection: xmatch.projection.clone(),
                stale,
            })
            .collect()
    } else {
        Vec::new()
    };
    if refreshing && refreshes.is_empty() {
        return Err(super::TaskError::InvalidParams(format!(
            "none of {refreshed_catalogs:?} is crossmatched for {}",
            params.survey
        )));
    }
    let queue_capacity = params.processes * params.batch_size * QUEUE_MULTIPLIER;
    let (tx, rx) = async_channel::bounded::<Document>(queue_capacity);

    // Spawned so association runs in parallel: the task body itself is polled on one thread.
    let mut workers = JoinSet::new();
    for _ in 0..params.processes {
        workers.spawn(worker(
            ctx.clone(),
            rx.clone(),
            db.client().clone(),
            aux_ns.clone(),
            alerts_ns.clone(),
            config.clone(),
            xmatch_configs.clone(),
            params.survey.clone(),
            params.batch_size,
            params.dry_run,
            params.no_host_pass,
            refreshes.clone(),
        ));
    }
    drop(rx);

    let mut projection =
        doc! { "_id": 1, "coordinates.radec_geojson.coordinates": 1, "host_galaxy": 1 };
    for catalog in [
        &config.ned_catalog,
        &config.ls_dr10_catalog,
        &config.ls_dr9_catalog,
        &config.desi_catalog,
    ]
    .into_iter()
    .chain(config.deep_fields.iter().map(|d| &d.catalog))
    {
        projection.insert(format!("cross_matches.{catalog}"), 1);
    }

    let mut find_filter = if !params.object_ids.is_empty() {
        doc! { "_id": { "$in": params.object_ids.clone() } }
    } else if params.skip_existing {
        doc! { "host_galaxy": { "$exists": false } }
    } else {
        doc! {}
    };
    if params.refresh_without_r {
        let without_r: Vec<Document> = refreshes
            .iter()
            .map(|refresh| without_r_filter(&refresh.catalog, &config.star_type_values))
            .collect();
        find_filter.insert("$or", without_r);
    }

    let shards = if params.scan_shards > 1 {
        ctx.info(format!(
            "cutting {} shards on the _id index of {aux_name}",
            params.scan_shards
        ));
        let cuts = index_cuts(&aux_collection, params.scan_shards, "_id", estimated)
            .await
            .map_err(failed)?;
        shard_filters("_id", &cuts)
    } else {
        vec![Document::new()]
    };
    let fed = Arc::new(AtomicU64::new(0));
    let mut feeders = JoinSet::new();
    for shard in &shards {
        let (ctx, tx, fed) = (ctx.clone(), tx.clone(), Arc::clone(&fed));
        let (aux_collection, projection) = (aux_collection.clone(), projection.clone());
        let shard_filter = merge_filters(&find_filter, shard);
        feeders.spawn(async move {
            let mut after: Option<Bson> = None;
            loop {
                let filter = match after.take() {
                    Some(id) => merge_filters(&shard_filter, &doc! { "_id": { "$gt": id } }),
                    None => shard_filter.clone(),
                };
                // Read whole before blocking on the channel: an idle cursor dies with its session.
                let page = aux_collection
                    .find(filter)
                    // Only the galaxy catalogs' rows: `cross_matches` as a whole is
                    // every catalog the pipeline queries, which is far more BSON than
                    // association reads.
                    .projection(projection.clone())
                    .sort(doc! { "_id": 1 })
                    .hint(Hint::Keys(doc! { "_id": 1 }))
                    .limit(SCAN_PAGE)
                    .batch_size(SCAN_PAGE as u32)
                    .await
                    .map_err(failed)?
                    .try_collect::<Vec<Document>>()
                    .await
                    .map_err(failed)?;
                let last_page = (page.len() as i64) < SCAN_PAGE;
                after = page.last().and_then(|record| record.get("_id").cloned());
                for record in page {
                    if ctx.is_canceled() || tx.send(record).await.is_err() {
                        return Ok::<(), super::TaskError>(());
                    }
                    let n = fed.fetch_add(1, Ordering::Relaxed) + 1;
                    if n % PROGRESS_EVERY == 0 {
                        ctx.progress(n, estimated.max(n), format!("{n} record(s) scanned"))
                            .await;
                    }
                }
                if last_page {
                    return Ok(());
                }
            }
        });
    }
    drop(tx);

    let feed = async {
        while let Some(joined) = feeders.join_next().await {
            joined.map_err(failed)??;
        }
        Ok::<(), super::TaskError>(())
    };
    let work = async {
        let mut per_worker = Vec::with_capacity(params.processes);
        while let Some(joined) = workers.join_next().await {
            per_worker.push(joined.map_err(failed)??);
        }
        Ok::<_, super::TaskError>(per_worker)
    };
    let ((), per_worker) = futures::try_join!(feed, work)?;
    let fed = fed.load(Ordering::Relaxed);
    let total: u64 = per_worker.iter().map(|(written, _, _)| written).sum();
    let alert_objects: u64 = per_worker.iter().map(|(_, objects, _)| objects).sum();
    let unreadable: u64 = per_worker.iter().map(|(_, _, unreadable)| unreadable).sum();
    if unreadable > 0 {
        ctx.warn(format!(
            "{unreadable} record(s) were left without a host_galaxy because their coordinates \
             or cross_matches could not be read"
        ));
    }

    if !params.dry_run && total > 0 {
        ctx.record_mutation(
            MutationTarget {
                database: db.name().to_string(),
                collection: aux_name.clone(),
                catalog: None,
                survey: Some(params.survey.to_string().to_lowercase()),
            },
            if refreshing {
                Operation::Backfill
            } else {
                Operation::Recompute
            },
            doc! {
                "field": if refreshing {
                    let catalogs: Vec<String> = refreshes
                        .iter()
                        .map(|refresh| format!("cross_matches.{}", refresh.catalog))
                        .collect();
                    format!("{}, host_galaxy", catalogs.join(", "))
                } else {
                    "host_galaxy".to_string()
                },
                "scanned": fed as i64,
                "written": total as i64,
                "unreadable": unreadable as i64,
                "skip_existing": params.skip_existing,
                "refresh_without_r": params.refresh_without_r,
                "refresh_missing_columns": params.refresh_missing_columns,
            },
        )
        .await;
    }
    if !params.dry_run && alert_objects > 0 {
        ctx.record_mutation(
            MutationTarget {
                database: db.name().to_string(),
                collection: alerts_name,
                catalog: None,
                survey: Some(params.survey.to_string().to_lowercase()),
            },
            Operation::Recompute,
            doc! {
                "field": "properties.hosted, properties.best_host",
                "objects": alert_objects as i64,
            },
        )
        .await;
    }

    ctx.progress(
        fed,
        estimated.max(fed),
        format!(
            "{total} record(s) changed, alerts of {alert_objects} object(s) brought up to date"
        ),
    )
    .await;

    // After the mutation is recorded, so what was written is still accounted
    // for, but before reporting success. The feeder breaks on cancellation and
    // returns Ok, and a worker with fewer than `batch_size` records left
    // flushes its tail without reaching its own check, so every part of this
    // run can return Ok on a scan that stopped early.
    if ctx.is_canceled() {
        ctx.warn(format!(
            "canceled after associating {total} record(s) of {fed} scanned; what is \
             written stays, and re-running with skip_existing resumes"
        ));
        return Err(super::TaskError::Canceled);
    }

    let mut no_host_alerts = 0;
    if params.no_host_pass && !params.dry_run {
        let alerts: mongodb::Collection<Document> = db.collection(&alerts_ns.coll);
        let (modified, result) = set_no_host(ctx, &alerts, &params.survey, params.processes).await;
        no_host_alerts = modified;
        if modified > 0 {
            ctx.record_mutation(
                MutationTarget {
                    database: db.name().to_string(),
                    collection: alerts_ns.coll.clone(),
                    catalog: None,
                    survey: Some(params.survey.to_string().to_lowercase()),
                },
                Operation::Recompute,
                doc! {
                    "field": "properties.hosted, properties.best_host",
                    "no_host_alerts": modified as i64,
                },
            )
            .await;
        }
        result?;
    }

    Ok(serde_json::json!({
        "survey": params.survey.to_string(),
        "scanned": fed,
        "written": total,
        "alert_objects": alert_objects,
        "unreadable": unreadable,
        "no_host_alerts": no_host_alerts,
        "skip_existing": params.skip_existing,
        "dry_run": params.dry_run,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params() -> BackfillHostGalaxyParams {
        serde_json::from_value(serde_json::json!({ "survey": "ztf" })).unwrap()
    }

    #[test]
    fn writing_is_the_default_and_every_record_is_rescored() {
        // skip_existing off by default: a change to the scoring parameters
        // leaves a stale association rather than an absent one, so the useful
        // default is to rescore rather than to fill gaps.
        let p = params();
        assert!(!p.dry_run);
        assert!(!p.skip_existing);
        assert_eq!(p.batch_size, default_batch_size());
        assert_eq!(p.processes, default_processes());
        assert!(p.validate_params().is_ok());
    }

    #[test]
    fn the_concurrency_knobs_are_bounded() {
        let mut p = params();
        p.batch_size = 0;
        assert!(p.validate_params().is_err());
        p.batch_size = MAX_BATCH_SIZE + 1;
        assert!(p.validate_params().is_err());
        p.batch_size = default_batch_size();
        p.processes = 0;
        assert!(p.validate_params().is_err());
        p.processes = MAX_PROCESSES + 1;
        assert!(p.validate_params().is_err());
    }

    #[test]
    fn single_flight_is_keyed_by_survey() {
        let ztf =
            crate::tasks::single_flight_key(TASK_TYPE, &serde_json::json!({ "survey": "ztf" }));
        let lsst =
            crate::tasks::single_flight_key(TASK_TYPE, &serde_json::json!({ "survey": "lsst" }));
        assert!(ztf.is_some());
        assert_ne!(ztf, lsst, "two surveys must not block each other");
    }
}
