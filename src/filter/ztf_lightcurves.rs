//! ZTF filters read the light curve from ClickHouse, staged for each batch in a
//! Mongo collection their pipelines `$lookup` by candid. Only the alerts that
//! reach a filter's lookup are staged; see docs/clickhouse.md.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::Duration;

use futures::stream::{self, StreamExt, TryStreamExt};
use mongodb::bson::{doc, Bson, DateTime, Document};
use mongodb::options::IndexOptions;
use mongodb::{Collection, Database, IndexModel};
use serde_json::{Map, Value};
use tracing::instrument;

use crate::clickhouse::{
    photometry::objects_points,
    schema::{ZTF_FP_HISTS, ZTF_PRV_CANDIDATES, ZTF_PRV_NONDETECTIONS},
    ClickhouseClient, Table,
};
use crate::filter::ztf::HISTORY_WINDOW_DAYS;
use crate::filter::{FilterError, FilterWorkerError, LoadedFilter};

pub const LIGHTCURVES_COLLECTION: &str = "ZTF_filter_lightcurves";
const AUX_COLLECTION: &str = "ZTF_alerts_aux";
/// How long a batch's staged light curves outlive a worker that died mid-batch.
const STAGED_TTL: Duration = Duration::from_secs(3600);
const CONCURRENT_QUERIES: usize = 8;

const SERIES: [(&str, Table); 3] = [
    ("prv_candidates", ZTF_PRV_CANDIDATES),
    ("prv_nondetections", ZTF_PRV_NONDETECTIONS),
    ("fp_hists", ZTF_FP_HISTS),
];

/// How a filter reads the staged light curve.
#[derive(Debug, Clone, PartialEq)]
pub struct HistoryRead {
    /// Stages ahead of the filter's lookups. Lookups and `$addFields` drop no
    /// alert, so these decide which alerts need a light curve.
    prefix_len: usize,
    series: Vec<&'static str>,
}

fn is_aux_lookup(stage: &Document) -> bool {
    stage.get_document("$lookup").is_ok_and(|lookup| {
        lookup.get_str("from") == Ok(AUX_COLLECTION)
            && lookup.get_str("localField") == Ok("objectId")
            && lookup.get_str("as") == Ok("aux")
    })
}

/// Replaces references to `from`, or to a field under it, with `to`.
fn rename_field_refs(value: Bson, from: &str, to: &str) -> Bson {
    match value {
        Bson::String(s) if s == from || s.starts_with(&format!("{from}.")) => {
            Bson::String(format!("{to}{}", &s[from.len()..]))
        }
        Bson::Document(d) => Bson::Document(
            d.into_iter()
                .map(|(k, v)| (k, rename_field_refs(v, from, to)))
                .collect(),
        ),
        Bson::Array(a) => Bson::Array(
            a.into_iter()
                .map(|v| rename_field_refs(v, from, to))
                .collect(),
        ),
        other => other,
    }
}

/// Points a pipeline from `build_ztf_filter_pipeline` at the staged light
/// curves for the series it reads. `None` if it reads none.
pub fn read_history_from_lightcurves(pipeline: &mut Vec<Document>) -> Option<HistoryRead> {
    let at = pipeline.iter().position(is_aux_lookup)?;
    let mut aux_fields = pipeline
        .get(at + 1)?
        .get_document("$addFields")
        .ok()?
        .clone();
    if !aux_fields.contains_key("aux") {
        return None;
    }

    let mut lc_fields = doc! { "lc": Bson::Null };
    let mut projection = Document::new();
    let mut series = Vec::new();
    for (name, _) in SERIES {
        if let Some(value) = aux_fields.remove(name) {
            let value = rename_field_refs(value, &format!("$aux.{name}"), &format!("$lc.{name}"));
            lc_fields.insert(name, value);
            projection.insert(name, 1);
            series.push(name);
        }
    }
    if series.is_empty() {
        return None;
    }

    if let Ok(stages) = pipeline[at]
        .get_document_mut("$lookup")
        .and_then(|lookup| lookup.get_array_mut("pipeline"))
    {
        for stage in stages.iter_mut() {
            if let Some(project) = stage
                .as_document_mut()
                .and_then(|stage| stage.get_document_mut("$project").ok())
            {
                for name in &series {
                    project.remove(*name);
                }
            }
        }
    }

    let lc_stages = [
        doc! { "$lookup": {
            "from": LIGHTCURVES_COLLECTION,
            "localField": "_id",
            "foreignField": "_id",
            "as": "lc",
            "pipeline": [{ "$project": projection }],
        }},
        doc! { "$addFields": lc_fields },
    ];
    if aux_fields.keys().any(|key| key != "aux") {
        pipeline[at + 1] = doc! { "$addFields": aux_fields };
        pipeline.splice(at + 2..at + 2, lc_stages);
    } else {
        pipeline.splice(at..at + 2, lc_stages);
    }
    Some(HistoryRead {
        prefix_len: at,
        series,
    })
}

/// Rewrites each filter that reads history; returns how, by filter id.
pub fn read_filters_history_from_lightcurves(
    filters: &mut [LoadedFilter],
) -> HashMap<String, HistoryRead> {
    filters
        .iter_mut()
        .filter_map(|filter| {
            read_history_from_lightcurves(&mut filter.pipeline)
                .map(|read| (filter.id.clone(), read))
        })
        .collect()
}

fn with_candids(
    mut pipeline: Vec<Document>,
    candids: &[i64],
) -> Result<Vec<Document>, FilterError> {
    pipeline[0]
        .get_document_mut("$match")?
        .insert("_id", doc! { "$in": candids });
    pipeline.push(doc! { "$project": { "_id": 1 } });
    Ok(pipeline)
}

/// The queries whose results are the alerts reaching some filter's lookup, or
/// `None` if every alert does. Filters whose stages ahead of the lookup are all
/// `$match` share one query per head, as in `shared_aux`.
fn reaching_queries(
    candids: &[i64],
    filters: &[(&LoadedFilter, &HistoryRead)],
) -> Result<Option<Vec<Vec<Document>>>, FilterError> {
    let mut matches: Vec<(&[Document], Vec<Document>)> = Vec::new();
    let mut queries = Vec::new();
    for (filter, read) in filters {
        let prefix = &filter.pipeline[..read.prefix_len];
        let (head, cuts) = prefix.split_at(2.min(prefix.len()));
        let conditions: Option<Vec<Document>> = cuts
            .iter()
            .map(|stage| stage.get_document("$match").ok().cloned())
            .collect();
        match conditions {
            Some(conditions) if conditions.is_empty() => return Ok(None),
            Some(conditions) => {
                let condition = doc! { "$and": conditions };
                match matches.iter_mut().find(|(h, _)| *h == head) {
                    Some((_, any)) if !any.contains(&condition) => any.push(condition),
                    Some(_) => {}
                    None => matches.push((head, vec![condition])),
                }
            }
            None => queries.push(with_candids(prefix.to_vec(), candids)?),
        }
    }
    for (head, conditions) in matches {
        let mut pipeline = head.to_vec();
        pipeline.push(doc! { "$match": { "$or": conditions } });
        queries.push(with_candids(pipeline, candids)?);
    }
    Ok(Some(queries))
}

/// Columns of a ClickHouse row that aux points never had.
const NOT_POINT_FIELDS: [&str; 3] = ["objectId", "_version", "inserted_at"];

/// A ClickHouse row as a point in Mongo, shaped as aux stored it: absent
/// fields are left out rather than null.
fn point_document(row: &Map<String, Value>) -> Document {
    row.iter()
        .filter(|(key, value)| !value.is_null() && !NOT_POINT_FIELDS.contains(&key.as_str()))
        .filter_map(|(key, value)| Bson::try_from(value.clone()).ok().map(|v| (key.clone(), v)))
        .collect()
}

type RowsByObject = HashMap<String, Vec<Map<String, Value>>>;

/// Stages the light curves ZTF filters read.
pub struct LightcurveStager {
    photometry: ClickhouseClient,
    alerts: Collection<Document>,
    lightcurves: Collection<Document>,
}

impl LightcurveStager {
    pub async fn new(
        photometry: ClickhouseClient,
        db: &Database,
    ) -> Result<Self, mongodb::error::Error> {
        let lightcurves = db.collection::<Document>(LIGHTCURVES_COLLECTION);
        lightcurves
            .create_index(
                IndexModel::builder()
                    .keys(doc! { "created_at": 1 })
                    .options(IndexOptions::builder().expire_after(STAGED_TTL).build())
                    .build(),
            )
            .await?;
        Ok(Self {
            photometry,
            alerts: db.collection("ZTF_alerts"),
            lightcurves,
        })
    }

    async fn reaching_history(
        &self,
        candids: &[i64],
        filters: &[(&LoadedFilter, &HistoryRead)],
    ) -> Result<Vec<i64>, FilterError> {
        let Some(queries) = reaching_queries(candids, filters)? else {
            return Ok(candids.to_vec());
        };
        let reached: Vec<Vec<i64>> = stream::iter(queries)
            .map(|pipeline| async move {
                let documents: Vec<Document> =
                    self.alerts.aggregate(pipeline).await?.try_collect().await?;
                Ok::<_, FilterError>(
                    documents
                        .iter()
                        .filter_map(|document| document.get_i64("_id").ok())
                        .collect(),
                )
            })
            .buffer_unordered(CONCURRENT_QUERIES)
            .try_collect()
            .await?;
        let reached: BTreeSet<i64> = reached.into_iter().flatten().collect();
        Ok(reached.into_iter().collect())
    }

    /// Stages, for each alert of `candids` that reaches one of `filters`'
    /// lookups, the series those filters read over the window they read it.
    /// Returns the candids staged, for [`Self::clear`].
    #[instrument(skip_all, err, fields(n_alerts = candids.len(), n_filters = filters.len()))]
    pub async fn stage(
        &self,
        candids: &[i64],
        filters: &[(&LoadedFilter, &HistoryRead)],
    ) -> Result<Vec<i64>, FilterWorkerError> {
        if filters.is_empty() || candids.is_empty() {
            return Ok(Vec::new());
        }
        let reached = self.reaching_history(candids, filters).await?;
        if reached.is_empty() {
            return Ok(Vec::new());
        }

        let alerts: Vec<Document> = self
            .alerts
            .find(doc! { "_id": { "$in": &reached } })
            .projection(doc! { "objectId": 1, "candidate.jd": 1 })
            .await?
            .try_collect()
            .await?;
        let alerts: Vec<(i64, String, f64)> = alerts
            .iter()
            .filter_map(|alert| {
                Some((
                    alert.get_i64("_id").ok()?,
                    alert.get_str("objectId").ok()?.to_string(),
                    alert.get_document("candidate").ok()?.get_f64("jd").ok()?,
                ))
            })
            .collect();
        let Some(min_jd) = alerts.iter().map(|(_, _, jd)| *jd).reduce(f64::min) else {
            return Ok(Vec::new());
        };
        let window = HISTORY_WINDOW_DAYS as f64;
        let object_ids: Vec<&str> = alerts
            .iter()
            .map(|(_, object_id, _)| object_id.as_str())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();

        let series: BTreeSet<&str> = filters
            .iter()
            .flat_map(|(_, read)| read.series.iter().copied())
            .collect();
        let rows: Vec<(&str, RowsByObject)> = futures::future::try_join_all(
            SERIES
                .iter()
                .filter(|(name, _)| series.contains(name))
                .map(|(name, table)| {
                    let object_ids = &object_ids;
                    async move {
                        objects_points::<Map<String, Value>>(
                            &self.photometry,
                            table,
                            &[],
                            object_ids,
                            Some(min_jd - window),
                        )
                        .await
                        .map(|rows| (*name, rows))
                    }
                }),
        )
        .await?;

        let now = DateTime::now();
        let documents: Vec<Document> = alerts
            .iter()
            .map(|(candid, object_id, alert_jd)| {
                let mut document = doc! { "_id": candid, "created_at": now };
                for (name, by_object) in &rows {
                    let points: Vec<Document> = by_object
                        .get(object_id)
                        .into_iter()
                        .flatten()
                        .filter(|row| {
                            row.get("jd")
                                .and_then(Value::as_f64)
                                .is_some_and(|jd| alert_jd - jd < window && jd <= *alert_jd)
                        })
                        .map(point_document)
                        .collect();
                    document.insert(*name, points);
                }
                document
            })
            .collect();
        let staged: Vec<i64> = alerts.iter().map(|(candid, _, _)| *candid).collect();

        // A redelivered batch may find its own leftovers.
        self.clear(&staged).await?;
        self.lightcurves
            .insert_many(documents)
            .ordered(false)
            .await?;
        Ok(staged)
    }

    pub async fn clear(&self, staged: &[i64]) -> Result<(), mongodb::error::Error> {
        if !staged.is_empty() {
            self.lightcurves
                .delete_many(doc! { "_id": { "$in": staged } })
                .await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::filter::build_ztf_filter_pipeline;
    use crate::utils::enums::Survey;

    async fn ztf_pipeline(filter: serde_json::Value) -> Vec<Document> {
        let filter: Vec<serde_json::Value> = serde_json::from_value(filter).unwrap();
        let permissions = HashMap::from([(Survey::Ztf, vec![1])]);
        build_ztf_filter_pipeline(&filter, &permissions)
            .await
            .unwrap()
    }

    fn lookups(pipeline: &[Document]) -> Vec<String> {
        pipeline
            .iter()
            .filter_map(|stage| stage.get_document("$lookup").ok())
            .filter_map(|lookup| lookup.get_str("from").ok().map(str::to_string))
            .collect()
    }

    #[tokio::test]
    async fn history_moves_to_the_staged_collection() {
        let mut pipeline = ztf_pipeline(serde_json::json!([
            { "$match": { "candidate.drb": { "$gt": 0.5 } } },
            { "$match": { "prv_candidates.0": { "$exists": true } } },
            { "$project": { "objectId": 1 } },
        ]))
        .await;
        let read = read_history_from_lightcurves(&mut pipeline).unwrap();
        assert_eq!(read.series, vec!["prv_candidates"]);
        assert_eq!(read.prefix_len, 3);
        assert_eq!(lookups(&pipeline), vec![LIGHTCURVES_COLLECTION]);
        let rendered = format!("{pipeline:?}");
        assert!(rendered.contains("$lc.prv_candidates"));
        assert!(!rendered.contains("$aux.prv_candidates"));
    }

    #[tokio::test]
    async fn aux_keeps_the_fields_that_are_not_history() {
        let mut pipeline = ztf_pipeline(serde_json::json!([
            { "$match": { "cross_matches.0": { "$exists": true }, "fp_hists.0": { "$exists": true } } },
            { "$project": { "objectId": 1 } },
        ]))
        .await;
        read_history_from_lightcurves(&mut pipeline).unwrap();
        assert_eq!(
            lookups(&pipeline),
            vec![AUX_COLLECTION, LIGHTCURVES_COLLECTION]
        );
        let aux_lookup = pipeline.iter().find(|stage| is_aux_lookup(stage)).unwrap();
        let rendered = format!("{aux_lookup:?}");
        assert!(rendered.contains("cross_matches"));
        assert!(!rendered.contains("fp_hists"));
    }

    #[tokio::test]
    async fn a_filter_without_history_is_left_alone() {
        let original = ztf_pipeline(serde_json::json!([
            { "$match": { "cross_matches.0": { "$exists": true } } },
            { "$project": { "objectId": 1 } },
        ]))
        .await;
        let mut pipeline = original.clone();
        assert!(read_history_from_lightcurves(&mut pipeline).is_none());
        assert_eq!(pipeline, original);
    }

    #[tokio::test]
    async fn match_only_cuts_share_one_query() {
        let filter = |id: &str, pipeline: Vec<Document>| LoadedFilter {
            id: id.to_string(),
            name: id.to_string(),
            permissions: HashMap::new(),
            pipeline,
            reads_track: false,
        };
        let mut a = ztf_pipeline(serde_json::json!([
            { "$match": { "candidate.drb": { "$gt": 0.5 } } },
            { "$match": { "prv_candidates.0": { "$exists": true } } },
            { "$project": { "objectId": 1 } },
        ]))
        .await;
        let mut b = ztf_pipeline(serde_json::json!([
            { "$match": { "candidate.magpsf": { "$lt": 19 } } },
            { "$match": { "fp_hists.0": { "$exists": true } } },
            { "$project": { "objectId": 1 } },
        ]))
        .await;
        let (ra, rb) = (
            read_history_from_lightcurves(&mut a).unwrap(),
            read_history_from_lightcurves(&mut b).unwrap(),
        );
        let (fa, fb) = (filter("a", a), filter("b", b));
        let queries = reaching_queries(&[1, 2], &[(&fa, &ra), (&fb, &rb)])
            .unwrap()
            .unwrap();
        assert_eq!(queries.len(), 1);
        let rendered = format!("{:?}", queries[0]);
        assert!(rendered.contains("$or"));
        assert!(rendered.contains("candidate.drb") && rendered.contains("candidate.magpsf"));

        // A filter that reads history before any cut needs every alert.
        let mut c = ztf_pipeline(serde_json::json!([
            { "$match": { "prv_candidates.0": { "$exists": true } } },
            { "$project": { "objectId": 1 } },
        ]))
        .await;
        let rc = read_history_from_lightcurves(&mut c).unwrap();
        let fc = filter("c", c);
        assert!(reaching_queries(&[1, 2], &[(&fa, &ra), (&fc, &rc)])
            .unwrap()
            .is_none());
    }
}
