//! Copy ZTF light curves from `ZTF_alerts_aux` into ClickHouse: the history
//! from before the alert worker wrote to ClickHouse, and any points it dropped.
//! See docs/clickhouse.md.

use super::context::TaskContext;
use super::ledger::{MutationTarget, Operation};
use crate::alert::{photometry_rows, ZtfForcedPhot, ZtfPrvCandidate};
use crate::clickhouse::{
    schema::{ensure_tables, ZTF_TABLES},
    ClickhouseClient,
};
use futures::TryStreamExt;
use mongodb::bson::{doc, Document};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

/// Stable identifier for this task type.
pub const TASK_TYPE: &str = "clickhouse_backfill";

const AUX: &str = "ZTF_alerts_aux";
const MAX_BATCH_SIZE: usize = 10_000;
/// Aux holds each point's first copy, the one to keep, so it outranks every
/// copy the alert worker writes.
pub const BACKFILL_VERSION: u64 = u64::MAX;
/// Object ids named in the warning about objects that could not be read.
const SKIPPED_IDS_SHOWN: usize = 20;

fn default_batch_size() -> usize {
    500
}

/// What a client may ask for.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ClickhouseBackfillParams {
    /// Objects per ClickHouse insert.
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Start after this objectId. A canceled run logs the one to resume from.
    #[serde(default)]
    pub start_after: Option<String>,
}

impl ClickhouseBackfillParams {
    pub fn validate_params(&self) -> Result<(), String> {
        if self.batch_size == 0 || self.batch_size > MAX_BATCH_SIZE {
            return Err(format!("batch_size must be between 1 and {MAX_BATCH_SIZE}"));
        }
        Ok(())
    }
}

/// The light curves of one aux document.
#[derive(Deserialize)]
struct AuxLightCurves {
    #[serde(rename = "_id")]
    object_id: String,
    #[serde(default)]
    prv_candidates: Vec<ZtfPrvCandidate>,
    #[serde(default)]
    prv_nondetections: Vec<ZtfPrvCandidate>,
    #[serde(default)]
    fp_hists: Vec<ZtfForcedPhot>,
}

/// What [`copy_objects`] wrote, and the objects it could not read.
#[derive(Debug, Default, PartialEq)]
pub struct Copied {
    /// Rows per table, in `ZTF_TABLES` order.
    pub rows: [u64; 3],
    pub skipped: Vec<String>,
}

fn failed(e: impl std::fmt::Display) -> super::TaskError {
    super::TaskError::Failed(e.to_string())
}

/// Inserts every point of `docs`, one insert per table.
pub async fn copy_objects(ch: &ClickhouseClient, docs: &[Document]) -> Result<Copied, String> {
    let mut copied = Copied::default();
    let mut batch = vec![Vec::new(); ZTF_TABLES.len()];
    for aux in docs {
        let curves: AuxLightCurves = match mongodb::bson::from_document(aux.clone()) {
            Ok(curves) => curves,
            Err(_) => {
                copied
                    .skipped
                    .push(aux.get_str("_id").unwrap_or("(no _id)").to_string());
                continue;
            }
        };
        let rows = photometry_rows(
            &curves.object_id,
            BACKFILL_VERSION,
            &curves.prv_candidates,
            &curves.prv_nondetections,
            &curves.fp_hists,
        )
        .map_err(|e| format!("{}: {e}", curves.object_id))?;
        copied.rows[0] += curves.prv_candidates.len() as u64;
        copied.rows[1] += curves.prv_nondetections.len() as u64;
        copied.rows[2] += curves.fp_hists.len() as u64;
        for (all, one) in batch.iter_mut().zip(rows) {
            all.extend(one);
        }
    }
    for (table, rows) in ZTF_TABLES.iter().zip(batch) {
        if !rows.is_empty() {
            ch.insert_json_rows(table.name, rows)
                .await
                .map_err(|e| format!("{}: {e}", table.name))?;
        }
    }
    Ok(copied)
}

pub async fn run(
    ctx: &TaskContext,
    params: ClickhouseBackfillParams,
) -> Result<serde_json::Value, super::TaskError> {
    params
        .validate_params()
        .map_err(super::TaskError::InvalidParams)?;
    let ch = ClickhouseClient::new(&ctx.config().clickhouse).map_err(failed)?;
    ensure_tables(&ch, &ZTF_TABLES).await.map_err(failed)?;
    let aux = ctx.db().collection::<Document>(AUX);
    let total = aux.estimated_document_count().await.map_err(failed)?;

    let mut after = params.start_after.clone();
    let mut objects = 0u64;
    let mut copied = Copied::default();
    loop {
        if ctx.is_canceled() {
            ctx.warn(format!(
                "canceled; resume with start_after = {}",
                after.as_deref().unwrap_or("(none)")
            ));
            return Err(super::TaskError::Canceled);
        }
        let filter = match &after {
            Some(id) => doc! { "_id": { "$gt": id } },
            None => doc! {},
        };
        let docs: Vec<Document> = aux
            .find(filter)
            .projection(doc! { "prv_candidates": 1, "prv_nondetections": 1, "fp_hists": 1 })
            .sort(doc! { "_id": 1 })
            .limit(params.batch_size as i64)
            .await
            .map_err(failed)?
            .try_collect()
            .await
            .map_err(failed)?;
        let Some(last) = docs.last() else {
            break;
        };
        let last = last.get_str("_id").map_err(failed)?.to_string();
        let batch = copy_objects(&ch, &docs)
            .await
            .map_err(super::TaskError::Failed)?;
        for i in 0..3 {
            copied.rows[i] += batch.rows[i];
        }
        copied.skipped.extend(batch.skipped);
        objects += docs.len() as u64;
        after = Some(last);
        ctx.progress(objects, total.max(objects), "copying light curves")
            .await;
    }

    if !copied.skipped.is_empty() {
        let shown: Vec<&str> = copied
            .skipped
            .iter()
            .take(SKIPPED_IDS_SHOWN)
            .map(String::as_str)
            .collect();
        ctx.warn(format!(
            "{} object(s) skipped, their aux not readable as ZTF points: {}",
            copied.skipped.len(),
            shown.join(", ")
        ));
    }
    for (table, n) in ZTF_TABLES.iter().zip(copied.rows) {
        ctx.record_mutation(
            MutationTarget {
                database: format!("clickhouse:{}", ch.database()),
                collection: table.name.to_string(),
                catalog: None,
                survey: Some("ztf".to_string()),
            },
            Operation::Backfill,
            doc! { "rows": n as i64, "source": AUX },
        )
        .await;
    }
    let [detections, nondetections, forced] = copied.rows;
    ctx.info(format!(
        "copied {objects} objects: {detections} detections, {nondetections} non-detections, \
         {forced} forced photometry points"
    ));
    Ok(serde_json::json!({
        "objects": objects,
        "rows": {
            "prv_candidates": detections,
            "prv_nondetections": nondetections,
            "fp_hists": forced,
        },
        "skipped": copied.skipped.len(),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        alert::{AlertWorker, ZtfAlertWorker},
        clickhouse::{photometry, schema::ZTF_PRV_CANDIDATES},
        conf::AppConfig,
        utils::{
            enums::Survey,
            testing::{
                drop_alert_from_collections, ztf_alert_worker, AlertRandomizer, TEST_CONFIG_FILE,
            },
        },
    };

    #[test]
    fn batch_size_is_bounded() {
        let params = |batch_size| ClickhouseBackfillParams {
            batch_size,
            start_after: None,
        };
        assert!(params(0).validate_params().is_err());
        assert!(params(MAX_BATCH_SIZE + 1).validate_params().is_err());
        assert!(params(default_batch_size()).validate_params().is_ok());
    }

    /// The copy from aux outranks the alert worker's, and holds aux's points.
    #[tokio::test]
    async fn copies_aux_over_the_alert_workers_rows() {
        let mut worker: ZtfAlertWorker = ztf_alert_worker().await;
        let (candid, object_id, _, _, bytes) =
            AlertRandomizer::new_randomized(Survey::Ztf).get().await;
        worker.process_alert(&bytes).await.unwrap();

        let config = AppConfig::from_path(TEST_CONFIG_FILE).unwrap();
        let ch = ClickhouseClient::new(&config.clickhouse).unwrap();
        let db = config.build_db().await.unwrap();
        let aux = db
            .collection::<Document>(AUX)
            .find_one(doc! { "_id": &object_id })
            .projection(doc! { "prv_candidates": 1, "prv_nondetections": 1, "fp_hists": 1 })
            .await
            .unwrap()
            .unwrap();
        let aux_jds: Vec<f64> = aux
            .get_array("prv_candidates")
            .unwrap()
            .iter()
            .map(|p| p.as_document().unwrap().get_f64("jd").unwrap())
            .collect();

        // The alert worker's copy, inserted now rather than left to its queue.
        let curves: AuxLightCurves = mongodb::bson::from_document(aux.clone()).unwrap();
        let live = photometry_rows(
            &object_id,
            photometry::version_now(),
            &curves.prv_candidates,
            &[],
            &[],
        )
        .unwrap();
        ch.insert_json_rows(ZTF_PRV_CANDIDATES.name, live.into_iter().next().unwrap())
            .await
            .unwrap();

        let copied = copy_objects(&ch, &[aux]).await.unwrap();
        assert_eq!(copied.rows[0], aux_jds.len() as u64);
        assert!(copied.skipped.is_empty());

        let rows = photometry::object_rows(&ch, &ZTF_PRV_CANDIDATES, &object_id)
            .await
            .unwrap();
        let jds: Vec<f64> = rows.iter().map(|r| r["jd"].as_f64().unwrap()).collect();
        assert_eq!(jds, aux_jds);
        assert!(rows
            .iter()
            .all(|r| r["_version"].as_u64() == Some(BACKFILL_VERSION)));

        drop_alert_from_collections(candid, &Survey::Ztf)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn skips_objects_it_cannot_read() {
        let config = AppConfig::from_path(TEST_CONFIG_FILE).unwrap();
        let ch = ClickhouseClient::new(&config.clickhouse).unwrap();
        let unreadable = doc! { "_id": "ZTF00unreadable", "prv_candidates": [ { "jd": "x" } ] };
        let copied = copy_objects(&ch, &[unreadable]).await.unwrap();
        assert_eq!(copied.skipped, vec!["ZTF00unreadable".to_string()]);
        assert_eq!(copied.rows, [0, 0, 0]);
    }
}
