//! Copy every ZTF aux light curve into ClickHouse, so history stored before
//! the alert worker wrote to ClickHouse can be read from it. See
//! docs/clickhouse.md.

use super::clickhouse_sample::{load_objects, table_columns, Loaded};
use super::context::TaskContext;
use super::ledger::{MutationTarget, Operation};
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

const AUX_COLLECTION: &str = "ZTF_alerts_aux";
const MAX_BATCH_SIZE: usize = 10_000;
/// Aux holds each point's earliest copy, which is the one to keep, so it
/// outranks every copy the alert worker writes.
const BACKFILL_VERSION: u64 = u64::MAX;

fn default_batch_size() -> usize {
    1_000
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

fn failed(e: impl std::fmt::Display) -> super::TaskError {
    super::TaskError::Failed(e.to_string())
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
    // Aux holds points in shapes older than the schema, such as the `snr`
    // that `snr_psf` replaced; those fields are left out and reported.
    let columns = table_columns(&ch).await.map_err(failed)?;
    let aux = ctx.db().collection::<Document>(AUX_COLLECTION);
    let total = aux.estimated_document_count().await.map_err(failed)?;

    let mut after = params.start_after.clone();
    let mut objects = 0u64;
    let mut loaded = Loaded::default();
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
        loaded.add(
            load_objects(&ch, &docs, BACKFILL_VERSION, Some(&columns))
                .await
                .map_err(super::TaskError::Failed)?,
        );
        objects += docs.len() as u64;
        after = Some(last);
        ctx.progress(objects, total.max(objects), "copying light curves")
            .await;
    }

    let Loaded {
        rows,
        skipped,
        dropped,
    } = loaded;
    if skipped > 0 {
        ctx.warn(format!(
            "{skipped} point(s) skipped: a field held a value with no column type"
        ));
    }
    for (field, n) in &dropped {
        ctx.warn(format!(
            "{field} left out of {n} point(s): no column for it"
        ));
    }
    for (table, n) in ZTF_TABLES.iter().zip(rows) {
        ctx.record_mutation(
            MutationTarget {
                database: format!("clickhouse:{}", ch.database()),
                collection: table.name.to_string(),
                catalog: None,
                survey: Some("ztf".to_string()),
            },
            Operation::Ingest,
            doc! { "rows": n as i64, "source": AUX_COLLECTION },
        )
        .await;
    }
    ctx.info(format!(
        "copied {objects} objects: {} detections, {} non-detections, {} forced photometry points",
        rows[0], rows[1], rows[2]
    ));
    Ok(serde_json::json!({
        "objects": objects,
        "rows": {
            "prv_candidates": rows[0],
            "prv_nondetections": rows[1],
            "fp_hists": rows[2],
        },
        "skipped": skipped,
        "dropped_fields": dropped,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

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
}
