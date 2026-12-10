use crate::{
    conf::{self, AppConfig},
    enrichment::models::{ModelError, SharedModels},
    scheduler::{count_enriched_alerts, record_worker_retry},
    utils::{
        cutouts::CutoutStorageError,
        enums::Survey,
        fits::CutoutError,
        ingest_stats,
        o11y::metrics::SCHEDULER_METER,
        retry::{
            is_transient_redis_error, retry_transient, DEFAULT_BASE_BACKOFF, DEFAULT_MAX_RETRIES,
        },
        worker::{claim_batch, in_flight_queue_name, should_terminate, WorkerCmd, WorkerQueues},
    },
};

use std::{num::NonZero, sync::Arc, sync::LazyLock};

use futures::StreamExt;
use mongodb::bson::{doc, Document};
use opentelemetry::{
    metrics::{Counter, UpDownCounter},
    KeyValue,
};
use tokio::sync::mpsc;
use tracing::{debug, instrument, warn};
use uuid::Uuid;

// NOTE: Global instruments are defined here because reusing instruments is
// considered a best practice. See boom::alert::base.

// UpDownCounter for the number of alert batches currently being processed by the enrichment workers.
static ACTIVE: LazyLock<UpDownCounter<i64>> = LazyLock::new(|| {
    SCHEDULER_METER
        .i64_up_down_counter("enrichment_worker.active")
        .with_unit("{batch}")
        .with_description(
            "Number of alert batches currently being processed by the enrichment worker.",
        )
        .build()
});

// Counter for the number of alert batches processed by the enrichment workers.
static BATCH_PROCESSED: LazyLock<Counter<u64>> = LazyLock::new(|| {
    SCHEDULER_METER
        .u64_counter("enrichment_worker.batch.processed")
        .with_unit("{batch}")
        .with_description("Number of alert batches processed by the enrichment worker.")
        .build()
});

// Counter for the number of alerts processed by the enrichment workers.
static ALERT_PROCESSED: LazyLock<Counter<u64>> = LazyLock::new(|| {
    SCHEDULER_METER
        .u64_counter("enrichment_worker.alert.processed")
        .with_unit("{alert}")
        .with_description("Number of alerts processed by the enrichment worker.")
        .build()
});

#[derive(thiserror::Error, Debug)]
pub enum EnrichmentWorkerError {
    #[error("failed to access document field")]
    MissingDocumentField(#[from] mongodb::bson::document::ValueAccessError),
    #[error("error from mongodb")]
    Mongodb(#[from] mongodb::error::Error),
    #[error("error from redis")]
    Redis(#[from] redis::RedisError),
    #[error("failed to read config")]
    ReadConfigError(#[from] conf::BoomConfigError),
    #[error("worker config missing for survey: {0}")]
    WorkerConfigMissing(Survey),
    #[error("failed to run model")]
    RunModelError(#[from] ModelError),
    #[error("could not access cutout images")]
    CutoutAccessError(#[from] CutoutError),
    #[error("json serialization error")]
    SerdeJson(#[from] serde_json::Error),
    #[error("could not determine which models and derivations are running")]
    EnrichmentVersion(#[from] crate::enrichment::version::VersionError),
    #[error("failed to deserialize from MongoDB")]
    MongoDeserializeError(#[from] mongodb::bson::de::Error),
    #[error("missing cutouts for candid {0}")]
    MissingCutouts(i64),
    #[error("serialization error: {0}")]
    Serialization(String),
    #[error("kafka error: {0}")]
    Kafka(String),
    #[error("cutout storage error")]
    CutoutStorageError(#[from] CutoutStorageError),
    #[error("configuration error: {0}")]
    ConfigurationError(String),
    #[error("Bad processing status code: {0}")]
    BadProcstatus(String),
    #[error("Missing magzpsci for forced photometry point, cannot apply ZP correction")]
    MissingMagZPSci,
    #[error("Missing PSF for forced photometry point, cannot apply ZP correction")]
    MissingFluxPSF,
    #[error("Empty lightcurve after preparation for candid {0}")]
    EmptyLightcurve(i64),
    #[error("milvus error")]
    Milvus(#[from] crate::milvus::MilvusError),
    #[error("clickhouse error")]
    Clickhouse(#[from] crate::clickhouse::ClickhouseError),
}

#[async_trait::async_trait]
pub trait EnrichmentWorker {
    async fn new(
        config_path: &str,
        shared_models: Option<Arc<SharedModels>>,
    ) -> Result<Self, EnrichmentWorkerError>
    where
        Self: Sized;
    fn survey() -> Survey;
    fn input_queue_name(&self) -> String;
    fn output_queue_name(&self) -> String;
    async fn process_alerts(
        &mut self,
        alerts: &[i64],
    ) -> Result<Vec<String>, EnrichmentWorkerError>;

    /// Forcibly disable Babamul on this worker, regardless of config.
    fn disable_babamul(&mut self);

    fn write_only(&mut self, _properties: Vec<String>, _gp_fit: bool) -> bool {
        false
    }

    /// Called when the input queue comes up empty, before the worker sleeps.
    /// Background catch-up that would otherwise compete with live batches
    /// belongs here. Must not fail: an idle worker has nothing to report.
    async fn on_idle(&mut self) {}
    /// Called once after the worker loop exits, to finish work still in flight.
    async fn on_shutdown(&mut self) -> Result<(), EnrichmentWorkerError> {
        Ok(())
    }
}

/// Fetch alerts from the database given a list of candids and an aggregation pipeline.
/// Return a vector of alerts as bson Documents.
///
/// # Arguments
/// * `candids` - A slice of candids to fetch alerts for.
/// * `alert_pipeline` - A reference to a vector of bson Documents representing the aggregation pipeline.
/// * `alert_collection` - A reference to the mongodb collection containing the alerts.
///
/// # Returns
/// A Result containing a vector of bson Documents representing the fetched alerts, or an EnrichmentWorkerError.
#[instrument(skip_all, err)]
pub async fn fetch_alerts<T: for<'a> serde::Deserialize<'a>>(
    candids: &[i64], // this is a slice of candids to process
    alert_pipeline: &Vec<Document>,
    alert_collection: &mongodb::Collection<Document>,
) -> Result<Vec<T>, EnrichmentWorkerError> {
    let mut alert_pipeline = alert_pipeline.clone();
    if let Some(first_stage) = alert_pipeline.first_mut() {
        *first_stage = doc! {
            "$match": {
                "_id": {"$in": candids}
            }
        };
    }
    let mut alert_cursor = alert_collection
        .aggregate(alert_pipeline)
        .with_type::<mongodb::bson::RawDocumentBuf>()
        .await?;

    let mut alerts: Vec<T> = Vec::new();
    while let Some(result) = alert_cursor.next().await {
        match result {
            Ok(raw) => {
                // Decoding from the bytes skips building a `Document` for every field.
                let alert: T = match mongodb::bson::from_slice(raw.as_bytes()) {
                    Ok(alert) => alert,
                    Err(error) => {
                        warn!(%error, "raw alert deserialization failed; retrying via Document");
                        let document = Document::try_from(raw)
                            .map_err(<mongodb::bson::de::Error as serde::de::Error>::custom)?;
                        mongodb::bson::from_document(document)?
                    }
                };
                alerts.push(alert);
            }
            _ => {
                continue;
            }
        }
    }

    Ok(alerts)
}

#[tokio::main]
// No `#[instrument]`: this is the long-lived enrichment worker loop; a
// wrapping span would put every per-alert span under a single root trace.
pub async fn run_enrichment_worker<T: EnrichmentWorker + Send>(
    mut receiver: mpsc::Receiver<WorkerCmd>,
    config_path: &str,
    worker_id: Uuid,
    shared_models: Option<Arc<SharedModels>>,
    queues: WorkerQueues,
) -> Result<(), EnrichmentWorkerError> {
    debug!(?config_path);
    let mut enrichment_worker = T::new(config_path, shared_models).await?;

    let config = AppConfig::from_path(config_path)?;
    let survey = T::survey();
    let worker_config = config
        .workers
        .get(&survey)
        .ok_or(EnrichmentWorkerError::WorkerConfigMissing(survey.clone()))?;

    let con = config.build_redis().await?;
    let stats_db = config.build_db().await?;

    let input_queue = queues
        .input
        .unwrap_or_else(|| enrichment_worker.input_queue_name());
    let output_queue = queues
        .output
        .unwrap_or_else(|| enrichment_worker.output_queue_name());
    let in_flight_queue = in_flight_queue_name(&input_queue, &worker_id);
    let survey = input_queue
        .split('_')
        .next()
        .unwrap_or("unknown")
        .to_string();

    let command_interval = worker_config.command_interval;
    let mut command_check_countdown = command_interval;

    // One inference batch per pull; more would cost a second, mostly-padded GPU pass.
    let batch_size = NonZero::new(worker_config.enrichment.batch_size).ok_or_else(|| {
        EnrichmentWorkerError::ConfigurationError(format!(
            "enrichment batch_size must be non-zero for survey {}",
            survey
        ))
    })?;

    let worker_id_attr = KeyValue::new("worker.id", worker_id.to_string());
    let survey_attr = KeyValue::new("survey", survey.clone());
    let active_attrs = [worker_id_attr.clone(), survey_attr.clone()];
    let ok_attrs = [
        worker_id_attr.clone(),
        survey_attr.clone(),
        KeyValue::new("status", "ok"),
    ];
    let input_error_attrs = [
        worker_id_attr.clone(),
        survey_attr.clone(),
        KeyValue::new("status", "error"),
        KeyValue::new("reason", "input_queue"),
    ];
    let processing_error_attrs = [
        worker_id_attr.clone(),
        survey_attr.clone(),
        KeyValue::new("status", "error"),
        KeyValue::new("reason", "processing"),
    ];
    let output_error_attrs = [
        worker_id_attr,
        survey_attr,
        KeyValue::new("status", "error"),
        KeyValue::new("reason", "output_queue"),
    ];
    loop {
        if command_check_countdown == 0 {
            if should_terminate(&mut receiver) {
                break;
            }
            command_check_countdown = command_interval;
        }

        ACTIVE.add(1, &active_attrs);
        let candids: Vec<i64> = retry_transient(
            "valkey_claim",
            DEFAULT_MAX_RETRIES,
            DEFAULT_BASE_BACKOFF,
            is_transient_redis_error,
            || record_worker_retry("enrichment", &survey, "valkey_claim"),
            || claim_batch(&con, &input_queue, &in_flight_queue, batch_size.get()),
        )
        .await
        .inspect_err(|_| {
            ACTIVE.add(-1, &active_attrs);
            BATCH_PROCESSED.add(1, &input_error_attrs);
        })?;

        if candids.is_empty() {
            debug!(queue = %input_queue, "queue empty, sleeping 500ms");
            ACTIVE.add(-1, &active_attrs);
            enrichment_worker.on_idle().await;
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            command_check_countdown = 0;
            continue;
        }

        command_check_countdown = command_check_countdown.saturating_sub(candids.len());

        let processed_alerts: Vec<String> = enrichment_worker
            .process_alerts(&candids)
            .await
            .inspect_err(|_| {
                ACTIVE.add(-1, &active_attrs);
                BATCH_PROCESSED.add(1, &processing_error_attrs);
            })?;
        ingest_stats::record_processed(&con, &stats_db, &survey, &candids).await;

        retry_transient(
            "valkey_lpush",
            DEFAULT_MAX_RETRIES,
            DEFAULT_BASE_BACKOFF,
            is_transient_redis_error,
            || record_worker_retry("enrichment", &survey, "valkey_lpush"),
            || {
                let mut con = con.clone();
                let mut pipe = redis::pipe();
                pipe.atomic();
                if !processed_alerts.is_empty() {
                    pipe.lpush(&output_queue, &processed_alerts).ignore();
                }
                pipe.del(&in_flight_queue).ignore();
                async move { pipe.query_async::<()>(&mut con).await }
            },
        )
        .await
        .inspect_err(|_| {
            ACTIVE.add(-1, &active_attrs);
            BATCH_PROCESSED.add(1, &output_error_attrs);
        })?;

        let attributes = &ok_attrs;
        ACTIVE.add(-1, &active_attrs);
        BATCH_PROCESSED.add(1, attributes);
        ALERT_PROCESSED.add(candids.len() as u64, attributes);
        count_enriched_alerts(candids.len());
    }

    enrichment_worker.on_shutdown().await
}
