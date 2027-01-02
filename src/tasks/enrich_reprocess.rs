//! The `enrich_reprocess` task: re-run enrichment over a selection of alerts.
//!
//! Enrichment normally happens once, as an alert is ingested. Re-running it --
//! after a new classifier lands, or after importing historical alerts -- means
//! feeding candids back through the enrichment workers.
//!
//! The binary this replaces was only half the operation: it drained a Redis
//! queue that something else had to fill, so it had no natural completion and
//! sat running against a possibly-empty queue. This **populates the queue and
//! then drains it**, which is what an operator actually wants ("reprocess these
//! alerts", not "run some workers") and which makes completion unambiguous:
//! because the task owns the queue, empty means done.
//!
//! The queue is scoped to the run (`<survey>_enrichment_queue_reprocess_<run>`)
//! precisely so that is true -- a shared queue someone else is also filling
//! would make "empty" meaningless. `input_queue` overrides it for the case
//! where a queue was populated out of band, and then the task only drains.
//!
//! **Idempotent.** Enrichment recomputes scores and photometric properties from
//! the stored alert, so running it again over the same candids converges on the
//! same values.
//!
//! Two behaviours are inherited from the binary and matter: Babamul is forcibly
//! disabled regardless of config, and processed alerts are **not** forwarded to
//! the filter queue -- reprocessing must not re-alert anyone.

use super::context::TaskContext;
use super::ledger::{MutationTarget, Operation};
use crate::alert::{DesiSpectra, FourmostSpectra, FritzSpectra, LamostSpectra, SdssSpectra};
use crate::conf::AppConfig;
use crate::enrichment::{
    models::{SharedModelPool, SharedModels},
    ArgusEnrichmentWorker, AskapEnrichmentWorker, DecamEnrichmentWorker, EnrichmentWorker,
    EnrichmentWorkerError, JwstEnrichmentWorker, LsstEnrichmentWorker, RomanEnrichmentWorker,
    SpectraEnrichmentWorker, WinterEnrichmentWorker, ZtfEnrichmentWorker,
    ZtfSkydiffEnrichmentWorker, ZtfSubsetWorker,
};
use crate::utils::{
    enums::Survey,
    o11y::logging::{as_error, log_error, WARN},
    worker::{should_terminate, WorkerCmd},
};
use futures::TryStreamExt;
use mongodb::bson::{doc, Document};
use redis::{AsyncCommands, Script};
use serde::{Deserialize, Serialize};
use std::{sync::Arc, thread, time::Duration};
use tokio::{sync::mpsc, time::timeout};
use tracing::{debug, span, Level};
use utoipa::ToSchema;

/// Stable identifier for this task type.
pub const TASK_TYPE: &str = "enrich_reprocess";

/// Candids pushed to the queue per round trip.
const PUSH_BATCH: usize = 1_000;

/// How often to check whether the queue has drained.
const DRAIN_POLL: Duration = Duration::from_secs(5);

const BATCH_TIMEOUT: Duration = Duration::from_secs(15 * 60);

const STOP_GRACE: Duration = Duration::from_secs(BATCH_TIMEOUT.as_secs() + 60);

const CLAIM: &str = r#"
local candids = {}
for i = 1, tonumber(ARGV[1]) do
  local candid = redis.call('LMOVE', KEYS[1], KEYS[2], 'RIGHT', 'LEFT')
  if not candid then break end
  candids[i] = candid
end
return candids
"#;

fn in_flight_queue(queue: &str, worker: usize) -> String {
    format!("{queue}_in_flight_{worker}")
}

fn failed_queue(queue: &str) -> String {
    format!("{queue}_failed")
}

/// Which alerts to reprocess.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Selection {
    /// Every alert in the survey. Honest about what it is: a full reprocess of
    /// hundreds of millions of alerts, not a quick fix.
    All,
    /// Alerts missing a field, e.g. `classifications.acai_h` after adding a
    /// classifier. The usual case, and the cheapest.
    MissingField { field: String },
    /// A candid range, for reprocessing a known import.
    CandidRange { from: i64, to: i64 },
    /// Alerts below `STALE_BELOW` in a set nobody accepted.
    Stale,
}

impl Selection {
    /// The query that picks the alerts out of `<survey>_alerts`.
    fn filter(&self, acceptable: &[i64]) -> Document {
        match self {
            Selection::All => doc! {},
            Selection::MissingField { field } => doc! { field: { "$exists": false } },
            Selection::CandidRange { from, to } => {
                doc! { "_id": { "$gte": from, "$lte": to } }
            }
            Selection::Stale => crate::enrichment::version::stale_filter(acceptable),
        }
    }

    fn describe(&self) -> String {
        match self {
            Selection::All => "every alert".to_string(),
            Selection::MissingField { field } => format!("alerts missing {field}"),
            Selection::CandidRange { from, to } => format!("candids {from}..={to}"),
            Selection::Stale => "stale alerts".to_string(),
        }
    }
}

/// What a client may ask for.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct EnrichReprocessParams {
    pub survey: Survey,
    pub selection: Selection,
    /// Enrichment workers to spawn. Defaults to the survey's configured count.
    #[serde(default)]
    pub n_workers: Option<usize>,
    /// Drain this queue instead of populating a run-scoped one. For a queue
    /// filled out of band; the task will not add to it or delete it.
    #[serde(default)]
    pub input_queue: Option<String>,
    /// Write only these keys of `properties`, with no classification. DECam and ZTF.
    #[serde(default)]
    pub properties: Option<Vec<String>>,
    /// Write only `gp_fit`, plus any `properties` keys. ZTF only.
    #[serde(default)]
    pub gp_fit: bool,
}

/// More than this and the workers contend for the connection pool and, on ZTF,
/// for GPU memory.
const MAX_WORKERS: usize = 32;

impl EnrichReprocessParams {
    fn writes_subset(&self) -> bool {
        self.properties.is_some() || self.gp_fit
    }

    pub fn validate_params(&self) -> Result<(), String> {
        if let Some(n) = self.n_workers {
            if n == 0 || n > MAX_WORKERS {
                return Err(format!("n_workers must be between 1 and {MAX_WORKERS}"));
            }
        }
        if let Selection::MissingField { field } = &self.selection {
            if field.trim().is_empty() {
                return Err("selection.field is required".to_string());
            }
        }
        if let Some(keys) = &self.properties {
            if keys.is_empty() || keys.iter().any(|k| k.trim().is_empty()) {
                return Err("properties must list at least one key".to_string());
            }
            if !matches!(self.survey, Survey::Decam | Survey::Ztf) {
                return Err(format!("properties is not supported for {}", self.survey));
            }
        }
        if self.gp_fit && !matches!(self.survey, Survey::Ztf) {
            return Err(format!("gp_fit is not supported for {}", self.survey));
        }
        if self.writes_subset() && matches!(self.selection, Selection::Stale) {
            return Err(
                "selection 'stale' needs a full reprocess: a partial one does not restamp \
                 the enrichment set"
                    .to_string(),
            );
        }
        if let Selection::CandidRange { from, to } = &self.selection {
            if from > to {
                return Err("selection.from must not exceed selection.to".to_string());
            }
        }
        if matches!(self.selection, Selection::Stale)
            && !crate::enrichment::version::stamps_enrichment_set(
                &self.survey.to_string().to_lowercase(),
            )
        {
            // Unstamped, every alert would be reselected on every run.
            return Err(format!(
                "selection 'stale' needs a survey whose worker stamps the enrichment set, \
                 and {} does not; only ztf does today",
                self.survey
            ));
        }
        Ok(())
    }
}

/// Fill the queue with the candids to reprocess.
///
/// Returns how many were pushed. Streams rather than collecting: a full
/// reprocess selects hundreds of millions of candids, which will not fit in
/// memory as one vector.
async fn populate(
    ctx: &TaskContext,
    survey: &Survey,
    selection: &Selection,
    acceptable: &[i64],
    queue: &str,
) -> Result<u64, super::TaskError> {
    let failed = |e: String| super::TaskError::Failed(e);
    let alerts = ctx.db().collection::<Document>(&format!("{survey}_alerts"));

    let mut con = ctx
        .config()
        .build_redis()
        .await
        .map_err(|e| failed(e.to_string()))?;

    let mut cursor = alerts
        .find(selection.filter(acceptable))
        .projection(doc! { "_id": 1 })
        .no_cursor_timeout(true)
        .await
        .map_err(|e| failed(e.to_string()))?;

    let mut batch: Vec<i64> = Vec::with_capacity(PUSH_BATCH);
    let mut pushed: u64 = 0;

    while let Some(doc) = cursor.try_next().await.map_err(|e| failed(e.to_string()))? {
        if ctx.is_canceled() {
            ctx.warn(format!(
                "canceled while filling the queue after {pushed} candids"
            ));
            return Err(super::TaskError::Canceled);
        }
        // An alert whose _id is not an integer candid cannot be enriched;
        // skipping beats pushing something the workers will choke on.
        let Ok(candid) = doc.get_i64("_id") else {
            continue;
        };
        batch.push(candid);
        if batch.len() >= PUSH_BATCH {
            let n = batch.len() as u64;
            con.lpush::<&str, &Vec<i64>, ()>(queue, &batch)
                .await
                .map_err(|e| failed(e.to_string()))?;
            batch.clear();
            pushed += n;
            ctx.progress(0, pushed, format!("queued {pushed} alerts"))
                .await;
        }
    }
    if !batch.is_empty() {
        pushed += batch.len() as u64;
        con.lpush::<&str, &Vec<i64>, ()>(queue, &batch)
            .await
            .map_err(|e| failed(e.to_string()))?;
    }
    Ok(pushed)
}

/// Run the reprocess.
pub async fn run(
    ctx: &TaskContext,
    params: EnrichReprocessParams,
) -> Result<serde_json::Value, super::TaskError> {
    let failed = |e: String| super::TaskError::Failed(e);
    let config = ctx.config();

    #[cfg(target_os = "linux")]
    if !params.writes_subset() {
        crate::utils::gpu::validate_gpu_configuration_for_survey(&params.survey, config)
            .map_err(|e| super::TaskError::InvalidParams(e.to_string()))?;
    }

    let worker_config = config.workers.get(&params.survey).ok_or_else(|| {
        super::TaskError::InvalidParams(format!("no worker config for {}", params.survey))
    })?;
    let n_workers = params
        .n_workers
        .unwrap_or(worker_config.enrichment.n_workers)
        .clamp(1, MAX_WORKERS);

    // The answer the workers will reach, without loading anything: the pool is
    // only loaded once the queue is filled, since selection can scan the whole
    // archive and the GPU is in use by the live workers meanwhile.
    let subset = params.writes_subset();
    let gpu_active = matches!(params.survey, Survey::Ztf) && config.gpu.is_active() && !subset;

    let survey_key = params.survey.to_string().to_lowercase();
    // Only ZTF stamps, and `ZTF_MODELS` is the only model list.
    let stamps = !subset && crate::enrichment::version::stamps_enrichment_set(&survey_key);
    let (current_set_id, acceptable) = if stamps {
        // Concurrent interning needs the unique fingerprint index first.
        crate::enrichment::version::initialize_indexes(ctx.db())
            .await
            .map_err(|e| failed(e.to_string()))?;
        // Workers without a pool run on CPU and compute no `villar_fit`.
        let current_set = crate::enrichment::version::resolve_current_set(
            ctx.db(),
            &survey_key,
            crate::enrichment::version::ZTF_MODELS,
            gpu_active,
        )
        .await
        .map_err(|e| failed(e.to_string()))?;
        let acceptable =
            crate::enrichment::version::acceptable_set_ids(ctx.db(), &survey_key, current_set.id)
                .await
                .map_err(|e| failed(e.to_string()))?;
        ctx.info(format!(
            "current enrichment set is {}; acceptable: {acceptable:?}",
            current_set.id
        ));
        (Some(current_set.id), acceptable)
    } else if subset {
        ctx.info(format!(
            "writing only properties {:?} and gp_fit {}; the enrichment set is left as it is",
            params.properties.as_deref().unwrap_or_default(),
            params.gp_fit
        ));
        (None, Vec::new())
    } else {
        ctx.info(format!(
            "{} does not stamp an enrichment set; reprocessing without one",
            params.survey
        ));
        (None, Vec::new())
    };

    // Owning the queue is what makes "empty" mean "done". A caller-supplied one
    // may still be filling, so the task only drains it and never deletes it.
    let owned = params.input_queue.is_none();
    let queue = params.input_queue.clone().unwrap_or_else(|| {
        format!(
            "{}_enrichment_queue_reprocess_{}",
            params.survey,
            ctx.task_id()
        )
    });

    park_in_flight(config, &queue).await?;

    let queued = if owned {
        ctx.info(format!(
            "selecting {} for {} reprocessing",
            params.selection.describe(),
            params.survey
        ));
        let n = match populate(ctx, &params.survey, &params.selection, &acceptable, &queue).await {
            Ok(n) => n,
            Err(e) => {
                // Population pushes in batches, so a failure or cancellation
                // part way through leaves candids on a queue only this run
                // knows the name of. Repeated failed submissions would pile
                // those up in Valkey with nothing ever reading them.
                discard_owned_queue(config, &queue).await;
                return Err(e);
            }
        };
        ctx.info(format!("queued {n} alerts on {queue}"));
        if n == 0 {
            // Nothing to do is a success, not a failure, but it is worth saying
            // out loud -- an empty selection usually means the filter was wrong.
            ctx.warn("the selection matched no alerts; nothing to reprocess");
            discard_owned_queue(config, &queue).await;
            return Ok(serde_json::json!({
                "survey": params.survey.to_string(),
                "selection": params.selection.describe(),
                "queued": 0,
                "processed": 0,
            }));
        }
        n
    } else {
        ctx.info(format!("draining externally populated queue {queue}"));
        0
    };

    let shared_model_pool: Option<Arc<SharedModelPool>> = if gpu_active {
        Some(
            SharedModelPool::load(&config.gpu.device_ids)
                .map_err(|e| failed(format!("failed to load ONNX models on GPU: {e}")))?,
        )
    } else {
        None
    };

    ctx.info(format!(
        "starting {n_workers} enrichment worker(s) (Babamul disabled, no filter forwarding)"
    ));

    let mut workers: Vec<(thread::JoinHandle<()>, mpsc::Sender<WorkerCmd>)> =
        Vec::with_capacity(n_workers);
    for worker in 0..n_workers {
        let (sender, receiver) = mpsc::channel(1);
        let config_path = ctx.config_path().to_string();
        let queue = queue.clone();
        let survey = params.survey.clone();
        let properties = params.properties.clone();
        let gp_fit = params.gp_fit;
        let shared_models = shared_model_pool.as_ref().map(|pool| pool.next_model_set());

        let handle = thread::spawn(move || {
            let tid = std::thread::current().id();
            span!(Level::INFO, "enrich-only worker", ?tid, ?survey).in_scope(|| {
                let run_worker = match survey {
                    Survey::Ztf if subset => run_enrich_only::<ZtfSubsetWorker>,
                    Survey::Ztf => run_enrich_only::<ZtfEnrichmentWorker>,
                    Survey::Lsst => run_enrich_only::<LsstEnrichmentWorker>,
                    Survey::Decam => run_enrich_only::<DecamEnrichmentWorker>,
                    Survey::Winter => run_enrich_only::<WinterEnrichmentWorker>,
                    Survey::Askap => run_enrich_only::<AskapEnrichmentWorker>,
                    Survey::Argus => run_enrich_only::<ArgusEnrichmentWorker>,
                    Survey::Roman => run_enrich_only::<RomanEnrichmentWorker>,
                    Survey::Jwst => run_enrich_only::<JwstEnrichmentWorker>,
                    Survey::ZtfSkydiff => run_enrich_only::<ZtfSkydiffEnrichmentWorker>,
                    Survey::Fritz => run_enrich_only::<SpectraEnrichmentWorker<FritzSpectra>>,
                    Survey::Desi => run_enrich_only::<SpectraEnrichmentWorker<DesiSpectra>>,
                    Survey::Sdss => run_enrich_only::<SpectraEnrichmentWorker<SdssSpectra>>,
                    Survey::Lamost => run_enrich_only::<SpectraEnrichmentWorker<LamostSpectra>>,
                    Survey::Fourmost => run_enrich_only::<SpectraEnrichmentWorker<FourmostSpectra>>,
                };
                let result = run_worker(
                    receiver,
                    &config_path,
                    shared_models,
                    queue,
                    worker,
                    properties,
                    gp_fit,
                );
                result.unwrap_or_else(as_error!("enrichment worker failed"));
            })
        });
        workers.push((handle, sender));
    }

    let outcome = drain(ctx, &queue, queued, &workers).await;

    // Stop the workers however we got here. A worker finishes the batch it has
    // already popped before noticing, so nothing is left half-enriched.
    for (_, sender) in &workers {
        let _ = sender.send(WorkerCmd::TERM).await;
    }
    let deadline = tokio::time::Instant::now() + STOP_GRACE;
    while workers.iter().any(|(h, _)| !h.is_finished()) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let mut panicked = 0;
    let mut stuck = 0;
    for (handle, _) in workers {
        if !handle.is_finished() {
            stuck += 1;
        } else if handle.join().is_err() {
            panicked += 1;
        }
    }
    if panicked > 0 {
        ctx.error(format!("{panicked} enrichment worker(s) panicked"));
    }
    if stuck > 0 {
        ctx.error(format!(
            "{stuck} enrichment worker(s) did not stop within {STOP_GRACE:?} and were left \
             behind; the alerts they had claimed are counted as not enriched"
        ));
    }

    let not_enriched = park_in_flight(config, &queue).await;

    if owned {
        discard_owned_queue(config, &queue).await;
    }

    let processed = outcome?;
    let not_enriched = not_enriched?;

    ctx.record_mutation(
        MutationTarget {
            database: ctx.db().name().to_string(),
            collection: format!("{}_alerts", params.survey),
            catalog: None,
            survey: Some(params.survey.to_string().to_lowercase()),
        },
        // Scores are recomputed from the stored alert, with no external source.
        Operation::Recompute,
        doc! {
            "selection": params.selection.describe(),
            "enrichment_set": current_set_id,
            "properties": params.properties.clone(),
            "gp_fit": params.gp_fit,
            "queued": queued as i64,
            "workers": n_workers as i64,
            "code_version": mongodb::bson::to_bson(&super::ledger::CodeVersion::current())
                .unwrap_or(mongodb::bson::Bson::Null),
        },
    )
    .await;

    if not_enriched > 0 {
        return Err(failed(format!(
            "{not_enriched} alerts could not be enriched; their candids are on {}, which can \
             be passed as input_queue to retry them",
            failed_queue(&queue)
        )));
    }

    Ok(serde_json::json!({
        "survey": params.survey.to_string(),
        "selection": params.selection.describe(),
        "queued": queued,
        "processed": processed,
    }))
}

async fn park_in_flight(config: &AppConfig, queue: &str) -> Result<u64, super::TaskError> {
    let failed = |e: String| super::TaskError::Failed(e);
    let mut con = config
        .build_redis()
        .await
        .map_err(|e| failed(e.to_string()))?;
    let failed_queue = failed_queue(queue);
    for worker in 0..MAX_WORKERS {
        let in_flight = in_flight_queue(queue, worker);
        while con
            .rpoplpush::<&str, &str, Option<String>>(&in_flight, &failed_queue)
            .await
            .map_err(|e| failed(e.to_string()))?
            .is_some()
        {}
    }
    con.llen::<&str, u64>(&failed_queue)
        .await
        .map_err(|e| failed(e.to_string()))
}

/// Drop a queue this run created.
///
/// Best effort: the outcome does not depend on it, but a run-scoped queue that
/// outlives its run is a key in Valkey that nothing will ever read again.
async fn discard_owned_queue(config: &AppConfig, queue: &str) {
    if let Ok(mut con) = config.build_redis().await {
        let _ = con.del::<&str, ()>(queue).await;
    }
}

/// Wait for the queue to drain, reporting progress.
///
/// Returns how many were consumed. Completion is `LLEN == 0` observed twice in
/// a row: a worker pops a batch before processing it, so a single zero can be
/// seen while a batch is still in flight, and terminating there would count
/// those alerts as done before they were.
async fn drain(
    ctx: &TaskContext,
    queue: &str,
    queued: u64,
    workers: &[(thread::JoinHandle<()>, mpsc::Sender<WorkerCmd>)],
) -> Result<u64, super::TaskError> {
    let mut con = ctx
        .config()
        .build_redis()
        .await
        .map_err(|e| super::TaskError::Failed(e.to_string()))?;

    let mut empty_streak = 0;
    loop {
        tokio::time::sleep(DRAIN_POLL).await;

        if ctx.is_canceled() {
            ctx.warn("cancellation requested; stopping the workers");
            return Err(super::TaskError::Canceled);
        }

        let exited = workers.iter().filter(|(h, _)| h.is_finished()).count();
        if exited > 0 {
            return Err(super::TaskError::Failed(format!(
                "{exited} enrichment worker(s) exited before the queue drained; the batches \
                 they had claimed are on {}",
                failed_queue(queue)
            )));
        }

        let remaining: u64 = con
            .llen::<&str, u64>(queue)
            .await
            .map_err(|e| super::TaskError::Failed(e.to_string()))?;

        let done = queued.saturating_sub(remaining);
        ctx.progress(done, queued.max(done), format!("{remaining} alerts left"))
            .await;

        if remaining == 0 {
            empty_streak += 1;
            if empty_streak >= 2 {
                ctx.info(format!("queue drained: {done} alerts reprocessed"));
                return Ok(done);
            }
        } else {
            empty_streak = 0;
        }
    }
}

/// One enrichment worker, on its own thread with its own runtime.
///
/// `#[tokio::main]` here is deliberate and safe: `thread::spawn` gives this its
/// own thread, so the runtime it builds does not nest inside the task worker's.
///
/// Differs from the normal enrichment loop in two ways that matter for
/// reprocessing: Babamul is disabled after construction, and processed alerts
/// are not forwarded to the filter queue -- re-running enrichment must not
/// re-alert anyone.
// The error type is large, but this returns once per worker thread rather than
// in a hot path, so boxing it would trade clarity for nothing.
#[allow(clippy::result_large_err)]
#[tokio::main]
async fn run_enrich_only<T: EnrichmentWorker>(
    mut receiver: mpsc::Receiver<WorkerCmd>,
    config_path: &str,
    shared_models: Option<Arc<SharedModels>>,
    input_queue: String,
    worker_index: usize,
    properties: Option<Vec<String>>,
    gp_fit: bool,
) -> Result<(), EnrichmentWorkerError> {
    debug!(?config_path);
    let mut worker = T::new(config_path, shared_models).await?;
    worker.disable_babamul();
    if (properties.is_some() || gp_fit)
        && !worker.write_only(properties.unwrap_or_default(), gp_fit)
    {
        return Err(EnrichmentWorkerError::ConfigurationError(format!(
            "{} cannot write a subset of its outputs",
            T::survey()
        )));
    }

    let config = AppConfig::from_path(config_path)?;
    let survey = T::survey();
    let worker_config = config
        .workers
        .get(&survey)
        .ok_or(EnrichmentWorkerError::WorkerConfigMissing(survey))?;

    let mut con = config.build_redis().await?;
    let claim = Script::new(CLAIM);
    let in_flight = in_flight_queue(&input_queue, worker_index);
    let failed_queue = failed_queue(&input_queue);

    let command_interval = worker_config.command_interval;
    let mut command_check_countdown = command_interval;
    // The deployment's tuning rather than a constant, so a reprocess batches
    // the GPU and memory footprint exactly as the live worker does.
    let batch_size = worker_config.enrichment.batch_size.max(1);

    loop {
        if command_check_countdown == 0 {
            if should_terminate(&mut receiver) {
                break;
            }
            command_check_countdown = command_interval;
        }

        let candids: Vec<i64> = claim
            .key(&input_queue)
            .key(&in_flight)
            .arg(batch_size)
            .invoke_async(&mut con)
            .await?;

        if candids.is_empty() {
            tokio::time::sleep(Duration::from_millis(500)).await;
            command_check_countdown = 0;
            continue;
        }

        command_check_countdown = command_check_countdown.saturating_sub(candids.len());

        let mut failed = Vec::new();
        // Return value dropped on purpose: nothing is pushed to an output queue.
        match timeout(BATCH_TIMEOUT, worker.process_alerts(&candids)).await {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => {
                log_error!(
                    WARN,
                    error,
                    "batch failed, retrying its alerts one at a time"
                );
                for &candid in &candids {
                    match timeout(BATCH_TIMEOUT, worker.process_alerts(&[candid])).await {
                        Ok(Ok(_)) => {}
                        Ok(Err(error)) => {
                            log_error!(error, "could not enrich candid {}", candid);
                            failed.push(candid);
                        }
                        Err(elapsed) => {
                            log_error!(elapsed, "could not enrich candid {}", candid);
                            failed.push(candid);
                        }
                    }
                }
            }
            Err(elapsed) => {
                log_error!(
                    elapsed,
                    "batch of {} alerts did not finish, parking them on {}",
                    candids.len(),
                    failed_queue
                );
                failed.extend_from_slice(&candids);
            }
        }

        let mut pipe = redis::pipe();
        pipe.atomic();
        if !failed.is_empty() {
            pipe.lpush(&failed_queue, &failed).ignore();
        }
        pipe.del(&in_flight).ignore();
        pipe.query_async::<()>(&mut con).await?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn params(survey: Survey, selection: Selection) -> EnrichReprocessParams {
        EnrichReprocessParams {
            survey,
            selection,
            n_workers: None,
            input_queue: None,
            properties: None,
            gp_fit: false,
        }
    }

    #[test]
    fn every_survey_has_an_enrichment_worker() {
        for survey in [
            Survey::Ztf,
            Survey::Lsst,
            Survey::Decam,
            Survey::Winter,
            Survey::Askap,
            Survey::Roman,
            Survey::Jwst,
            Survey::ZtfSkydiff,
        ] {
            assert!(
                params(survey.clone(), Selection::All)
                    .validate_params()
                    .is_ok(),
                "{survey} should be accepted"
            );
        }
    }

    #[test]
    fn a_missing_field_selection_needs_a_field() {
        let blank = Selection::MissingField {
            field: "  ".to_string(),
        };
        assert!(params(Survey::Ztf, blank).validate_params().is_err());
    }

    #[test]
    fn stale_is_refused_for_a_survey_that_does_not_stamp() {
        for survey in [
            Survey::Lsst,
            Survey::Decam,
            Survey::Winter,
            Survey::Askap,
            Survey::Roman,
            Survey::Jwst,
            Survey::ZtfSkydiff,
        ] {
            let message = params(survey.clone(), Selection::Stale)
                .validate_params()
                .expect_err("stale must be refused for a survey that does not stamp");
            assert!(message.contains("stamp"), "unhelpful message: {message}");
        }
        assert!(
            params(Survey::Ztf, Selection::Stale)
                .validate_params()
                .is_ok(),
            "ztf does stamp, so stale is the whole point there"
        );
    }

    #[test]
    fn an_inverted_candid_range_is_rejected() {
        // Would silently match nothing and report success.
        let backwards = Selection::CandidRange { from: 20, to: 10 };
        assert!(params(Survey::Ztf, backwards).validate_params().is_err());
    }

    #[test]
    fn worker_count_is_bounded() {
        let mut p = params(Survey::Ztf, Selection::All);
        p.n_workers = Some(0);
        assert!(p.validate_params().is_err());
        p.n_workers = Some(MAX_WORKERS + 1);
        assert!(p.validate_params().is_err());
        p.n_workers = Some(MAX_WORKERS);
        assert!(p.validate_params().is_ok());
    }

    #[test]
    fn each_selection_builds_the_query_it_describes() {
        assert_eq!(Selection::All.filter(&[7]), doc! {});
        assert_eq!(
            Selection::MissingField {
                field: "classifications.acai_h".into()
            }
            .filter(&[7]),
            doc! { "classifications.acai_h": { "$exists": false } }
        );
        assert_eq!(
            Selection::CandidRange { from: 1, to: 9 }.filter(&[7]),
            doc! { "_id": { "$gte": 1i64, "$lte": 9i64 } }
        );
    }

    #[test]
    fn stale_skips_the_acceptable_sets() {
        assert_eq!(
            Selection::Stale.filter(&[6, 7]),
            crate::enrichment::version::stale_filter(&[6, 7])
        );
    }

    #[test]
    fn selections_round_trip_through_the_api_shape() {
        // The admin page and curl both submit these as JSON.
        let parsed: EnrichReprocessParams = serde_json::from_value(serde_json::json!({
            "survey": "ztf",
            "selection": { "kind": "missing_field", "field": "classifications.acai_h" },
        }))
        .expect("deserializes");
        assert!(matches!(parsed.selection, Selection::MissingField { .. }));
        assert!(
            parsed.input_queue.is_none(),
            "defaults to a run-scoped queue"
        );
        assert!(parsed.validate_params().is_ok());
    }

    #[test]
    fn the_task_is_registered_and_retryable() {
        // Enrichment recomputes from the stored alert, so a resumed run
        // reprocesses the same candids to the same values.
        assert!(crate::tasks::is_retryable(TASK_TYPE));
    }

    #[test]
    fn single_flight_is_keyed_by_survey() {
        // Matches either spelling, because params are stored as they were sent
        // and the same survey arrives cased both ways. The key's job is that
        // one survey has one key; see
        // `tasks::tests::one_survey_is_one_key_however_it_is_spelled`.
        assert_eq!(
            crate::tasks::single_flight_key(
                TASK_TYPE,
                &serde_json::json!({ "survey": "ztf", "selection": { "kind": "all" } })
            ),
            Some(mongodb::bson::doc! { "survey": { "$in": ["ZTF", "ztf"] } })
        );
    }
}
