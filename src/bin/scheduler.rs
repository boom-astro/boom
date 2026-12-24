#[cfg(target_os = "linux")]
use boom::utils::gpu::validate_gpu_configuration_for_survey;
use boom::{
    alert::{recover_temp_queue, ArgusLane},
    api::catalogs::WATCHLIST_PREFIX,
    conf::{load_dotenv, AppConfig, CatalogXmatchConfig},
    enrichment::models::SharedModelPool,
    milvus::{MilvusClient, MilvusError},
    scheduler::{
        record_mpc_orbits_state, record_worker_pool_state, take_heartbeat_counts, ThreadPool,
    },
    tasks::{rematch_track_designations, schedule},
    utils::{
        db::{initialize_angular_size_indexes, initialize_survey_indexes},
        enums::Survey,
        mpcorb,
        o11y::{
            logging::{build_subscriber_with_otel, log_error, WARN},
            metrics::init_metrics,
            tracing::init_tracing,
        },
        worker::{recover_in_flight_queues, WorkerType},
    },
};

use std::time::{Duration, Instant};

use clap::Parser;
use futures::TryStreamExt;
use mongodb::bson::{doc, Document};
use mongodb::{Collection, Database};
use opentelemetry_sdk::metrics::SdkMeterProvider;
use opentelemetry_sdk::trace::SdkTracerProvider;
use tokio::{
    sync::oneshot,
    time::{sleep, timeout},
};
use tracing::{info, info_span, warn, Instrument};
use uuid::Uuid;

/// How stale the MPC catalogue may get before it is refreshed. MPCORB is
/// published daily and the elements' own epochs move far more slowly, so this is
/// about not drifting rather than about needing today's file exactly.
const MPC_ORBITS_MAX_AGE: Duration = Duration::from_secs(24 * 60 * 60);
/// How often to re-check. Well inside the max age, so a single failed attempt
/// still leaves several before the catalogue is actually stale.
const MPC_ORBITS_CHECK_INTERVAL: Duration = Duration::from_secs(4 * 60 * 60);
const MPC_ORBITS_UPDATE_INTERVAL: Duration = Duration::from_secs(10 * 60);
const MPC_ORBITS_STARTUP_WAIT: Duration = Duration::from_secs(5 * 60);

fn pool_state(pools: &[ThreadPool]) -> String {
    let (live, total) = pools_counts(pools);
    format!("{}/{}", live, total)
}

fn lane_pools(
    worker_type: WorkerType,
    default: usize,
    lanes: &std::collections::HashMap<String, usize>,
    config_path: &str,
) -> Vec<ThreadPool> {
    ArgusLane::ALL
        .iter()
        .map(|lane| {
            ThreadPool::with_queues(
                worker_type,
                lanes.get(lane.slug()).copied().unwrap_or(default),
                Survey::Argus,
                config_path.to_string(),
                lane.worker_queues(worker_type),
                None,
            )
        })
        .collect()
}

fn pools_counts(pools: &[ThreadPool]) -> (usize, usize) {
    pools.iter().fold((0, 0), |(live, total), pool| {
        (
            live + pool.live_worker_count(),
            total + pool.total_worker_count(),
        )
    })
}

/// Whether the catalogue is due a refresh. An absent one always is.
fn mpc_orbits_needs_refresh(age_seconds: Option<f64>, max_age: Duration) -> bool {
    age_seconds.is_none_or(|age| age >= max_age.as_secs_f64())
}

async fn keep_mpc_orbits_fresh(db: Database, first_check_done: oneshot::Sender<()>) {
    refresh_mpc_orbits_if_due(&db).await;
    let _ = first_check_done.send(());
    let mut checked = Instant::now();
    let mut read_at = None;
    loop {
        let now = chrono::Utc::now().timestamp() as f64;
        match mpcorb::update_from_replicated(&db, read_at).await {
            Ok(changed) => {
                read_at = Some(now);
                if changed > 0 {
                    info!(changed, "MPC_orbits updated from the replicated table");
                    keep_live_epoch(&db, true).await;
                }
            }
            Err(error) => log_error!(
                WARN,
                error,
                "could not update MPC_orbits from the replicated table"
            ),
        }
        sleep(MPC_ORBITS_UPDATE_INTERVAL).await;
        if checked.elapsed() >= MPC_ORBITS_CHECK_INTERVAL {
            refresh_mpc_orbits_if_due(&db).await;
            checked = Instant::now();
        }
    }
}

async fn refresh_mpc_orbits_if_due(db: &Database) {
    let now = chrono::Utc::now().timestamp() as f64;
    let age = match mpcorb::orbits_age_seconds(db, now).await {
        Ok(age) => age,
        // An unknown age is not an absent one: do not re-download on a blip.
        Err(error) => {
            log_error!(WARN, error, "could not read the age of MPC_orbits");
            return;
        }
    };
    let count = db
        .collection::<Document>(mpcorb::ORBITS_COLLECTION)
        .estimated_document_count()
        .await
        .ok();
    record_mpc_orbits_state(age, count);

    if !mpc_orbits_needs_refresh(age, MPC_ORBITS_MAX_AGE) {
        info!(
            age_hours = age.unwrap_or(0.0) / 3600.0,
            orbits = count.unwrap_or(0),
            "MPC_orbits is current"
        );
        keep_live_epoch(db, false).await;
        return;
    }
    match age {
        Some(age) => info!(age_hours = age / 3600.0, "MPC_orbits is stale, refreshing"),
        None => warn!("MPC_orbits is missing, populating it"),
    }

    // No progress bar: this output is a log, not a terminal.
    match mpcorb::refresh_orbits(db, None, 10_000, now, false, false).await {
        Ok(report) => {
            for sample in &report.rejected_samples {
                warn!("rejected record-shaped line: {}", sample);
            }
            info!(
                orbits = report.parsed,
                comets = report.comets,
                skipped = report.skipped,
                source = report.source.as_str(),
                "MPC_orbits refreshed"
            );
            record_mpc_orbits_state(Some(0.0), Some(report.parsed));
            keep_live_epoch(db, true).await;
        }
        // The previous catalogue survives a failure, so geometry keeps working.
        Err(error) => log_error!(WARN, error, "failed to refresh MPC_orbits"),
    }
}

const LIVE_EPOCH_LEAD_DAYS: f64 = 7.0;
const LIVE_EPOCH_KEEP_DAYS: f64 = 30.0;
const LIVE_EPOCH_THREADS: usize = 4;

async fn keep_live_epoch(db: &Database, refreshed: bool) {
    let now_jd = flare::Time::now().to_jd();
    let current = match mpcorb::stored_epochs(
        db,
        now_jd - LIVE_EPOCH_LEAD_DAYS,
        now_jd + LIVE_EPOCH_LEAD_DAYS,
        true,
    )
    .await
    {
        Ok(epochs) => epochs.into_iter().max_by(f64::total_cmp),
        Err(error) => {
            log_error!(WARN, error, "could not read the live propagation epochs");
            return;
        }
    };
    if current.is_some() && !refreshed {
        return;
    }
    let orbits = match mpcorb::load_mpcorb(db).await {
        Ok(orbits) => orbits,
        Err(error) => {
            log_error!(WARN, error, "could not read MPC_orbits to propagate");
            return;
        }
    };
    let (live, past) = match (
        mpcorb::stored_epochs(db, 0.0, f64::MAX, true).await,
        mpcorb::stored_epochs(db, 0.0, f64::MAX, false).await,
    ) {
        (Ok(live), Ok(past)) => (live, past),
        (Err(error), _) | (_, Err(error)) => {
            log_error!(WARN, error, "could not list the propagation epochs");
            return;
        }
    };
    let reference = current.or_else(|| live.iter().chain(&past).copied().max_by(f64::total_cmp));
    let changed = match reference {
        Some(epoch) => match mpcorb::stale_orbits(db, &orbits, epoch).await {
            Ok(stale) => stale,
            Err(error) => {
                log_error!(WARN, error, "could not read the latest propagation epoch");
                return;
            }
        },
        None => Vec::new(),
    };
    let started = chrono::Utc::now().timestamp();
    let orbits_changed = !changed.is_empty();
    let older_live: Vec<f64> = live
        .into_iter()
        .filter(|&e| Some(e) != current && e > now_jd - LIVE_EPOCH_KEEP_DAYS)
        .collect();
    for (epochs, is_live) in [(past, false), (older_live, true)] {
        if epochs.is_empty() || changed.is_empty() {
            continue;
        }
        info!(
            epochs = epochs.len(),
            orbits = changed.len(),
            "propagating changed orbits to the stored epochs"
        );
        if let Err(error) = mpcorb::propagate_to_epochs(
            db,
            &changed,
            &epochs,
            is_live,
            LIVE_EPOCH_THREADS,
            |_, _| async { true },
        )
        .await
        {
            log_error!(
                WARN,
                error,
                "N-body propagation to the stored epochs failed"
            );
            return;
        }
    }
    let (epoch, orbits) = match current {
        Some(epoch) => (epoch, changed),
        None => ((now_jd + LIVE_EPOCH_LEAD_DAYS).floor() + 0.5, orbits),
    };
    info!(
        epoch,
        orbits = orbits.len(),
        "propagating MPC_orbits to the live epoch"
    );
    match mpcorb::propagate_to_epochs(
        db,
        &orbits,
        &[epoch],
        true,
        LIVE_EPOCH_THREADS,
        |_, _| async { true },
    )
    .await
    {
        Ok(written) => info!(epoch, written, "live epoch propagated"),
        Err(error) => {
            log_error!(WARN, error, "N-body propagation to the live epoch failed");
            return;
        }
    }
    match mpcorb::stored_epochs(db, 0.0, now_jd - LIVE_EPOCH_KEEP_DAYS, true).await {
        Ok(old) if !old.is_empty() => {
            if let Err(error) = mpcorb::drop_epochs(db, &old).await {
                log_error!(WARN, error, "could not drop old live epochs");
            }
        }
        Ok(_) => {}
        Err(error) => log_error!(WARN, error, "could not list old live epochs"),
    }
    if orbits_changed {
        let task_type = rematch_track_designations::TASK_TYPE;
        if let Err(error) = schedule::submit(
            db,
            format!("sched:{task_type}:{started}"),
            task_type,
            serde_json::json!({ "orbits_changed_since": started as f64 }),
        )
        .await
        {
            log_error!(
                WARN,
                error,
                "could not queue the match of unnamed tracks to the changed orbits"
            );
        }
    }
}

/// Sample one aux record at random and warn if it is missing crossmatches for
/// any catalog declared under `crossmatch.<survey>` in the config, excluding
/// watchlist catalogs (prefixed with `watchlist_`). The live pipeline only
/// crossmatches at first insert, so newly added catalogs never reach
/// pre-existing records — the user has to run `reprocess_crossmatch`.
async fn warn_if_missing_crossmatches(survey: &Survey, db: &Database, config: &AppConfig) {
    let configured: Vec<&CatalogXmatchConfig> = match config.crossmatch.get(survey) {
        Some(v) if !v.is_empty() => v
            .iter()
            .filter(|c| !c.catalog.starts_with(WATCHLIST_PREFIX))
            .collect(),
        _ => return,
    };
    if configured.is_empty() {
        return;
    }
    let aux_collection: Collection<Document> = db.collection(&format!("{}_alerts_aux", survey));

    let mut cursor = match aux_collection
        .aggregate(vec![
            doc! { "$sample": { "size": 1 } },
            doc! { "$project": { "_id": 1, "cross_matches": 1 } },
        ])
        .await
    {
        Ok(c) => c,
        Err(e) => {
            warn!(survey = %survey, error = %e, "crossmatch coverage check: failed to sample");
            return;
        }
    };
    let sample = match cursor.try_next().await {
        Ok(Some(d)) => d,
        Ok(None) => return,
        Err(e) => {
            warn!(survey = %survey, error = %e, "crossmatch coverage check: failed to fetch sample");
            return;
        }
    };

    let object_id = sample.get_str("_id").unwrap_or("<unknown>").to_string();
    let cross_matches = sample.get_document("cross_matches").ok();
    let missing: Vec<&str> = configured
        .iter()
        .filter(|c| match cross_matches {
            Some(cm) => !cm.contains_key(&c.catalog),
            None => true,
        })
        .map(|c| c.catalog.as_str())
        .collect();

    if !missing.is_empty() {
        warn!(
            survey = %survey,
            sampled_object_id = %object_id,
            missing_catalogs = ?missing,
            "The configured catalogs `{}` are missing from the cross_matches of a random alerts_aux sample `{}`. \
             This may indicate that newly added catalogs have not been reprocessed for existing records. \
             The scheduler only crossmatches new alerts_aux, so existing objects \
             will not be updated with new catalogs. To populate the detected missing crossmatches \
             for existing records, run `reprocess_crossmatch --survey {} --catalogs {}` \
             with the appropriate processes and batch_size.",
            missing.join(", "),
            object_id,
            survey.to_string().to_lowercase(),
            missing.join(",")
        );
    }
}

#[derive(Parser)]
struct Cli {
    /// Name of stream/survey to process alerts for.
    #[arg(value_enum)]
    survey: Survey,

    /// Path to the configuration file
    #[arg(long, value_name = "FILE")]
    config: Option<String>,

    /// UUID associated with this instance of the scheduler, generated
    /// automatically if not provided
    #[arg(long, env = "BOOM_SCHEDULER_INSTANCE_ID")]
    instance_id: Option<Uuid>,

    /// Name of the environment where this instance is deployed
    #[arg(long, env = "BOOM_DEPLOYMENT_ENV", default_value = "dev")]
    deployment_env: String,
}

// Not `#[instrument]`'d: the scheduler runs for the process lifetime, so every
// per-alert span would hang off one unbounded root. Survey is in `service.name`.
async fn run(
    args: Cli,
    meter_provider: Option<SdkMeterProvider>,
    tracer_provider: Option<SdkTracerProvider>,
) {
    let default_config_path = "config.yaml".to_string();
    let config_path = args.config.unwrap_or_else(|| {
        warn!("no config file provided, using {}", default_config_path);
        default_config_path
    });
    let config = AppConfig::from_path(&config_path).unwrap();

    let worker_config = config
        .workers
        .get(&args.survey)
        .expect("could not retrieve worker config for survey");
    let n_alert = worker_config.alert.n_workers;
    let n_enrichment = worker_config.enrichment.n_workers;
    let n_filter = worker_config.filter.n_workers;

    let db: Database = config
        .build_db()
        .await
        .expect("could not create mongodb client");
    initialize_survey_indexes(&args.survey, &db)
        .await
        .expect("could not initialize indexes");

    // Create the Milvus collection once, up front, to avoid workers racing to
    // create it themselves. Safe to call if it already exists. ZTF-only.
    //
    // Logged rather than fatal: Milvus is an optional add-on, so a provisioning
    // failure must not stop the scheduler from ingesting alerts. The enrichment
    // workers pause their uploads and retry, so this recovers on its own once
    // Milvus is reachable and the collection exists. Missing credentials never
    // recover, so they are fatal.
    if config.milvus.write_embeddings && args.survey == Survey::Ztf {
        match MilvusClient::connect(&config.milvus).await {
            Ok(mut milvus) => {
                if let Err(error) = milvus.ensure_embedding_collection().await {
                    log_error!(
                        WARN,
                        error,
                        "could not provision the milvus embeddings collection; \
                         embedding uploads will be paused until it exists"
                    );
                }
            }
            Err(MilvusError::MissingCredentials) => {
                panic!("milvus.write_embeddings is on but BOOM_MILVUS__USERNAME and BOOM_MILVUS__PASSWORD are not both set")
            }
            Err(error) => log_error!(
                WARN,
                error,
                "could not connect to milvus to provision the embeddings collection; \
                 embedding uploads will be paused until it is reachable"
            ),
        }
    }

    if let Some(xmatch_configs) = config.crossmatch.get(&args.survey) {
        initialize_angular_size_indexes(xmatch_configs, &db)
            .await
            .expect("could not initialize angular-size catalog indexes");
    }

    warn_if_missing_crossmatches(&args.survey, &db, &config).await;

    #[cfg(target_os = "linux")]
    validate_gpu_configuration_for_survey(&args.survey, &config)
        .expect("GPU configuration is invalid for the survey");

    // Only ZTF needs these; LSST carries the vectors in its own packet.
    if args.survey == Survey::Ztf {
        let (first_check_done, first_check) = oneshot::channel();
        tokio::spawn(
            keep_mpc_orbits_fresh(db.clone(), first_check_done)
                .instrument(info_span!("mpc orbits refresh")),
        );
        // Enrichment stores geometry for good, so let a due refresh land before it starts.
        if timeout(MPC_ORBITS_STARTUP_WAIT, first_check).await.is_err() {
            warn!(
                waited_seconds = MPC_ORBITS_STARTUP_WAIT.as_secs(),
                "MPC_orbits refresh is still running, starting the workers anyway"
            );
        }
    }

    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
    tokio::spawn(
        async {
            info!("waiting for ctrl-c");
            tokio::signal::ctrl_c()
                .await
                .expect("failed to listen for ctrl-c event");
            info!("received ctrl-c, sending shutdown signal");
            shutdown_tx
                .send(())
                .expect("failed to send shutdown signal, receiver disconnected");
        }
        .instrument(info_span!("sigint handler")),
    );

    // A pool conserves VRAM; None makes each CPU worker load its own models.
    let shared_model_pool = if matches!(args.survey, Survey::Ztf) && config.gpu.is_active() {
        Some(
            SharedModelPool::load(&config.gpu.device_ids)
                .expect("failed to load ONNX models on GPU"),
        )
    } else {
        None
    };

    let alert_queues: Vec<String> = if args.survey == Survey::Argus {
        ArgusLane::ALL.iter().map(ArgusLane::alert_queue).collect()
    } else {
        vec![args.survey.alert_input_queue()]
    };
    let in_flight_queues: Vec<String> = if args.survey == Survey::Argus {
        ArgusLane::ALL
            .iter()
            .flat_map(|lane| [lane.enrichment_queue(), lane.filter_queue()])
            .collect()
    } else {
        vec![
            args.survey.enrichment_input_queue(),
            args.survey.filter_input_queue(),
        ]
    };

    match config.build_redis().await {
        Ok(mut con) => {
            for queue in &alert_queues {
                match recover_temp_queue(&mut con, queue).await {
                    Ok(0) => {}
                    Ok(recovered) => {
                        warn!(
                            recovered,
                            queue, "requeued alerts left in the alert temp queue"
                        )
                    }
                    Err(error) => log_error!(WARN, error, "failed to recover the alert temp queue"),
                }
            }
            for queue in &in_flight_queues {
                match recover_in_flight_queues(&mut con, queue).await {
                    Ok(0) => {}
                    Ok(recovered) => {
                        warn!(
                            recovered,
                            queue, "requeued alerts left in flight by dead workers"
                        )
                    }
                    Err(error) => log_error!(WARN, error, "failed to recover in-flight alerts"),
                }
            }
        }
        Err(error) => log_error!(
            WARN,
            error,
            "failed to connect to redis for temp queue recovery"
        ),
    }

    let (mut alert_pools, mut enrichment_pools, mut filter_pools) = if args.survey == Survey::Argus
    {
        (
            lane_pools(
                WorkerType::Alert,
                n_alert,
                &worker_config.alert.lanes,
                &config_path,
            ),
            lane_pools(
                WorkerType::Enrichment,
                n_enrichment,
                &worker_config.enrichment.lanes,
                &config_path,
            ),
            lane_pools(
                WorkerType::Filter,
                n_filter,
                &worker_config.filter.lanes,
                &config_path,
            ),
        )
    } else {
        (
            vec![ThreadPool::new(
                WorkerType::Alert,
                n_alert,
                args.survey.clone(),
                config_path.clone(),
                None,
            )],
            vec![ThreadPool::new(
                WorkerType::Enrichment,
                n_enrichment,
                args.survey.clone(),
                config_path.clone(),
                shared_model_pool,
            )],
            vec![ThreadPool::new(
                WorkerType::Filter,
                n_filter,
                args.survey.clone(),
                config_path,
                None,
            )],
        )
    };

    // By reference, so the supervision tick below can still borrow them mutably.
    let record_pool_metrics = |survey: &Survey,
                               alert: &[ThreadPool],
                               enrichment: &[ThreadPool],
                               filter: &[ThreadPool]| {
        for (kind, pools) in [
            ("alert", alert),
            ("enrichment", enrichment),
            ("filter", filter),
        ] {
            let (live, total) = pools_counts(pools);
            record_worker_pool_state(survey, kind, live, total);
        }
    };

    // Emit an initial sample so dashboards show running workers immediately.
    record_pool_metrics(&args.survey, &alert_pools, &enrichment_pools, &filter_pools);

    // Supervise often to respawn fast, but only log the heartbeat once a minute.
    let mut supervise_tick = tokio::time::interval(Duration::from_secs(5));
    let mut heartbeat_tick = tokio::time::interval(Duration::from_secs(60));
    // Drop the immediate first ticks; the sample above already covers t=0.
    supervise_tick.tick().await;
    heartbeat_tick.tick().await;
    loop {
        tokio::select! {
            _ = &mut shutdown_rx => {
                break;
            }
            _ = supervise_tick.tick() => {
                for pool in alert_pools
                    .iter_mut()
                    .chain(enrichment_pools.iter_mut())
                    .chain(filter_pools.iter_mut())
                {
                    pool.supervise();
                }
            }
            _ = heartbeat_tick.tick() => {
                record_pool_metrics(&args.survey, &alert_pools, &enrichment_pools, &filter_pools);
                let counts = take_heartbeat_counts();
                info!(
                    alert = %pool_state(&alert_pools),
                    enrichment = %pool_state(&enrichment_pools),
                    filter = %pool_state(&filter_pools),
                    processed = counts.alert,
                    enriched = counts.enrichment,
                    filtered = counts.filter,
                    passed = counts.passed,
                    "heartbeat: workers running"
                );
            }
        }
    }

    info!("shutting down");
    drop(alert_pools);
    drop(enrichment_pools);
    drop(filter_pools);
    if let Some(meter_provider) = meter_provider {
        if let Err(error) = meter_provider.shutdown() {
            log_error!(WARN, error, "failed to shut down the meter provider");
        }
    }
    if let Some(tracer_provider) = tracer_provider {
        if let Err(error) = tracer_provider.shutdown() {
            log_error!(WARN, error, "failed to shut down the tracer provider");
        }
    }
}

#[tokio::main]
async fn main() {
    // Before anything else, so every later config read sees the variables.
    load_dotenv();

    let args = Cli::parse();

    let instance_id = args.instance_id.unwrap_or_else(Uuid::new_v4);
    // Must match the Compose service name or Grafana loses the correlation label.
    let service_name = format!("scheduler-{}", args.survey.to_string().to_lowercase());
    let tracer_provider = init_tracing(
        service_name.clone(),
        instance_id,
        args.deployment_env.clone(),
    )
    .expect("failed to initialize tracing");

    let (subscriber, _guard) = build_subscriber_with_otel(tracer_provider.as_ref(), &service_name)
        .expect("failed to build subscriber");
    tracing::subscriber::set_global_default(subscriber).expect("failed to install subscriber");

    let meter_provider = init_metrics(service_name, instance_id, args.deployment_env.clone())
        .expect("failed to initialize metrics");

    run(args, meter_provider, tracer_provider).await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_absent_catalogue_is_always_due_a_refresh() {
        assert!(mpc_orbits_needs_refresh(None, MPC_ORBITS_MAX_AGE));
    }

    #[test]
    fn test_fresh_catalogue_is_left_alone() {
        assert!(!mpc_orbits_needs_refresh(Some(0.0), MPC_ORBITS_MAX_AGE));
        assert!(!mpc_orbits_needs_refresh(Some(3600.0), MPC_ORBITS_MAX_AGE));
    }

    #[test]
    fn test_catalogue_past_the_max_age_is_refreshed() {
        let max = MPC_ORBITS_MAX_AGE.as_secs_f64();
        assert!(!mpc_orbits_needs_refresh(
            Some(max - 1.0),
            MPC_ORBITS_MAX_AGE
        ));
        assert!(mpc_orbits_needs_refresh(Some(max), MPC_ORBITS_MAX_AGE));
        assert!(mpc_orbits_needs_refresh(
            Some(max * 10.0),
            MPC_ORBITS_MAX_AGE
        ));
    }

    // Several checks must fit in the staleness window, or one failure strands it.
    #[test]
    fn test_check_interval_leaves_room_for_retries() {
        assert!(MPC_ORBITS_CHECK_INTERVAL * 3 <= MPC_ORBITS_MAX_AGE);
    }
}
