#![recursion_limit = "512"] // for large bson docs and CutoutStorage's s3 client
use actix_web::middleware::from_fn;
use actix_web::{middleware::Logger, web, App, HttpMessage, HttpServer};
use boom::api::analytics::AnalyticsClient;
use boom::api::auth::{auth_middleware, babamul_auth_middleware, get_auth};
use boom::api::db::build_db_api;
use boom::api::docs::{ApiDoc, BabamulApiDoc};
use boom::api::email::EmailService;
use boom::api::observability::request_metrics_middleware;
use boom::api::routes;
use boom::api::routes::babamul::BabamulUser;
use boom::api::routes::users::User;
use boom::conf::{load_dotenv, AppConfig};
use boom::milvus::MilvusClient;
use boom::utils::cutouts::CutoutStorage;
use boom::utils::enums::Survey;
use boom::utils::o11y::{
    logging::{build_subscriber_with_otel, log_error, WARN},
    metrics::init_metrics,
    tracing::init_tracing,
};
use std::collections::HashMap;
use utoipa::OpenApi;
use utoipa_scalar::{Scalar, Servable};
use uuid::Uuid;

// glibc keeps freed memory in per-thread arenas; jemalloc reuses it across workers and returns it to the OS.
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[actix_web::main]
async fn main() -> std::io::Result<()> {
    // Load environment variables from .env file before anything else
    load_dotenv();
    let config = AppConfig::from_default_path().unwrap();
    let database = build_db_api(&config).await.unwrap();
    let auth = get_auth(&config, &database).await.unwrap();
    let port = config.api.port;
    let deployment_env = std::env::var("BOOM_DEPLOYMENT_ENV").unwrap_or_else(|_| "dev".to_string());
    let instance_id = Uuid::new_v4();
    let tracer_provider = init_tracing(String::from("api"), instance_id, deployment_env.clone())
        .expect("failed to initialize tracing");
    let meter_provider = init_metrics(String::from("api"), instance_id, deployment_env)
        .expect("failed to initialize metrics");

    // Install a tracing subscriber that fans out to stdout and the OTLP
    // pipeline (Tempo). actix's `Logger` middleware emits access logs via the
    // `log` crate, so install `LogTracer` to forward them into tracing —
    // tracing-subscriber does NOT do this automatically.
    let (subscriber, _guard) = build_subscriber_with_otel(tracer_provider.as_ref(), "api")
        .expect("failed to build subscriber");
    tracing::subscriber::set_global_default(subscriber).expect("failed to install subscriber");
    tracing_log::LogTracer::init().expect("failed to install LogTracer");

    // Initialize email service
    let email_service = EmailService::new();

    // Build cutout storage for each survey once at startup
    let mut cutout_storage_map: HashMap<Survey, CutoutStorage> = HashMap::new();
    for survey in [
        Survey::Ztf,
        Survey::Lsst,
        Survey::Decam,
        Survey::Winter,
        Survey::Askap,
        Survey::Argus,
        Survey::Roman,
        Survey::Jwst,
        Survey::ZtfSkydiff,
    ] {
        let storage = config
            .build_cutout_storage(&survey)
            .await
            .unwrap_or_else(|e| {
                panic!("Failed to initialize cutout storage for {}: {}", survey, e)
            });
        cutout_storage_map.insert(survey, storage);
    }
    let cutout_storages = web::Data::new(cutout_storage_map);

    // The client is built now but opens its connection on first use, so if
    // Milvus is down when the API starts, the embedding endpoints recover once
    // it is back, without a restart. `None` means Milvus is disabled or its
    // config is invalid.
    let milvus_client: Option<MilvusClient> = if config.milvus.read_embeddings {
        match MilvusClient::connect_lazy(&config.milvus) {
            Ok(client) => {
                tracing::info!("Milvus embedding endpoints are ENABLED");
                Some(client)
            }
            Err(e) => {
                tracing::warn!(
                    "Milvus configuration is enabled but invalid, \
                so embedding endpoints will be unavailable: {}",
                    e
                );
                None
            }
        }
    } else {
        tracing::info!(
            "Milvus configuration is currently disabled, so embedding endpoints are DISABLED"
        );
        None
    };

    let babamul_is_enabled = config.babamul.enabled;
    if babamul_is_enabled {
        tracing::info!("Babamul API endpoints are ENABLED");
        // Abandoned sign-in attempts are only cleaned up by this TTL index —
        // completed flows delete their own state, incomplete ones never do.
        if let Err(error) =
            boom::api::admin::reconcile_babamul_admins(&database, &config.babamul.admin_emails)
                .await
        {
            panic!("failed to reconcile babamul admins: {error}");
        }
        if let Err(error) = routes::babamul::oauth::ensure_oauth_state_index(&database).await {
            log_error!(WARN, error, "failed to create the OAuth TTL indexes");
        }
        // Same helper `/oauth/providers` uses, so this line always matches what
        // the client is actually offered — credentials alone are not enough.
        let providers: Vec<&str> = boom::api::oauth::enabled_providers(&config)
            .iter()
            .map(|provider| provider.as_str())
            .collect();
        if providers.is_empty() {
            tracing::info!(
                "No social sign-in providers are configured (needs a client ID and secret \
                 per provider, plus babamul.webapp_url and babamul.oauth.redirect_base_url)"
            );
        } else {
            tracing::info!("Social sign-in enabled for: {}", providers.join(", "));
        }
    } else {
        tracing::info!("Babamul API endpoints are DISABLED");
    }

    // Product analytics. Built once and shared by every worker: the background
    // flush task must be spawned a single time, not once per worker thread.
    let analytics = web::Data::new(AnalyticsClient::from_config(&config.posthog));

    // Attribute Kafka stream consumption back to Babamul users, feeding both
    // Grafana (OTel gauges) and PostHog (per-user deltas). Also spawned once,
    // outside the `HttpServer::new` closure.
    boom::api::consumption::spawn(config.clone(), database.clone(), analytics.as_ref().clone());

    // Create API docs from OpenAPI spec
    let api_doc = ApiDoc::openapi();
    let babamul_doc = BabamulApiDoc::openapi();

    let filter_simulation_enabled = config.api.filter_simulation.enabled;
    let server_result = HttpServer::new(move || {
        let mut app = App::new()
            .app_data(web::Data::new(config.clone()))
            .app_data(web::Data::new(database.clone()))
            .app_data(web::Data::new(auth.clone()))
            .app_data(web::Data::new(email_service.clone()))
            .app_data(web::Data::new(milvus_client.clone()))
            .app_data(cutout_storages.clone())
            .app_data(analytics.clone())
            .wrap(from_fn(request_metrics_middleware));

        // Conditionally register Babamul endpoints if enabled
        if babamul_is_enabled {
            let babamul_avro_schemas = routes::babamul::surveys::BabamulAvroSchemas::new();
            app = app.service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(babamul_avro_schemas))
                    .wrap(from_fn(babamul_auth_middleware))
                    // Public routes
                    .service(Scalar::with_url("/docs", babamul_doc.clone()))
                    .service(routes::babamul::surveys::get_babamul_schema)
                    .service(routes::babamul::post_babamul_signup)
                    .service(routes::babamul::post_babamul_activate)
                    .service(routes::babamul::post_babamul_auth)
                    .service(routes::babamul::post_babamul_forgot_password)
                    .service(routes::babamul::post_babamul_reset_password)
                    .service(routes::babamul::oauth::get_oauth_providers)
                    .service(routes::babamul::oauth::get_oauth_start)
                    .service(routes::babamul::oauth::get_oauth_callback)
                    .service(routes::babamul::oauth::post_oauth_complete)
                    .service(routes::babamul::oauth::post_oauth_verify)
                    // Protected routes
                    .service(routes::babamul::get_babamul_profile)
                    .service(routes::babamul::patch_babamul_profile)
                    .service(routes::babamul::post_kafka_credentials)
                    .service(routes::babamul::get_kafka_credentials)
                    .service(routes::babamul::delete_kafka_credential)
                    .service(routes::babamul::surveys::get_object)
                    .service(routes::babamul::surveys::get_classification_models)
                    .service(routes::babamul::surveys::classify_object)
                    .service(routes::babamul::surveys::get_object_xmatches)
                    .service(routes::babamul::surveys::get_objects_xmatches)
                    .service(routes::babamul::surveys::get_objects)
                    .service(routes::babamul::surveys::cone_search_objects)
                    .service(routes::babamul::surveys::get_cutouts)
                    .service(routes::babamul::surveys::get_batch_cutouts)
                    .service(routes::babamul::surveys::get_track)
                    .service(routes::babamul::surveys::get_alerts)
                    .service(routes::babamul::surveys::cone_search_alerts)
                    .service(routes::babamul::surveys::get_villar_fit)
                    .service(routes::babamul::stats::get_nightly_stats)
                    .service(routes::babamul::stats::get_collection_stats)
                    .service(routes::babamul::stats::get_kafka_stats)
                    .service(routes::babamul::stats::get_live_ingest)
                    .service(routes::babamul::stats::post_stats_refresh)
                    .service(routes::babamul::tokens::get_tokens)
                    .service(routes::babamul::tokens::post_token)
                    .service(routes::babamul::tokens::delete_token)
                    .service(routes::babamul::admin::get_admin_users)
                    .service(routes::babamul::admin::patch_admin_user)
                    .service(routes::babamul::embeddings::post_babamul_similar_objects)
                    .service(routes::babamul::embeddings::get_babamul_embeddings_count)
                    // Larger JSON limit for skymap uploads (~130 MB base64). This
                    // prefix-less scope swallows any sibling after it, so keep it last.
                    .service(
                        actix_web::web::scope("")
                            .app_data(web::JsonConfig::default().limit(209_715_200))
                            .service(routes::babamul::surveys::skymap_search_alerts),
                    ),
            )
        }

        app.service(
            actix_web::web::scope("")
                .wrap(from_fn(auth_middleware))
                // Public routes
                .service(Scalar::with_url("/docs", api_doc.clone()))
                .service(routes::info::get_health)
                .service(routes::auth::post_auth)
                // Protected routes
                .service(routes::info::get_db_info)
                .service(routes::kafka::get_kafka_acls)
                .service(routes::kafka::delete_kafka_credentials)
                .service(routes::filters::post_filter)
                .service(routes::filters::patch_filter)
                .service(routes::filters::validate_filter)
                .service(routes::filters::get_filters)
                .service(routes::filters::get_filter)
                .service(routes::filters::delete_filter)
                .service(routes::filters::post_filter_version)
                .service(routes::filters::get_filter_schema)
                .service(routes::users::post_user)
                .service(routes::users::get_users)
                .service(routes::users::delete_user)
                .service(routes::users::patch_watchlist_access)
                .service(routes::catalogs::get_catalogs)
                .service(routes::catalogs::get_catalog_indexes)
                .service(routes::catalogs::get_catalog_sample)
                .service(routes::catalogs::get_catalog_status)
                .service(routes::catalogs::get_catalog_exports)
                .service(routes::catalogs::download_catalog_export)
                .service(routes::tasks::get_task_types)
                .service(routes::tasks::submit_task)
                .service(routes::tasks::get_tasks)
                .service(routes::tasks::get_task_logs)
                .service(routes::tasks::cancel_task)
                .service(routes::tasks::resubmit_task)
                .service(routes::tasks::get_data_mutations)
                .service(routes::tasks::get_enrichment_status)
                .service(routes::tasks::accept_enrichment_set)
                .service(routes::tasks::unaccept_enrichment_set)
                // Registered last among the /tasks paths: actix matches in
                // registration order, so {task_id} would swallow any literal
                // /tasks/<name> added above it.
                .service(routes::tasks::get_task)
                .service(routes::queries::post_find_query)
                .service(routes::queries::post_cone_search_query)
                .service(routes::surveys::get_cutouts)
                .service(routes::surveys::get_batch_cutouts)
                .service(routes::tracks::get_all_tracks)
                .service(routes::surveys::get_tracks)
                .service(routes::surveys::get_track)
                .service(routes::queries::post_count_query)
                .service(routes::queries::post_estimated_count_query)
                .service(routes::queries::post_pipeline_query)
                .service(routes::embeddings::post_similar_objects)
                .service(routes::embeddings::get_embeddings_count)
                // Larger JSON limit for the skymap these accept (~130 MB base64).
                // This prefix-less scope swallows any sibling after it, so keep it last.
                .service(
                    actix_web::web::scope("")
                        .app_data(web::JsonConfig::default().limit(209_715_200))
                        .service(routes::filters::post_filter_test)
                        .service(routes::filters::post_filter_test_count)
                        .configure(|cfg| {
                            if filter_simulation_enabled {
                                cfg.service(routes::filters::post_filter_test_simulated);
                            }
                        }),
                )
                .wrap(
                    Logger::new(
                        r#"%a "%r" %s %b "%{Referer}i" "%{User-Agent}i" %T user=%{user}xo"#,
                    )
                    .custom_response_replace("user", |res| {
                        let extensions = res.request().extensions();
                        extensions
                            .get::<User>()
                            .map(|user| user.username.clone())
                            .or_else(|| {
                                extensions
                                    .get::<BabamulUser>()
                                    .map(|user| format!("babamul:{}", user.username))
                            })
                            .unwrap_or_else(|| "-".to_string())
                    }),
                ),
        )
    })
    .bind(("0.0.0.0", port))?
    .run()
    .await;

    // Flush any buffered metrics/spans before exiting. Without these, recent
    // telemetry can be lost on shutdown (especially for short-lived dev
    // restarts). Providers are `None` when `OTEL_SDK_DISABLED=true`.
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

    server_result
}
