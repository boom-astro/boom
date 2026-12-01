//! Consume GCN notices into `gcn_events`, `gcn_notices` and `gcn_localizations`.
//!
//! Runs only with GCN credentials (`BOOM_GCN__CLIENT_ID` and
//! `BOOM_GCN__CLIENT_SECRET`, from <https://gcn.nasa.gov/quickstart>).

use boom::conf::{load_dotenv, AppConfig};
use boom::gcn::{is_supported_topic, GcnCollections, GcnConsumer};
use boom::utils::o11y::logging::build_subscriber;
use clap::Parser;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use tokio::runtime::Handle;
use tracing::{error, info, warn};

#[derive(Parser)]
struct Cli {
    /// Path to the configuration file
    #[arg(long, value_name = "FILE", default_value = "config.yaml")]
    config: String,
}

#[tokio::main]
async fn main() {
    let (subscriber, _guard) = build_subscriber().expect("failed to build subscriber");
    tracing::subscriber::set_global_default(subscriber).expect("failed to set subscriber");
    load_dotenv();

    let cli = Cli::parse();
    let config = AppConfig::from_path(&cli.config).expect("failed to load config");
    let gcn = config.gcn.clone();
    if !gcn.has_credentials() {
        info!(
            "no GCN credentials (BOOM_GCN__CLIENT_ID, BOOM_GCN__CLIENT_SECRET); nothing to consume"
        );
        return;
    }
    if let Some(topic) = gcn.topics.iter().find(|t| !is_supported_topic(t)) {
        error!(topic, "gcn.topics names a topic with no parser");
        std::process::exit(1);
    }

    let db = config.build_db().await.expect("failed to connect to mongo");
    let gcn_collections = GcnCollections::new(&db);
    if let Err(error) = gcn_collections.initialize_indexes().await {
        error!(%error, "cannot create the GCN collection indexes");
        std::process::exit(1);
    }

    let stop = Arc::new(AtomicBool::new(false));
    listen_for_stop(stop.clone());

    let runtime = Handle::current();
    let consumer = tokio::task::spawn_blocking(move || {
        let consumer = GcnConsumer::new(&gcn, gcn_collections, runtime)?;
        consumer.run(&stop);
        Ok::<_, boom::gcn::consumer::GcnConsumerError>(())
    });
    match consumer.await {
        Ok(Ok(())) => info!("gcn consumer stopped"),
        Ok(Err(error)) => {
            error!(%error, "gcn consumer failed");
            std::process::exit(1);
        }
        Err(error) => {
            error!(%error, "gcn consumer panicked");
            std::process::exit(1);
        }
    }
}

fn listen_for_stop(stop: Arc<AtomicBool>) {
    use tokio::signal::unix::{signal, SignalKind};
    tokio::spawn(async move {
        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = terminate.recv() => {}
                }
            }
            Err(error) => {
                warn!(%error, "cannot listen for SIGTERM, so only Ctrl-C stops the consumer");
                let _ = tokio::signal::ctrl_c().await;
            }
        }
        info!("asked to stop");
        stop.store(true, Ordering::Relaxed);
    });
}
