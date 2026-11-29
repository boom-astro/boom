//! The Kafka consumer for `kafka.gcn.nasa.gov`.
//!
//! GCN authenticates with OAUTHBEARER tokens from its OIDC endpoint. The token
//! is fetched here through rdkafka's refresh callback instead of librdkafka's
//! built-in OIDC, which needs a libcurl build and hangs on macOS when that
//! libcurl links a second OpenSSL.

use super::{decode_notice, notices::datetime_to_jd, store_event, Stored};
use crate::conf::GcnConfig;
use chrono::{DateTime, Utc};
use mongodb::bson::Document;
use mongodb::Collection;
use rdkafka::client::OAuthToken;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, Consumer, ConsumerContext};
use rdkafka::message::{BorrowedMessage, Message};
use rdkafka::ClientContext;
use serde::Deserialize;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::time::Duration;
use tokio::runtime::Handle;
use tracing::{debug, error, info, warn};

const POLL_TIMEOUT: Duration = Duration::from_secs(1);
const MAX_STORE_BACKOFF: Duration = Duration::from_secs(60);
/// GCN rate-limits its token endpoint and librdkafka retries a failed refresh
/// within seconds, so each consecutive failure waits longer before the next.
const TOKEN_RETRY_BASE: Duration = Duration::from_secs(30);
const TOKEN_RETRY_MAX: Duration = Duration::from_secs(300);

#[derive(Debug, thiserror::Error)]
pub enum GcnConsumerError {
    #[error("kafka error: {0}")]
    Kafka(#[from] rdkafka::error::KafkaError),
}

struct GcnAuth {
    http: reqwest::Client,
    token_url: String,
    client_id: String,
    client_secret: String,
    runtime: Handle,
    failures: AtomicU32,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    expires_in: i64,
}

impl GcnAuth {
    fn fetch_token(&self) -> Result<OAuthToken, Box<dyn std::error::Error>> {
        let issued_ms = Utc::now().timestamp_millis();
        let response: TokenResponse = self.runtime.block_on(async {
            let response = self
                .http
                .post(&self.token_url)
                .basic_auth(&self.client_id, Some(&self.client_secret))
                .form(&[("grant_type", "client_credentials")])
                .send()
                .await?;
            let status = response.status();
            if !status.is_success() {
                let body = response.text().await.unwrap_or_default();
                return Err(format!("token endpoint answered {status}: {}", body.trim()).into());
            }
            Ok::<_, Box<dyn std::error::Error>>(response.json().await?)
        })?;
        debug!(expires_in = response.expires_in, "fetched a GCN token");
        Ok(OAuthToken {
            token: response.access_token,
            principal_name: self.client_id.clone(),
            lifetime_ms: issued_ms + response.expires_in * 1000,
        })
    }
}

impl ClientContext for GcnAuth {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = true;

    // Called from `poll`, so on the consumer's own thread rather than a runtime worker.
    fn generate_oauth_token(
        &self,
        _oauthbearer_config: Option<&str>,
    ) -> Result<OAuthToken, Box<dyn std::error::Error>> {
        let failures = self.failures.load(Ordering::Relaxed);
        if failures > 0 {
            let wait = TOKEN_RETRY_BASE
                .saturating_mul(1 << (failures - 1).min(4))
                .min(TOKEN_RETRY_MAX);
            warn!(failures, ?wait, "waiting before fetching a GCN token again");
            std::thread::sleep(wait);
        }
        let token = self.fetch_token();
        match &token {
            Ok(_) => self.failures.store(0, Ordering::Relaxed),
            Err(_) => {
                self.failures.fetch_add(1, Ordering::Relaxed);
            }
        }
        token
    }
}

impl ConsumerContext for GcnAuth {}

pub struct GcnConsumer {
    consumer: BaseConsumer<GcnAuth>,
    events: Collection<Document>,
    runtime: Handle,
}

impl GcnConsumer {
    /// Subscribe to `config.topics`. Must not be called on a runtime worker
    /// thread, as connecting may fetch a token.
    pub fn new(
        config: &GcnConfig,
        events: Collection<Document>,
        runtime: Handle,
    ) -> Result<Self, GcnConsumerError> {
        let auth = GcnAuth {
            http: reqwest::Client::new(),
            token_url: config.token_url.clone(),
            client_id: config.client_id.clone(),
            client_secret: config.client_secret.clone(),
            runtime: runtime.clone(),
            failures: AtomicU32::new(0),
        };
        let consumer: BaseConsumer<GcnAuth> = ClientConfig::new()
            .set("bootstrap.servers", &config.server)
            .set("group.id", &config.group_id)
            .set("security.protocol", "SASL_SSL")
            .set("sasl.mechanisms", "OAUTHBEARER")
            // A new group starts from what the broker still retains.
            .set("auto.offset.reset", "earliest")
            // Offsets are stored by hand once a notice is in the database.
            .set("enable.auto.offset.store", "false")
            // The broker resolves to IPv6 too, which some cluster nodes cannot route.
            .set("broker.address.family", "v4")
            .create_with_context(auth)?;
        let topics: Vec<&str> = config.topics.iter().map(String::as_str).collect();
        consumer.subscribe(&topics)?;
        info!(?topics, server = %config.server, group = %config.group_id, "subscribed to GCN");
        Ok(GcnConsumer {
            consumer,
            events,
            runtime,
        })
    }

    /// Consume until `stop` is set. Blocks, so run it on a blocking thread.
    pub fn run(&self, stop: &AtomicBool) {
        while !stop.load(Ordering::Relaxed) {
            let message = match self.consumer.poll(POLL_TIMEOUT) {
                None => continue,
                Some(Err(error)) => {
                    warn!(%error, "kafka error");
                    continue;
                }
                Some(Ok(message)) => message,
            };
            if !self.handle(&message, stop) {
                // Asked to stop before the notice was stored; it is redelivered on restart.
                break;
            }
            if let Err(error) = self.consumer.store_offset_from_message(&message) {
                warn!(%error, "cannot store the offset");
            }
        }
    }

    /// False only when asked to stop before the notice could be stored.
    fn handle(&self, message: &BorrowedMessage, stop: &AtomicBool) -> bool {
        let topic = message.topic();
        let Some(payload) = message.payload() else {
            return true;
        };
        let published_jd = message
            .timestamp()
            .to_millis()
            .and_then(DateTime::from_timestamp_millis)
            .map_or_else(|| datetime_to_jd(Utc::now()), datetime_to_jd);
        let event = match decode_notice(topic, payload, published_jd) {
            Ok(Some(event)) => event,
            Ok(None) => {
                debug!(topic, "skipping a test notice");
                return true;
            }
            Err(error) => {
                warn!(topic, %error, "cannot parse the notice; skipping it");
                return true;
            }
        };

        let id = event.id();
        let mut backoff = Duration::from_secs(1);
        loop {
            match self.runtime.block_on(store_event(&self.events, &event)) {
                Ok(Stored::Applied) => {
                    info!(id, notice_type = event.notice_type, "stored a GCN notice");
                    return true;
                }
                Ok(Stored::Stale) => {
                    info!(
                        id,
                        notice_type = event.notice_type,
                        "a later notice is already stored"
                    );
                    return true;
                }
                Err(error) => {
                    error!(id, %error, ?backoff, "cannot store the notice; retrying");
                    if stop.load(Ordering::Relaxed) {
                        return false;
                    }
                    std::thread::sleep(backoff);
                    backoff = (backoff * 2).min(MAX_STORE_BACKOFF);
                }
            }
        }
    }
}
