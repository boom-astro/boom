use reqwest::{Client, Response, StatusCode, Url};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    env, fs,
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

const MAX_BODY: usize = 4 * 1024 * 1024;
pub(super) const MAX_BATCH: usize = 64;

#[derive(Clone, Copy)]
pub(super) enum RemoteModel {
    AppleCider,
    BtsBot,
}

impl RemoteModel {
    fn key(self) -> &'static str {
        match self {
            Self::AppleCider => "cider",
            Self::BtsBot => "btsbot",
        }
    }

    fn route(self) -> &'static str {
        match self {
            Self::AppleCider => "applecider",
            Self::BtsBot => "btsbot",
        }
    }

    fn widths(self) -> &'static [usize] {
        match self {
            Self::AppleCider => &[8, 8, 384],
            Self::BtsBot => &[1],
        }
    }
}

#[derive(Clone, Deserialize)]
struct Provider {
    endpoint: String,
    models: HashMap<String, String>,
    #[serde(default)]
    queued: bool,
}

impl Provider {
    fn serves(&self, model: RemoteModel, digest: &str) -> bool {
        self.models
            .get(model.route())
            .is_some_and(|sha| sha == digest)
            && https_endpoint(&self.endpoint).is_ok()
    }
}

#[derive(Deserialize)]
struct Lease {
    #[serde(flatten)]
    provider: Provider,
    expires_at: u64,
}

#[derive(Deserialize)]
struct Config {
    #[serde(default)]
    providers: Vec<Provider>,
    discovery_url: Option<String>,
    #[serde(default = "default_timeout")]
    timeout_ms: u64,
}

fn default_timeout() -> u64 {
    1500
}

#[derive(Debug, thiserror::Error)]
pub(super) enum RemoteError {
    #[error("invalid remote inference configuration")]
    Config,
    #[error("remote inference deadline exceeded")]
    Timeout,
    #[error("remote inference transport failed")]
    Transport,
    #[error("invalid remote inference response")]
    InvalidResponse,
    #[error("remote inference unavailable")]
    Unavailable,
}

pub(super) struct RemoteInference {
    config: Config,
    client: Client,
    token: String,
    digests: HashMap<&'static str, String>,
    next: AtomicUsize,
}

impl RemoteInference {
    pub(super) fn from_environment() -> Result<Option<Self>, RemoteError> {
        let Some(path) = env::var_os("BOOM_ZTF_INFERENCE_CONFIG").filter(|path| !path.is_empty())
        else {
            return Ok(None);
        };
        let config: Config =
            serde_json::from_slice(&fs::read(path).map_err(|_| RemoteError::Config)?)
                .map_err(|_| RemoteError::Config)?;
        let token = env::var("BOOM_ZTF_INFERENCE_TOKEN").map_err(|_| RemoteError::Config)?;
        if token.len() < 32
            || !(100..=30_000).contains(&config.timeout_ms)
            || config.providers.len() > 32
            || (config.providers.is_empty() && config.discovery_url.is_none())
        {
            return Err(RemoteError::Config);
        }
        for provider in &config.providers {
            https_endpoint(&provider.endpoint)?;
        }
        if let Some(url) = &config.discovery_url {
            https_endpoint(url)?;
        }
        let mut digests = HashMap::new();
        for model in [RemoteModel::AppleCider, RemoteModel::BtsBot] {
            let spec = super::version::ZTF_MODELS
                .iter()
                .find(|spec| spec.field == model.key())
                .ok_or(RemoteError::Config)?;
            digests.insert(
                model.key(),
                super::version::hash_file(spec.path).map_err(|_| RemoteError::Config)?,
            );
        }
        let client = Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_millis(config.timeout_ms))
            .build()
            .map_err(|_| RemoteError::Config)?;
        Ok(Some(Self {
            config,
            client,
            token,
            digests,
            next: AtomicUsize::new(0),
        }))
    }

    pub(super) fn can_route(&self, model: RemoteModel) -> bool {
        self.config.discovery_url.is_some()
            || self
                .config
                .providers
                .iter()
                .any(|provider| provider.serves(model, &self.digests[model.key()]))
    }

    pub(super) fn deadline(&self) -> tokio::time::Instant {
        tokio::time::Instant::now() + Duration::from_millis(self.config.timeout_ms)
    }

    async fn pick(&self, model: RemoteModel, digest: &str) -> Result<Provider, RemoteError> {
        let mut providers: Vec<_> = self
            .config
            .providers
            .iter()
            .filter(|p| p.serves(model, digest))
            .cloned()
            .collect();
        if let Some(url) = &self.config.discovery_url {
            if let Ok(Ok(response)) = tokio::time::timeout(
                Duration::from_millis(self.config.timeout_ms / 3),
                self.client.get(url).bearer_auth(&self.token).send(),
            )
            .await
            {
                if response.status().is_success() {
                    if let Ok(bytes) = bounded_body(response, 128 * 1024).await {
                        if let Ok(leases) = serde_json::from_slice::<Vec<Lease>>(&bytes) {
                            let now = SystemTime::now()
                                .duration_since(UNIX_EPOCH)
                                .map_err(|_| RemoteError::Unavailable)?
                                .as_secs();
                            providers.extend(
                                leases
                                    .into_iter()
                                    .take(128)
                                    .filter(|lease| {
                                        lease.expires_at > now
                                            && lease.provider.serves(model, digest)
                                    })
                                    .map(|lease| lease.provider),
                            );
                        }
                    }
                }
            }
        }
        if providers.is_empty() {
            return Err(RemoteError::Unavailable);
        }
        Ok(providers.swap_remove(self.next.fetch_add(1, Ordering::Relaxed) % providers.len()))
    }

    pub(super) async fn predict(
        &self,
        model: RemoteModel,
        candids: &[i64],
        tensors: Vec<u8>,
    ) -> Result<Vec<Vec<f32>>, RemoteError> {
        let digest = &self.digests[model.key()];
        let duration = Duration::from_millis(self.config.timeout_ms);
        tokio::time::timeout(duration, async {
            let provider = self.pick(model, digest).await?;
            self.request(&provider, model, candids, digest, tensors)
                .await
        })
        .await
        .map_err(|_| RemoteError::Timeout)?
    }

    async fn request(
        &self,
        provider: &Provider,
        model: RemoteModel,
        candids: &[i64],
        digest: &str,
        tensors: Vec<u8>,
    ) -> Result<Vec<Vec<f32>>, RemoteError> {
        let base = provider.endpoint.trim_end_matches('/');
        let url = if provider.queued {
            format!("{base}/v1/jobs/{}/{}", model.route(), uuid::Uuid::new_v4())
        } else {
            format!("{base}/v1/predict/{}", model.route())
        };
        let body = encode(candids, digest, tensors)?;
        let mut response = self
            .client
            .post(&url)
            .bearer_auth(&self.token)
            .header("Content-Type", "application/octet-stream")
            .body(body)
            .send()
            .await
            .map_err(|_| RemoteError::Transport)?;
        while provider.queued && response.status() == StatusCode::ACCEPTED {
            tokio::time::sleep(Duration::from_millis(25)).await;
            response = self
                .client
                .get(&url)
                .bearer_auth(&self.token)
                .send()
                .await
                .map_err(|_| RemoteError::Transport)?;
        }
        if response.status() != StatusCode::OK {
            return Err(RemoteError::Unavailable);
        }
        decode(
            &bounded_body(response, MAX_BODY).await?,
            candids,
            digest,
            model.widths(),
        )
    }
}

fn https_endpoint(endpoint: &str) -> Result<Url, RemoteError> {
    let url = Url::parse(endpoint).map_err(|_| RemoteError::Config)?;
    if url.scheme() != "https"
        || url.host_str().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
    {
        return Err(RemoteError::Config);
    }
    Ok(url)
}

async fn bounded_body(mut response: Response, limit: usize) -> Result<Vec<u8>, RemoteError> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| RemoteError::Transport)? {
        if chunk.len() > limit - bytes.len() {
            return Err(RemoteError::InvalidResponse);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

#[derive(Serialize)]
struct RequestHeader<'a> {
    version: u8,
    candids: &'a [i64],
    model_sha256: &'a str,
}

fn encode(ids: &[i64], digest: &str, tensors: Vec<u8>) -> Result<Vec<u8>, RemoteError> {
    let header = serde_json::to_vec(&RequestHeader {
        version: 1,
        candids: ids,
        model_sha256: digest,
    })
    .map_err(|_| RemoteError::Config)?;
    let size = 4 + header.len() + tensors.len();
    if ids.is_empty() || ids.len() > MAX_BATCH || size > MAX_BODY {
        return Err(RemoteError::Config);
    }
    let mut body = Vec::with_capacity(size);
    body.extend_from_slice(&(header.len() as u32).to_le_bytes());
    body.extend_from_slice(&header);
    body.extend(tensors);
    Ok(body)
}

#[derive(Deserialize)]
struct ResultHeader {
    version: u8,
    candids: Vec<i64>,
    model_sha256: String,
    widths: Vec<usize>,
}

fn decode(
    data: &[u8],
    ids: &[i64],
    digest: &str,
    widths: &[usize],
) -> Result<Vec<Vec<f32>>, RemoteError> {
    let (prefix, rest) = data
        .split_first_chunk::<4>()
        .ok_or(RemoteError::InvalidResponse)?;
    let header_size = u32::from_le_bytes(*prefix) as usize;
    let (header, mut raw) = rest
        .split_at_checked(header_size)
        .ok_or(RemoteError::InvalidResponse)?;
    let header: ResultHeader =
        serde_json::from_slice(header).map_err(|_| RemoteError::InvalidResponse)?;
    if header.version != 1
        || header.candids != ids
        || header.model_sha256 != digest
        || header.widths != widths
        || raw.len() != ids.len() * widths.iter().sum::<usize>() * 4
    {
        return Err(RemoteError::InvalidResponse);
    }
    widths
        .iter()
        .map(|width| {
            let (bytes, tail) = raw.split_at(ids.len() * width * 4);
            raw = tail;
            bytes
                .as_chunks::<4>()
                .0
                .iter()
                .map(|chunk| {
                    let value = f32::from_le_bytes(*chunk);
                    value
                        .is_finite()
                        .then_some(value)
                        .ok_or(RemoteError::InvalidResponse)
                })
                .collect()
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn an_unresponsive_provider_respects_the_request_timeout() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let (_connection, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let router = RemoteInference {
            config: Config {
                providers: vec![],
                discovery_url: None,
                timeout_ms: 100,
            },
            client: Client::builder()
                .timeout(Duration::from_millis(100))
                .build()
                .unwrap(),
            token: "test".to_string(),
            digests: HashMap::new(),
            next: AtomicUsize::new(0),
        };
        let provider = Provider {
            endpoint: format!("http://{address}"),
            models: HashMap::new(),
            queued: false,
        };
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            router.request(&provider, RemoteModel::AppleCider, &[8], "sha", vec![0]),
        )
        .await
        .unwrap();
        assert!(matches!(result, Err(RemoteError::Transport)));
        task.abort();
    }

    #[test]
    fn response_requires_expected_digest_rows_widths_and_finite_values() {
        let header = br#"{"version":1,"candids":[8],"model_sha256":"sha","widths":[1]}"#;
        let mut response = (header.len() as u32).to_le_bytes().to_vec();
        response.extend_from_slice(header);
        response.extend_from_slice(&3_f32.to_le_bytes());
        assert_eq!(decode(&response, &[8], "sha", &[1]).unwrap(), [vec![3.0]]);
        assert!(decode(&response, &[9], "sha", &[1]).is_err());
        assert!(decode(&response, &[8], "new", &[1]).is_err());
        assert!(decode(&response, &[8], "sha", &[2]).is_err());
        response.truncate(response.len() - 4);
        response.extend_from_slice(&f32::NAN.to_le_bytes());
        assert!(decode(&response, &[8], "sha", &[1]).is_err());
    }
}
