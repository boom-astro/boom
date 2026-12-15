use std::time::Duration;

use crate::conf::ClickhouseConfig;

#[derive(thiserror::Error, Debug)]
pub enum ClickhouseError {
    #[error("clickhouse is not configured: set clickhouse.password")]
    NotConfigured,
    #[error("clickhouse request failed: {0}")]
    Request(#[from] reqwest::Error),
    #[error("invalid clickhouse url: {0}")]
    Url(#[from] url::ParseError),
    #[error("could not encode clickhouse rows: {0}")]
    Encode(#[from] serde_json::Error),
    #[error("clickhouse returned {status}: {body}")]
    Server {
        status: reqwest::StatusCode,
        body: String,
    },
}

/// A client for ClickHouse's HTTP interface.
#[derive(Clone)]
pub struct ClickhouseClient {
    http: reqwest::Client,
    url: String,
    username: String,
    password: String,
    database: String,
}

impl ClickhouseClient {
    pub fn new(config: &ClickhouseConfig) -> Result<Self, ClickhouseError> {
        if !config.is_enabled() {
            return Err(ClickhouseError::NotConfigured);
        }
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(config.timeout_seconds))
            .build()?;
        Ok(Self {
            http,
            url: config.url.clone(),
            username: config.username.clone(),
            password: config.password.clone(),
            database: config.database.clone(),
        })
    }

    pub fn database(&self) -> &str {
        &self.database
    }

    /// `database.table`, quoted for use in SQL.
    pub fn qualified(&self, table: &str) -> String {
        format!("`{}`.`{}`", self.database, table)
    }

    /// Runs a statement and returns the response body.
    pub async fn execute(&self, sql: &str) -> Result<String, ClickhouseError> {
        self.post(&[], sql.to_string().into_bytes()).await
    }

    /// Runs a query whose `{name:Type}` placeholders are bound from `params`,
    /// so values never need escaping into the SQL.
    pub async fn query(
        &self,
        sql: &str,
        params: &[(&str, &str)],
    ) -> Result<String, ClickhouseError> {
        let named: Vec<(String, &str)> = params
            .iter()
            .map(|(name, value)| (format!("param_{name}"), *value))
            .collect();
        let pairs: Vec<(&str, &str)> = named.iter().map(|(k, v)| (k.as_str(), *v)).collect();
        self.post(&pairs, sql.to_string().into_bytes()).await
    }

    /// Inserts newline-delimited JSON objects whose keys are column names.
    pub async fn insert_json_rows(
        &self,
        table: &str,
        rows: Vec<u8>,
    ) -> Result<(), ClickhouseError> {
        let query = format!("INSERT INTO {} FORMAT JSONEachRow", self.qualified(table));
        self.post(
            &[
                ("query", query.as_str()),
                // A key with no column is an error, so a field missing from the
                // schema cannot be dropped silently.
                ("input_format_skip_unknown_fields", "0"),
            ],
            rows,
        )
        .await
        .map(|_| ())
    }

    /// Inserts like [`Self::insert_json_rows`], for many small concurrent
    /// writers: the server batches them, and this returns once the batch is
    /// written, so a read that follows sees the rows.
    pub async fn insert_json_rows_batched(
        &self,
        table: &str,
        rows: Vec<u8>,
    ) -> Result<(), ClickhouseError> {
        let query = format!("INSERT INTO {} FORMAT JSONEachRow", self.qualified(table));
        self.post(
            &[
                ("query", query.as_str()),
                ("input_format_skip_unknown_fields", "0"),
                ("async_insert", "1"),
                ("wait_for_async_insert", "1"),
            ],
            rows,
        )
        .await
        .map(|_| ())
    }

    async fn post(
        &self,
        params: &[(&str, &str)],
        body: Vec<u8>,
    ) -> Result<String, ClickhouseError> {
        let url = url::Url::parse_with_params(&self.url, params)?;
        let response = self
            .http
            .post(url)
            .header("X-ClickHouse-User", &self.username)
            .header("X-ClickHouse-Key", &self.password)
            .body(body)
            .send()
            .await?;
        let status = response.status();
        let body = response.text().await?;
        if !status.is_success() {
            return Err(ClickhouseError::Server { status, body });
        }
        Ok(body)
    }
}
