use crate::alert::{askap, decam, lsst, roman, winter, ztf};
use crate::conf::AppConfig;
use crate::utils::cutouts::AlertCutout;
use crate::utils::enums::Survey;
use crate::utils::ingest_stats;
use crate::utils::worker::{WorkerCmd, WorkerQueues};
use crate::{
    conf,
    scheduler::{count_processed_alert, record_worker_retry},
    utils::{
        cutouts::{CutoutStorage, CutoutStorageError},
        db::mongify,
        fits::CutoutError,
        o11y::{
            logging::{as_error, log_error, WARN},
            metrics::SCHEDULER_METER,
        },
        retry::{
            is_transient_redis_error, retry_transient, DEFAULT_BASE_BACKOFF, DEFAULT_MAX_RETRIES,
        },
        spatial::XmatchError,
        worker::should_terminate,
    },
};

use std::collections::HashSet;
use std::{collections::HashMap, fmt::Debug, future::Future, io::Read, sync::LazyLock};

use apache_avro::{from_avro_datum, from_value, types::Value, Schema};
use futures::{future::join_all, TryStreamExt};
use mongodb::{
    bson::{doc, Bson, Document},
    Collection,
};
use opentelemetry::{
    metrics::{Counter, UpDownCounter},
    KeyValue,
};
use redis::AsyncCommands;
use serde::{de::Deserializer, Deserialize, Serialize};
use tokio::sync::mpsc;
use tracing::{debug, error, instrument, trace, warn};
use uuid::Uuid;

const SCHEMA_REGISTRY_MAGIC_BYTE: u8 = 0;

/// Delay (in milliseconds) when the input queue is empty before checking again.
/// This prevents busy-waiting when there's no work to do.
const QUEUE_EMPTY_DELAY_MS: u64 = 500;

/// Delay (in seconds) after a valkey/redis error before retrying.
/// This prevents log spam when valkey is unavailable.
const VALKEY_ERROR_DELAY_SECS: u64 = 5;

// NOTE: Global instruments are defined here because reusing instruments is
// considered a best practice. According to the `opentelemetry` crate,
// "Instruments are designed for reuse. Avoid creating new instruments
// repeatedly." One solution is to clone (cloning instruments is cheap). Another
// is to use static items, with `LazyLock` to ensure each one is only
// initialized once.

// UpDownCounter for the number of alerts currently being processed by the alert workers.
static ACTIVE: LazyLock<UpDownCounter<i64>> = LazyLock::new(|| {
    SCHEDULER_METER
        .i64_up_down_counter("alert_worker.active")
        .with_unit("{alert}")
        .with_description("Number of alerts currently being processed by the alert worker.")
        .build()
});

// Counter for the number of alerts processed by the alert workers.
static ALERT_PROCESSED: LazyLock<Counter<u64>> = LazyLock::new(|| {
    SCHEDULER_METER
        .u64_counter("alert_worker.alert.processed")
        .with_unit("{alert}")
        .with_description("Number of alerts processed by the alert worker.")
        .build()
});

#[derive(Deserialize, Serialize, Clone)]
pub struct LightcurveJdOnly {
    pub jd: f64,
}

fn decode_variable<R: Read>(reader: &mut R) -> Result<u64, SchemaRegistryError> {
    let mut i = 0u64;
    let mut buf = [0u8; 1];

    let mut j = 0;
    loop {
        if j > 9 {
            return Err(SchemaRegistryError::IntegerOverflow);
        }
        reader.read_exact(&mut buf[..])?;

        i |= (u64::from(buf[0] & 0x7F)) << (j * 7);
        if (buf[0] >> 7) == 0 {
            break;
        } else {
            j += 1;
        }
    }

    Ok(i)
}

fn decode_long<R: Read>(reader: &mut R) -> Result<i64, SchemaRegistryError> {
    let z = decode_variable(reader)?;
    if z & 0x1 == 0 {
        Ok((z >> 1) as i64)
    } else {
        Ok(!(z >> 1) as i64)
    }
}

fn read_byte_range(
    cursor: &mut std::io::Cursor<&[u8]>,
) -> Result<std::ops::Range<usize>, SchemaRegistryError> {
    let length =
        usize::try_from(decode_long(cursor)?).map_err(|_| SchemaRegistryError::MalformedHeader)?;
    let start = cursor.position() as usize;
    let end = start
        .checked_add(length)
        .filter(|end| *end <= cursor.get_ref().len())
        .ok_or(SchemaRegistryError::MalformedHeader)?;
    cursor.set_position(end as u64);
    Ok(start..end)
}

/// Read the avro container header, returning the writer schema as json and the index the data starts at.
#[instrument(skip_all, err)]
pub fn get_schema_and_startidx(avro_bytes: &[u8]) -> Result<(&str, usize), SchemaRegistryError> {
    // this is based on the Apache Avro specification 1.3.2
    // (https://avro.apache.org/docs/1.3.2/spec.html#Object+Container+Files)
    let mut cursor = std::io::Cursor::new(avro_bytes);

    // Four bytes, ASCII 'O', 'b', 'j', followed by 1
    let mut buf = [0; 4];
    cursor.read_exact(&mut buf)?;
    if buf != [b'O', b'b', b'j', 1u8] {
        return Err(SchemaRegistryError::MagicBytesError);
    }

    // Then there is the file metadata, a map of byte arrays holding the schema
    let mut schema = None;
    loop {
        let mut nb_entries = decode_long(&mut cursor)?;
        if nb_entries == 0 {
            break;
        }
        // a negative entry count is followed by the size of the block in bytes
        if nb_entries < 0 {
            nb_entries = -nb_entries;
            decode_long(&mut cursor)?;
        }
        for _ in 0..nb_entries {
            let key = read_byte_range(&mut cursor)?;
            let value = read_byte_range(&mut cursor)?;
            if &avro_bytes[key] == b"avro.schema" {
                schema = Some(value);
            }
        }
    }
    let schema = schema.ok_or(SchemaRegistryError::MalformedHeader)?;

    // Then the 16-byte, randomly-generated sync marker for this file.
    let mut buf = [0; 16];
    cursor.read_exact(&mut buf)?;

    // each avro record is preceded by:
    // 1. a variable-length integer, the number of records in the block
    // 2. a variable-length integer, the number of bytes in the block
    let nb_records = decode_long(&mut cursor)?;
    if nb_records != 1 {
        return Err(SchemaRegistryError::InvalidRecordCount(nb_records as usize));
    }
    decode_long(&mut cursor)?;

    // we now have the start index of the data
    let start_idx = cursor.position();

    Ok((
        std::str::from_utf8(&avro_bytes[schema])?,
        start_idx as usize,
    ))
}

pub fn deserialize_mjd<'de, D>(deserializer: D) -> Result<f64, D::Error>
where
    D: Deserializer<'de>,
{
    let mjd = <f64 as Deserialize>::deserialize(deserializer)?;
    Ok(mjd + 2400000.5)
}

pub fn deserialize_mjd_option<'de, D>(deserializer: D) -> Result<Option<f64>, D::Error>
where
    D: Deserializer<'de>,
{
    let mjd = <Option<f64> as Deserialize>::deserialize(deserializer)?;
    match mjd {
        Some(mjd) => Ok(Some(mjd + 2400000.5)),
        None => Ok(None),
    }
}

#[derive(thiserror::Error, Debug)]
pub enum SchemaRegistryError {
    #[error("error from avro")]
    Avro(#[from] apache_avro::Error),
    #[error("error from reqwest")]
    Reqwest(#[from] reqwest::Error),
    #[error("error from std::io")]
    Io(#[from] std::io::Error),
    #[error("invalid version")]
    InvalidVersion,
    #[error("invalid subject")]
    InvalidSubject,
    #[error("could not find expected content in response")]
    InvalidResponse,
    #[error("could not find avro magic bytes")]
    MagicBytesError,
    #[error("malformed avro header")]
    MalformedHeader,
    #[error("invalid utf-8 string")]
    Utf8(#[from] std::str::Utf8Error),
    #[error("incorrect number of records in the avro file")]
    InvalidRecordCount(usize),
    #[error("integer overflow")]
    IntegerOverflow,
    #[error("failed to fetch schema from github")]
    GithubFetchFailed,
    #[error("failed to resolve schema references")]
    SchemaResolutionFailed,
}

#[derive(thiserror::Error, Debug)]
pub enum AlertError {
    #[error("error from avro")]
    Avro(#[from] apache_avro::Error),
    #[error("value access error from bson")]
    BsonValueAccess(#[from] mongodb::bson::document::ValueAccessError),
    #[error("error from mongodb")]
    Mongodb(#[from] mongodb::error::Error),
    #[error("schema registry error")]
    SchemaRegistryError(#[from] SchemaRegistryError),
    #[error("error from xmatch")]
    Xmatch(#[from] XmatchError),
    #[error("alert aux already exists")]
    AlertAuxExists,
    #[error("missing object_id")]
    MissingObjectId,
    #[error("ambiguous object_id")]
    AmbiguousObjectId(i64, i64),
    #[error("missing cutout")]
    MissingCutout,
    #[error("missing psf flux")]
    MissingFluxPSF,
    #[error("missing psf flux error")]
    MissingFluxPSFError,
    #[error("non-finite psf flux")]
    NonFiniteFluxPSF,
    #[error("missing ap flux")]
    MissingFluxAperture,
    #[error("missing ap flux error")]
    MissingFluxApertureError,
    #[error("missing mag zero point")]
    MissingMagZPSci,
    #[error("could not find avro magic bytes")]
    MagicBytesError,
    #[error("missing alert aux")]
    AlertAuxNotFound,
    #[error("unexpected fid value")]
    UnknownFid(i32),
    #[error("dark frame carries no band")]
    DarkFrame,
    #[error("missing diffmaglim value")]
    MissingDiffmaglim,
    #[error("invalid diffmaglim value: {0}")]
    InvalidDiffmaglim(f32),
    #[error("cutout storage error")]
    CutoutStorageError(#[from] CutoutStorageError),
    #[error("cutout error")]
    CutoutError(#[from] CutoutError),
    #[error("invalid timeseries input: {0}")]
    InvalidTimeseriesInput(String),
    #[error("failed to run fallback aux update (no match with existing aux for {0})")]
    AlertAuxFallbackUpdateFailed(String),
    #[error("concurrent aux update detected for {0}")]
    ConcurrentAuxUpdate(String),
    #[error("failed to decode/repair avro packet: {0}")]
    DecodeError(String),
}

#[derive(Debug, PartialEq)]
pub enum ProcessAlertStatus {
    Added(i64),
    Exists(i64),
}

#[derive(Clone, Debug)]
pub struct SchemaRegistry {
    survey: Survey,
    client: reqwest::Client,
    cache: HashMap<String, Schema>,
    url: String,
    github_fallback_url: Option<String>,
}

impl SchemaRegistry {
    #[instrument]
    pub fn new(survey: Survey, url: &str, github_fallback_url: Option<String>) -> Self {
        let client = reqwest::Client::new();
        let cache = HashMap::new();
        SchemaRegistry {
            survey,
            client,
            cache,
            url: url.to_string(),
            github_fallback_url,
        }
    }

    #[instrument(skip(self), err)]
    async fn get_subjects(&self) -> Result<Vec<String>, SchemaRegistryError> {
        let response = self
            .client
            .get(&format!("{}/subjects", &self.url))
            .send()
            .await
            .inspect_err(as_error!("GET request failed for subjects"))?;

        let response = response
            .json::<Vec<String>>()
            .await
            .inspect_err(as_error!("failed to get subjects as JSON"))?;

        Ok(response)
    }

    #[instrument(skip(self), err)]
    async fn get_versions(&self, subject: &str) -> Result<Vec<u32>, SchemaRegistryError> {
        // first we check if the subject exists
        let subjects = self
            .get_subjects()
            .await
            .inspect_err(as_error!("failed to get subjects"))?;
        if !subjects.contains(&subject.to_string()) {
            return Err(SchemaRegistryError::InvalidSubject);
        }

        let response = self
            .client
            .get(&format!("{}/subjects/{}/versions", &self.url, subject))
            .send()
            .await
            .inspect_err(as_error!("GET request failed for versions"))?;

        let response = response
            .json::<Vec<u32>>()
            .await
            .inspect_err(as_error!("failed to get versions as JSON"))?;

        Ok(response)
    }

    async fn _get_schema_by_id(
        &self,
        subject: &str,
        version: u32,
    ) -> Result<Schema, SchemaRegistryError> {
        let versions = self
            .get_versions(subject)
            .await
            .inspect_err(as_error!("failed to get versions"))?;
        if !versions.contains(&version) {
            return Err(SchemaRegistryError::InvalidVersion);
        }

        let response = self
            .client
            .get(&format!(
                "{}/subjects/{}/versions/{}",
                &self.url, subject, version
            ))
            .send()
            .await
            .inspect_err(as_error!("GET request failed for version"))?;

        let response = response
            .json::<serde_json::Value>()
            .await
            .inspect_err(as_error!("failed to get version as JSON"))?;

        let schema_str = response["schema"]
            .as_str()
            .ok_or(SchemaRegistryError::InvalidResponse)?;

        let schema =
            Schema::parse_str(schema_str).inspect_err(as_error!("failed to parse schema"))?;
        Ok(schema)
    }

    /// Attempts to get a schema first from the schema registry, and falls back to GitHub if that fails.
    ///
    /// This is useful when a schema registry is temporarily unavailable. The fallback fetches
    /// schemas from the provided GitHub URL (e.g.
    /// https://github.com/lsst/alert_packet/tree/main/python/lsst/alert/packet/schema/{major}/{minor})
    /// where major and minor are derived from the version number.
    async fn _get_schema_by_id_with_fallback(
        &self,
        subject: &str,
        version: u32,
    ) -> Result<Schema, SchemaRegistryError> {
        // Try to get schema from registry first
        match self._get_schema_by_id(subject, version).await {
            Ok(schema) => Ok(schema),
            Err(registry_error) => {
                if self.github_fallback_url.is_none() {
                    return Err(registry_error);
                }
                warn!(
                    "Schema registry lookup failed for subject {} version {}, attempting GitHub fallback: {:?}",
                    subject,
                    version,
                    registry_error
                );
                self.get_github_schema(version / 100, version % 100)
                    .await
                    .map_err(|github_error| {
                        error!(
                            ?registry_error,
                            ?github_error,
                            "Both schema registry and GitHub fallback failed"
                        );
                        SchemaRegistryError::GithubFetchFailed
                    })
            }
        }
    }

    /// Fetches the alert packet schema from GitHub and resolves all nested schema references.
    #[instrument(skip(self), err)]
    async fn get_github_schema(
        &self,
        major: u32,
        minor: u32,
    ) -> Result<Schema, SchemaRegistryError> {
        // Build the RAW URL for the GitHub repository
        let github_fallback_url = match &self.github_fallback_url {
            Some(url) => format!("{}/{}/{}", url, major, minor),
            None => {
                return Err(SchemaRegistryError::GithubFetchFailed);
            }
        };
        let raw_url_base = if github_fallback_url.contains("raw.githubusercontent.com") {
            // Already a raw GitHub URL; use as-is.
            github_fallback_url
        } else if github_fallback_url.contains("github.com") {
            // Convert a standard GitHub URL (e.g., with /tree/) to its raw equivalent.
            github_fallback_url
                .replace("github.com", "raw.githubusercontent.com")
                .replace("/tree/", "/")
        } else {
            // Unknown pattern; return an error.
            error!(
                "GitHub fallback URL does not appear to be a valid GitHub URL: {}",
                github_fallback_url
            );
            return Err(SchemaRegistryError::GithubFetchFailed);
        };

        // Fetch the main alert schema file
        let schema_url = format!(
            "{}/{}.v{}_{}.alert.avsc",
            raw_url_base,
            self.survey.to_string().to_lowercase(),
            major,
            minor
        );
        let response = self
            .client
            .get(&schema_url)
            .send()
            .await
            .inspect_err(as_error!("failed to fetch alert schema from github"))?;
        if !response.status().is_success() {
            error!(
                "Failed to fetch schema from GitHub URL: {}. HTTP status: {}",
                schema_url,
                response.status()
            );
            return Err(SchemaRegistryError::GithubFetchFailed);
        }
        let schema_str = response
            .text()
            .await
            .inspect_err(as_error!("failed to get schema text from github response"))?;

        // Parse the schema to find all referenced schemas
        let mut schema_files = HashSet::new();
        let schema_lines: Vec<&str> = schema_str.lines().collect();
        for line in schema_lines {
            if let Some(start_idx) = line.find(
                format!(
                    "{}.v{}_{}.",
                    self.survey.to_string().to_lowercase(),
                    major,
                    minor
                )
                .as_str(),
            ) {
                let end_idx = line[start_idx..]
                    .find('"')
                    .map(|idx| start_idx + idx)
                    .unwrap_or(line.len());
                let schema_ref = &line[start_idx..end_idx];
                let file_name = format!("{}.avsc", schema_ref);
                schema_files.insert(file_name);
            }
        }

        // Fetch all referenced schemas concurrently
        let fetch_futures: Vec<_> = schema_files
            .iter()
            .map(|file_name| {
                let url = format!("{}/{}", raw_url_base, file_name);
                let client = self.client.clone();
                let url_for_logging = url.clone();
                async move { (url_for_logging, client.get(&url).send().await) }
            })
            .collect();

        let fetch_results = join_all(fetch_futures).await;
        let mut schema_strs = vec![];

        for (file_url, response_result) in fetch_results {
            let response = response_result
                .inspect_err(as_error!("failed to fetch schema file from github"))?;
            if !response.status().is_success() {
                error!(
                    "Failed to fetch schema file from GitHub URL: {}. HTTP status: {}",
                    file_url,
                    response.status()
                );
                return Err(SchemaRegistryError::GithubFetchFailed);
            }

            let schema_str = response
                .text()
                .await
                .inspect_err(as_error!("failed to get schema text from github response"))?;
            schema_strs.push(schema_str);
        }

        // Finally, resolve all references to get the full - independent - canonical schema
        let (schema, schemas) = apache_avro::schema::Schema::parse_str_with_list(
            &schema_str,
            schema_strs.iter().map(|s| s.as_str()),
        )?;
        let canonical_schema_str = schema.independent_canonical_form(&schemas)?;
        let schema = Schema::parse_str(&canonical_schema_str).inspect_err(as_error!(
            "failed to parse resolved alert schema from github"
        ))?;
        Ok(schema)
    }

    #[instrument(skip(self), err)]
    pub async fn get_schema(
        &mut self,
        subject: &str,
        version: u32,
    ) -> Result<&Schema, SchemaRegistryError> {
        let key = format!("{}:{}", subject, version);
        if !self.cache.contains_key(&key) {
            let schema = self
                ._get_schema_by_id_with_fallback(subject, version)
                .await?;
            self.cache.insert(key.clone(), schema);
        }
        Ok(self.cache.get(&key).unwrap())
    }

    #[instrument(skip_all, err)]
    pub async fn alert_from_avro_bytes<T: for<'a> Deserialize<'a>>(
        &mut self,
        avro_bytes: &[u8],
    ) -> Result<T, AlertError> {
        let magic = avro_bytes[0];
        if magic != SCHEMA_REGISTRY_MAGIC_BYTE {
            Err(AlertError::MagicBytesError)?;
        }
        let schema_id =
            u32::from_be_bytes([avro_bytes[1], avro_bytes[2], avro_bytes[3], avro_bytes[4]]);
        let schema = self.get_schema("alert-packet", schema_id).await?;
        let mut slice = &avro_bytes[5..];
        let value = from_avro_datum(&schema, &mut slice, None)?;

        let alert: T = from_value::<T>(&value)?;

        Ok(alert)
    }
}

pub fn inline_named_types(root: &str, named: &[&str]) -> String {
    let mut pending: HashMap<String, serde_json::Value> = named
        .iter()
        .map(|json| {
            let value: serde_json::Value =
                serde_json::from_str(json).expect("a bundled schema must be JSON");
            let fullname = format!(
                "{}.{}",
                value["namespace"].as_str().unwrap_or_default(),
                value["name"].as_str().unwrap_or_default()
            );
            (fullname, value)
        })
        .collect();
    let mut root: serde_json::Value =
        serde_json::from_str(root).expect("a bundled schema must be JSON");
    inline_into(&mut root, &mut pending);
    root.to_string()
}

fn inline_into(value: &mut serde_json::Value, pending: &mut HashMap<String, serde_json::Value>) {
    match value {
        serde_json::Value::String(name) => {
            if let Some(mut definition) = pending.remove(name.as_str()) {
                inline_into(&mut definition, pending);
                *value = definition;
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                inline_into(item, pending);
            }
        }
        serde_json::Value::Object(map) => {
            for key in ["type", "items", "values", "fields"] {
                if let Some(child) = map.get_mut(key) {
                    inline_into(child, pending);
                }
            }
        }
        _ => {}
    }
}

#[derive(Default)]
pub struct SchemaCache {
    cached_schema: Option<Schema>,
    cached_schema_json: Option<String>,
}

impl SchemaCache {
    #[instrument(skip_all, err)]
    pub fn alert_from_avro_bytes<T: for<'a> Deserialize<'a>>(
        &mut self,
        avro_bytes: &[u8],
    ) -> Result<T, AlertError> {
        let value = self.value_from_avro_bytes(avro_bytes)?;
        let alert: T = from_value::<T>(&value).inspect_err(as_error!())?;
        Ok(alert)
    }

    #[instrument(skip_all, err)]
    pub fn value_from_avro_bytes(&mut self, avro_bytes: &[u8]) -> Result<Value, AlertError> {
        // the header ends with the size of the data block, a variable-length integer whose
        // width depends on the size of the alert, so the start index cannot be cached
        let (schema_json, start_idx) =
            get_schema_and_startidx(avro_bytes).inspect_err(as_error!())?;

        // parsing the schema is what costs, so it is only rebuilt when the schema changes
        if self.cached_schema_json.as_deref() != Some(schema_json) {
            self.cached_schema = Some(Schema::parse_str(schema_json).inspect_err(as_error!())?);
            self.cached_schema_json = Some(schema_json.to_string());
        }
        let schema = self.cached_schema.as_ref().unwrap();

        let value = from_avro_datum(schema, &mut &avro_bytes[start_idx..], None)
            .inspect_err(as_error!())?;

        Ok(value)
    }
}

/// Convert a Julian Date (JD) to a normalized u64 bit representation for consistent hashing and deduplication.
/// This function normalizes -0.0 to 0.0 and all NaN values to a single representation
/// to ensure that equivalent time values hash to the same value.
fn to_bits_normalized(jd: f64) -> u64 {
    let mut bits = jd.to_bits();
    // Normalize -0.0 and NaN to ensure consistent hashing and deduplication
    if jd == 0.0 {
        bits = 0.0f64.to_bits(); // Normalize -0.0 to 0.0
    } else if jd.is_nan() {
        bits = f64::NAN.to_bits(); // Normalize all NaNs to a single representation
    }
    bits
}

pub const XMATCH_SURVEYS: [Survey; 7] = [
    Survey::Ztf,
    Survey::Lsst,
    Survey::Decam,
    Survey::Winter,
    Survey::Askap,
    Survey::Roman,
    Survey::Jwst,
];

pub const MAX_SURVEY_MATCHES: usize = 10;

/// Matching radius in radians, from the separations measured between each pair of surveys.
pub fn xmatch_radius(survey: &Survey, other: &Survey) -> f64 {
    let scale = |s: &Survey| -> f64 {
        match s {
            Survey::Askap => 3.0,
            Survey::Decam | Survey::Winter => 2.0,
            _ => 1.0,
        }
    };
    (scale(survey).max(scale(other)) / 3600.0).to_radians()
}

pub fn mean_position(positions: impl IntoIterator<Item = (f64, f64)>) -> Option<(f64, f64)> {
    let (mut x, mut y, mut z) = (0.0_f64, 0.0_f64, 0.0_f64);
    for (ra, dec) in positions {
        let (ra, dec) = (ra.to_radians(), dec.to_radians());
        x += dec.cos() * ra.cos();
        y += dec.cos() * ra.sin();
        z += dec.sin();
    }
    let norm = (x * x + y * y + z * z).sqrt();
    (norm > 0.0).then(|| {
        (
            y.atan2(x).to_degrees().rem_euclid(360.0),
            (z / norm).asin().to_degrees(),
        )
    })
}

fn xmatch_dec_range(survey: &Survey) -> (f64, f64) {
    match survey {
        Survey::Ztf => ztf::ZTF_DEC_RANGE,
        Survey::Lsst => lsst::LSST_DEC_RANGE,
        Survey::Decam => decam::DECAM_DEC_RANGE,
        Survey::Winter => winter::WINTER_DEC_RANGE,
        Survey::Askap => askap::ASKAP_DEC_RANGE,
        Survey::Roman => roman::ROMAN_DEC_RANGE,
        _ => (-90.0, 90.0),
    }
}

fn within_filter(ra: f64, dec: f64, target: &Survey, radius_rad: f64) -> Option<Document> {
    let (min_dec, max_dec) = xmatch_dec_range(target);
    (dec >= min_dec && dec <= max_dec).then(|| {
        doc! {
            "coordinates.radec_geojson": {
                "$nearSphere": [ra - 180.0, dec],
                "$maxDistance": radius_rad,
            },
        }
    })
}

pub async fn survey_ids_within(
    survey: &Survey,
    ra: f64,
    dec: f64,
    target: &Survey,
    collection: &Collection<Document>,
) -> Result<Vec<String>, mongodb::error::Error> {
    let Some(filter) = within_filter(ra, dec, target, xmatch_radius(survey, target)) else {
        return Ok(Vec::new());
    };
    let docs: Vec<Document> = collection
        .find(filter)
        .projection(doc! { "_id": 1 })
        .limit(MAX_SURVEY_MATCHES as i64)
        .await?
        .try_collect()
        .await?;
    Ok(docs
        .iter()
        .filter_map(|d| d.get_str("_id").ok().map(String::from))
        .collect())
}

async fn objects_within(
    ra: f64,
    dec: f64,
    target: &Survey,
    radius_rad: f64,
    collection: &Collection<Document>,
) -> Vec<Document> {
    let Some(filter) = within_filter(ra, dec, target, radius_rad) else {
        return Vec::new();
    };
    let cursor = collection
        .find(filter)
        .projection(doc! { "aliases": 1 })
        .limit(MAX_SURVEY_MATCHES as i64)
        .await;
    let found: Result<Vec<Document>, _> = match cursor {
        Ok(cursor) => cursor.try_collect().await,
        Err(e) => Err(e),
    };
    match found {
        Ok(docs) => docs,
        Err(e) => {
            error!("Error cross-matching with {}: {}", collection.name(), e);
            Vec::new()
        }
    }
}

fn add_aliases(ids: &mut Vec<String>, aliases: &Document, survey: &Survey) {
    let Ok(known) = aliases.get_array(survey.as_str()) else {
        return;
    };
    for id in known.iter().filter_map(Bson::as_str) {
        if !ids.iter().any(|i| i == id) {
            ids.push(id.to_string());
        }
    }
}

fn stored_aliases(key: &str) -> Bson {
    Bson::Document(doc! { "$ifNull": [format!("$aliases.{}", key), []] })
}

fn aliases_union(first: &Bson, then: &Bson) -> Document {
    doc! { "$slice": [{ "$concatArrays": [first, { "$filter": {
        "input": then,
        "cond": { "$not": [{ "$in": ["$$this", first] }] },
    } }] }, MAX_SURVEY_MATCHES as i64] }
}

fn merge_with_stored_aliases(merged: Document, otherwise: Document) -> Document {
    doc! { "$cond": [
        { "$eq": [{ "$type": "$aliases" }, "object"] },
        { "$mergeObjects": ["$aliases", merged] },
        otherwise,
    ] }
}

fn aliases_over_stored(aliases: &Document) -> Document {
    let mut merged = Document::new();
    let mut literal = Document::new();
    for (key, ids) in aliases {
        let ids = Bson::Document(doc! { "$literal": ids });
        merged.insert(key, aliases_union(&ids, &stored_aliases(key)));
        literal.insert(key, ids);
    }
    merge_with_stored_aliases(merged, literal)
}

/// Nearest first, then objects linked through them, then previously known aliases. None in the
/// survey itself.
#[instrument(skip_all, fields(survey = %survey))]
pub async fn find_survey_matches<const N: usize>(
    survey: &Survey,
    ra: f64,
    dec: f64,
    known: Option<&Bson>,
    targets: [(Survey, &Collection<Document>); N],
) -> [Vec<String>; N] {
    let found = join_all(targets.iter().map(|(target, collection)| async move {
        if target == survey {
            return Vec::new();
        }
        objects_within(ra, dec, target, xmatch_radius(survey, target), collection).await
    }))
    .await;
    let mut matches = [const { Vec::new() }; N];
    for (ids, docs) in matches.iter_mut().zip(&found) {
        ids.extend(
            docs.iter()
                .filter_map(|d| d.get_str("_id").ok().map(String::from)),
        );
    }
    let linked = found
        .iter()
        .flatten()
        .filter_map(|d| d.get_document("aliases").ok());
    let known = match known {
        Some(Bson::Document(known)) => Some(known),
        _ => None,
    };
    for aliases in linked.chain(known) {
        for (ids, (target, _)) in matches.iter_mut().zip(&targets) {
            if target != survey {
                add_aliases(ids, aliases, target);
            }
        }
    }
    for ids in matches.iter_mut() {
        ids.truncate(MAX_SURVEY_MATCHES);
    }
    matches
}

pub async fn nearest_match(
    ra: f64,
    dec: f64,
    dec_range: (f64, f64),
    radius_rad: f64,
    collection: &Collection<Document>,
) -> Result<Vec<String>, AlertError> {
    if !(dec >= dec_range.0 && dec <= dec_range.1) {
        return Ok(vec![]);
    }
    let result = collection
        .find_one(doc! {
            "coordinates.radec_geojson": {
                "$nearSphere": [ra - 180.0, dec],
                "$maxDistance": radius_rad,
            },
        })
        .projection(doc! {
            "_id": 1
        })
        .await;
    match result {
        Ok(Some(doc)) => Ok(vec![doc.get_str("_id")?.to_string()]),
        Ok(None) => Ok(vec![]),
        Err(e) => {
            error!("Error cross-matching with {}: {}", collection.name(), e);
            Ok(vec![])
        }
    }
}

pub trait TimeSeries {
    /// Return the time value of this TimeSeries point as a Julian Date (JD).
    fn time(&self) -> f64;

    /// Validate that a TimeSeries slice is strictly monotonically increasing by time, and contains
    /// only finite time values.
    /// Returns an error if the timeseries is invalid, with a message that includes the provided series
    /// name for easier debugging.
    fn validate_monotonic_increasing(
        timeseries: &[Self],
        series_name: &str,
    ) -> Result<(), AlertError>
    where
        Self: Sized,
    {
        let mut iter = timeseries.iter();
        let Some(first) = iter.next() else {
            return Ok(());
        };

        let mut prev_time = first.time();
        if !prev_time.is_finite() {
            return Err(AlertError::InvalidTimeseriesInput(format!(
                "{} contains non-finite jd value {}",
                series_name, prev_time
            )));
        }

        for point in iter {
            let time = point.time();
            if !time.is_finite() {
                return Err(AlertError::InvalidTimeseriesInput(format!(
                    "{} contains non-finite jd value {}",
                    series_name, time
                )));
            }
            if time <= prev_time {
                return Err(AlertError::InvalidTimeseriesInput(format!(
                    "{} is not strictly increasing ({} <= {})",
                    series_name, time, prev_time
                )));
            }
            prev_time = time;
        }

        Ok(())
    }

    /// Sanitize a TimeSeries vector by sorting it by time, deduplicating any points with the same
    /// time (keeping the first occurrence),and removing any points with non-finite time values.
    fn sanitize_timeseries(timeseries: &mut Vec<Self>)
    where
        Self: Sized,
    {
        timeseries.sort_by(|a, b| a.time().total_cmp(&b.time()));
        timeseries.dedup_by(|a, b| a.time() == b.time());
        timeseries.retain(|point| point.time().is_finite());
    }

    /// Prepare a timeseries update by merging new data with existing data, ensuring the
    /// result is strictly increasing by time and contains no duplicate time values.
    /// Returns a tuple of (prepared_data, needs_sorting) where prepared_data is the merged
    /// and deduplicated data ready for insertion, and needs_sorting indicates whether the
    /// prepared data needs to be sorted before insertion (it can be safely appended if false).
    fn prepare_timeseries_update(
        new_data: &[Self],
        existing_data: &[LightcurveJdOnly],
        series_name: &str,
    ) -> Result<(Vec<mongodb::bson::Document>, bool), AlertError>
    where
        Self: Sized + serde::Serialize,
    {
        // Validate existing data is also strictly increasing, to ensure the correctness of the merge logic below.
        LightcurveJdOnly::validate_monotonic_increasing(existing_data, series_name).inspect_err(
            |error| {
                warn!(
                    ?error,
                    "prepare_timeseries_update rejected existing {} input", series_name
                );
            },
        )?;

        // Validate new data is strictly increasing, which allows for optimizations in the merge logic below.
        Self::validate_monotonic_increasing(new_data, series_name).inspect_err(|error| {
            warn!(
                ?error,
                "prepare_timeseries_update rejected new {} input", series_name
            );
        })?;

        if new_data.is_empty() {
            // No new data, so no update needed. Unless existing data can't be validated
            return Ok((vec![], false));
        }

        // if there is no existing data, we can just append without sorting
        if existing_data.is_empty() {
            let docs = new_data.iter().map(|item| mongify(item)).collect();
            return Ok((docs, false));
        }

        // After strict validation above, new_data is non-empty and strictly increasing.
        let min_new_jd = new_data[0].time();

        // Existing series is validated (upstream) as strictly increasing by callers,
        // so the last element is the maximum jd.
        let max_existing_jd = existing_data[existing_data.len() - 1].jd;

        // if all new data is newer than existing data, we can just append without sorting
        if min_new_jd > max_existing_jd {
            let docs = new_data.iter().map(|item| mongify(item)).collect();
            return Ok((docs, false));
        }

        // Existing data is strictly increasing, so only jds >= min_new_jd can collide
        // with any new point. Skip older points to reduce hash-set size and work.
        let overlap_start = existing_data.partition_point(|item| item.jd < min_new_jd);
        let relevant_existing = &existing_data[overlap_start..];
        let mut existing_jds = HashSet::with_capacity(relevant_existing.len());
        for item in relevant_existing {
            existing_jds.insert(to_bits_normalized(item.jd));
        }

        // filter out points already present in existing data (deduplication)
        // and track the minimum jd of the post-deduplication data to check if sorting can be skipped
        let mut docs = Vec::with_capacity(new_data.len());
        let mut min_new_jd_deduped = f64::INFINITY;
        for item in new_data {
            let jd = item.time();
            if !existing_jds.contains(&to_bits_normalized(jd)) {
                docs.push(mongify(item));
                if jd < min_new_jd_deduped {
                    min_new_jd_deduped = jd;
                }
            }
        }

        // if all the deduplicated new data is newer than existing data, we can just append without sorting
        if min_new_jd_deduped > max_existing_jd {
            return Ok((docs, false));
        }

        // else, we need the full update with sorting
        Ok((docs, true))
    }
}

impl TimeSeries for LightcurveJdOnly {
    fn time(&self) -> f64 {
        self.jd
    }
}

#[cfg(test)]
mod timeseries_tests {
    use super::{AlertError, LightcurveJdOnly, TimeSeries};
    use mongodb::bson::Document;
    use serde::Serialize;

    #[derive(Clone, Debug, Serialize)]
    struct TestPoint {
        jd: f64,
        id: i32,
    }

    impl TimeSeries for TestPoint {
        fn time(&self) -> f64 {
            self.jd
        }
    }

    fn point(jd: f64, id: i32) -> TestPoint {
        TestPoint { jd, id }
    }

    fn existing(jds: &[f64]) -> Vec<LightcurveJdOnly> {
        jds.iter().map(|jd| LightcurveJdOnly { jd: *jd }).collect()
    }

    fn jd_values(docs: &[Document]) -> Vec<f64> {
        docs.iter()
            .map(|doc| {
                doc.get_f64("jd")
                    .expect("prepared docs should contain a numeric jd")
            })
            .collect()
    }

    #[test]
    fn sanitize_timeseries_sorts_and_deduplicates() {
        let mut data = vec![
            point(3.0, 1),
            point(f64::NAN, 2),
            point(1.0, 2),
            point(2.0, 3),
            point(2.0, 4),
        ];

        TestPoint::sanitize_timeseries(&mut data);

        let jds = data.iter().map(|p| p.jd).collect::<Vec<_>>();
        assert_eq!(jds, vec![1.0, 2.0, 3.0]);
    }

    #[test]
    fn validate_monotonic_increasing_accepts_strictly_increasing_input() {
        let data = vec![point(1.0, 1), point(2.0, 2), point(3.0, 3)];
        let result = TestPoint::validate_monotonic_increasing(&data, "test_series");
        assert!(result.is_ok());
    }

    #[test]
    fn validate_monotonic_increasing_rejects_equal_or_decreasing_values() {
        let dup = vec![point(1.0, 1), point(1.0, 2)];
        let dec = vec![point(2.0, 1), point(1.0, 2)];

        let dup_err = TestPoint::validate_monotonic_increasing(&dup, "test_series");
        let dec_err = TestPoint::validate_monotonic_increasing(&dec, "test_series");

        assert!(matches!(
            dup_err,
            Err(AlertError::InvalidTimeseriesInput(_))
        ));
        assert!(matches!(
            dec_err,
            Err(AlertError::InvalidTimeseriesInput(_))
        ));
    }

    #[test]
    fn validate_monotonic_increasing_rejects_non_finite_values() {
        let first_nan = vec![point(f64::NAN, 1), point(2.0, 2)];
        let inner_inf = vec![point(1.0, 1), point(f64::INFINITY, 2)];

        let first_err = TestPoint::validate_monotonic_increasing(&first_nan, "test_series");
        let inner_err = TestPoint::validate_monotonic_increasing(&inner_inf, "test_series");

        assert!(matches!(
            first_err,
            Err(AlertError::InvalidTimeseriesInput(_))
        ));
        assert!(matches!(
            inner_err,
            Err(AlertError::InvalidTimeseriesInput(_))
        ));
    }

    #[test]
    fn prepare_timeseries_update_empty_new_data_returns_no_update() {
        let (docs, need_sort) =
            TestPoint::prepare_timeseries_update(&[], &existing(&[1.0, 2.0]), "test_series")
                .expect("prepare should succeed");

        assert!(docs.is_empty());
        assert!(!need_sort);
    }

    #[test]
    fn prepare_timeseries_update_existing_empty_appends_without_sort() {
        let new_data = vec![point(10.0, 1), point(11.0, 2)];

        let (docs, need_sort) = TestPoint::prepare_timeseries_update(&new_data, &[], "test_series")
            .expect("prepare should succeed");

        assert_eq!(jd_values(&docs), vec![10.0, 11.0]);
        assert!(!need_sort);
    }

    #[test]
    fn prepare_timeseries_update_all_newer_than_existing_appends_without_sort() {
        let new_data = vec![point(6.0, 1), point(7.0, 2)];

        let (docs, need_sort) = TestPoint::prepare_timeseries_update(
            &new_data,
            &existing(&[1.0, 2.0, 5.0]),
            "test_series",
        )
        .expect("prepare should succeed");

        assert_eq!(jd_values(&docs), vec![6.0, 7.0]);
        assert!(!need_sort);
    }

    #[test]
    fn prepare_timeseries_update_overlap_deduped_all_newer_still_skips_sort() {
        let new_data = vec![point(2.0, 1), point(6.0, 2)];

        let (docs, need_sort) = TestPoint::prepare_timeseries_update(
            &new_data,
            &existing(&[1.0, 2.0, 5.0]),
            "test_series",
        )
        .expect("prepare should succeed");

        assert_eq!(jd_values(&docs), vec![6.0]);
        assert!(!need_sort);
    }

    #[test]
    fn prepare_timeseries_update_overlap_requires_full_update_with_sort() {
        let new_data = vec![point(4.0, 1), point(6.0, 2)];

        let (docs, need_sort) = TestPoint::prepare_timeseries_update(
            &new_data,
            &existing(&[1.0, 2.0, 5.0]),
            "test_series",
        )
        .expect("prepare should succeed");

        assert_eq!(jd_values(&docs), vec![4.0, 6.0]);
        assert!(need_sort);
    }

    #[test]
    fn prepare_timeseries_update_overlap_with_only_duplicates_returns_empty_without_sort() {
        let new_data = vec![point(2.0, 1), point(5.0, 2)];

        let (docs, need_sort) = TestPoint::prepare_timeseries_update(
            &new_data,
            &existing(&[1.0, 2.0, 5.0]),
            "test_series",
        )
        .expect("prepare should succeed");

        assert!(docs.is_empty());
        assert!(!need_sort);
    }

    #[test]
    fn prepare_timeseries_update_rejects_unsorted_or_duplicate_input() {
        let unsorted = vec![point(2.0, 1), point(1.0, 2)];
        let duplicate = vec![point(1.0, 1), point(1.0, 2)];

        let unsorted_result =
            TestPoint::prepare_timeseries_update(&unsorted, &existing(&[0.0]), "test_series");
        let duplicate_result =
            TestPoint::prepare_timeseries_update(&duplicate, &existing(&[0.0]), "test_series");

        assert!(matches!(
            unsorted_result,
            Err(AlertError::InvalidTimeseriesInput(_))
        ));
        assert!(matches!(
            duplicate_result,
            Err(AlertError::InvalidTimeseriesInput(_))
        ));
    }

    #[test]
    fn validate_lightcurve_jd_only_accepts_strictly_increasing_input() {
        let data = existing(&[1.0, 2.0, 3.0]);
        assert!(LightcurveJdOnly::validate_monotonic_increasing(&data, "existing_series").is_ok());
    }

    #[test]
    fn validate_lightcurve_jd_only_rejects_duplicates_and_unsorted_values() {
        let dup = existing(&[1.0, 1.0]);
        let unsorted = existing(&[2.0, 1.0]);

        assert!(matches!(
            LightcurveJdOnly::validate_monotonic_increasing(&dup, "existing_series"),
            Err(AlertError::InvalidTimeseriesInput(_))
        ));
        assert!(matches!(
            LightcurveJdOnly::validate_monotonic_increasing(&unsorted, "existing_series"),
            Err(AlertError::InvalidTimeseriesInput(_))
        ));
    }
}

#[derive(thiserror::Error, Debug)]
pub enum AlertWorkerError {
    #[error("failed to load config")]
    LoadConfigError(#[from] conf::BoomConfigError),
    #[error("error from redis")]
    Redis(#[from] redis::RedisError),
    #[error("failed to get avro bytes from the alert queue")]
    GetAvroBytesError,
    #[error("worker config missing for survey: {0}")]
    WorkerConfigMissing(Survey),
}

#[async_trait::async_trait]
pub trait AlertWorker {
    async fn new(config_path: &str) -> Result<Self, AlertWorkerError>
    where
        Self: Sized;
    fn survey() -> Survey;
    fn input_queue_name(&self) -> String {
        Self::survey().alert_input_queue()
    }
    fn output_queue_name(&self) -> String;
    #[instrument(skip(self, alert, collection), err)]
    async fn format_and_insert_alert<T: Serialize + Send + Sync>(
        &self,
        candid: i64,
        alert: &T,
        collection: &mongodb::Collection<T>,
    ) -> Result<ProcessAlertStatus, AlertError> {
        let status = collection
            .insert_one(alert)
            .await
            .map(|_| ProcessAlertStatus::Added(candid))
            .or_else(|error| match *error.kind {
                mongodb::error::ErrorKind::Write(mongodb::error::WriteFailure::WriteError(
                    write_error,
                )) if write_error.code == 11000 => Ok(ProcessAlertStatus::Exists(candid)),
                _ => Err(error),
            })?;
        Ok(status)
    }
    #[instrument(skip(self, obj, alert_aux_collection), err(level = "debug"))]
    async fn insert_aux<T>(
        &self,
        obj: &T,
        alert_aux_collection: &Collection<T>,
    ) -> Result<(), AlertError>
    where
        T: Send + Sync + Serialize,
    {
        alert_aux_collection
            .insert_one(obj)
            .await
            .map_err(|e| match *e.kind {
                mongodb::error::ErrorKind::Write(mongodb::error::WriteFailure::WriteError(
                    write_error,
                )) if write_error.code == 11000 => AlertError::AlertAuxExists,
                _ => e.into(),
            })?;
        Ok(())
    }
    #[instrument(skip(self, alert_collection), err)]
    async fn check_alert_exists<T>(
        &self,
        candid: i64,
        alert_collection: &Collection<T>,
    ) -> Result<bool, AlertError>
    where
        T: Send + Sync + Serialize,
    {
        let alert_exists = alert_collection
            .count_documents(doc! { "_id": candid })
            .await?
            > 0;
        Ok(alert_exists)
    }
    #[instrument(skip(self, alert_aux_collection), err)]
    async fn check_alert_aux_exists<T>(
        &self,
        object_id: &str,
        alert_aux_collection: &Collection<T>,
    ) -> Result<bool, AlertError>
    where
        T: Send + Sync + Serialize,
    {
        let alert_aux_exists = alert_aux_collection
            .count_documents(doc! { "_id": object_id })
            .await?
            > 0;
        Ok(alert_aux_exists)
    }
    #[instrument(
        skip(
            self,
            cutout_science,
            cutout_template,
            cutout_difference,
            cutout_storage
        ),
        err
    )]
    async fn format_and_insert_cutouts(
        &self,
        candid: i64,
        object_id: &str,
        cutout_science: Vec<u8>,
        cutout_template: Vec<u8>,
        cutout_difference: Vec<u8>,
        cutout_storage: &CutoutStorage,
    ) -> Result<(), AlertError> {
        let cutouts = AlertCutout {
            candid: candid,
            cutout_science,
            cutout_template,
            cutout_difference,
        };
        match cutout_storage.insert_cutouts(cutouts).await {
            Ok(_) | Err(CutoutStorageError::CutoutAlreadyExists(_)) => Ok(()),
            Err(e) => Err(AlertError::from(e)),
        }
    }
    #[instrument(skip(self, dec_range, radius_rad, collection), fields(xmatch_survey = collection.name()), err)]
    async fn get_matches(
        &self,
        ra: f64,
        dec: f64,
        dec_range: (f64, f64),
        radius_rad: f64,
        collection: &Collection<Document>,
    ) -> Result<Vec<String>, AlertError> {
        nearest_match(ra, dec, dec_range, radius_rad, collection).await
    }

    #[instrument(skip_all, err)]
    async fn link_counterparts<const N: usize>(
        &self,
        object_id: &str,
        survey: &Survey,
        counterparts: [(&[String], &Collection<Document>, Survey); N],
    ) -> Result<(), AlertError> {
        let own = [object_id.to_string()];
        let mut group: Vec<(&Survey, &[String])> = vec![(survey, &own[..])];
        group.extend(counterparts.iter().map(|(ids, _, target)| (target, *ids)));
        for (ids, collection, target) in &counterparts {
            if ids.is_empty() {
                continue;
            }
            let mut merged = Document::new();
            let mut new_aliases = Document::new();
            for other in XMATCH_SURVEYS.iter().filter(|s| *s != target) {
                let key = other.as_str();
                let members = group
                    .iter()
                    .find(|(s, _)| *s == other)
                    .map_or(&[][..], |(_, ids)| *ids);
                let added = Bson::Document(doc! { "$literal": members.to_vec() });
                merged.insert(key, aliases_union(&stored_aliases(key), &added));
                new_aliases.insert(key, added);
            }
            collection
                .update_many(
                    doc! { "_id": { "$in": ids.to_vec() } },
                    vec![doc! { "$set": {
                        "aliases": merge_with_stored_aliases(merged, new_aliases),
                        "version": { "$add": [{ "$ifNull": ["$version", 0] }, 1] },
                    } }],
                )
                .await?;
        }
        Ok(())
    }

    /// Update the alert auxiliary collection (object-level table) with new survey matches,
    /// and adding new lightcurve points to the existing ones, while ensuring that the lightcurves
    /// remains strictly increasing by time and contains no duplicate time values.
    async fn db_only_aux_update<T, K>(
        object_id: &str,
        mut lc_set_update: Document,
        survey_matches: T,
        now: f64,
        alert_aux_collection: &mongodb::Collection<K>,
    ) -> Result<(), AlertError>
    where
        T: Serialize + Send + Sync,
        K: Serialize + Unpin + Send + Sync,
    {
        lc_set_update.insert("aliases", aliases_over_stored(&mongify(&survey_matches)));
        lc_set_update.insert("updated_at", now);
        lc_set_update.insert(
            "version",
            doc! { "$add": [ { "$ifNull": [ "$version", 0 ] }, 1 ] },
        );

        let update_pipeline = vec![doc! { "$set": lc_set_update }];

        let update_result = alert_aux_collection
            .update_one(doc! { "_id": object_id }, update_pipeline)
            .await?;
        if update_result.matched_count == 0 {
            return Err(AlertError::AlertAuxFallbackUpdateFailed(
                object_id.to_string(),
            ));
        }
        Ok(())
    }

    /// Add a new prepared lightcurve update to the push_updates document for the auxiliary update.
    /// The prepared lightcurve update is a tuple of (new_docs, need_sort) where new_docs is the vector
    /// of new lightcurve points to add, and need_sort indicates whether the new_docs need to be sorted
    /// before insertion (it can be safely appended if false).
    fn add_to_push_aux_update(
        push_updates: &mut Document,
        field_name: &str,
        prepared_lc: (Vec<Document>, bool),
    ) {
        let (new_docs, need_sort) = prepared_lc;
        if !new_docs.is_empty() {
            if need_sort {
                push_updates.insert(field_name, doc! { "$each": new_docs, "$sort": { "jd": 1 } });
            } else {
                push_updates.insert(field_name, doc! { "$each": new_docs });
            }
        }
    }

    /// Make the filter document for the auxiliary update, which includes a version check to ensure that
    /// the update is only applied if the version in the database matches that retrieved when the document
    /// was fetched before preparing the update. This allows us to detect concurrent modifications to the
    /// same document and fallback to a DB-only update if needed.
    fn make_find_doc_aux_update(object_id: &str, current_version: Option<i32>) -> Document {
        match current_version {
            Some(version) => doc! { "_id": object_id, "version": version },
            None => doc! {
                "_id": object_id,
                "$or": [
                    doc! { "version": { "$exists": false } },
                    doc! { "version": mongodb::bson::Bson::Null },
                ]
            },
        }
    }

    /// Make the update document for the auxiliary update, which includes setting the new survey matches
    /// and updated_at time, incrementing the version, and pushing any new lightcurve points.
    /// The update document is structured to be used in an update_one operation with a filter
    /// that includes a version check for concurrency control.
    fn make_filter_doc_aux_update<T>(
        push_updates: Document,
        survey_matches: &Option<T>,
        current_version: Option<i32>,
        now: f64,
        extra_set: Document,
    ) -> Document
    where
        T: Serialize,
    {
        let mut set_doc = doc! {
            "aliases": mongify(survey_matches),
            "updated_at": now,
            "version": current_version.unwrap_or(0) + 1,
        };
        set_doc.extend(extra_set);

        let mut update_doc = doc! { "$set": set_doc };

        if !push_updates.is_empty() {
            update_doc.insert("$push", push_updates);
        };
        update_doc
    }

    /// Finalize the auxiliary update by performing an update_one with a filter that includes a
    /// version check for concurrency control. If the update fails due to a concurrent modification
    /// (matched_count == 0), an error is returned to trigger a fallback to a DB-only update.
    /// `extra_set` lets a survey-specific caller fold additional field updates into the same
    /// version-checked write instead of issuing a second, unguarded update_one.
    async fn finalize_aux_update<T, K>(
        object_id: &str,
        push_updates: Document,
        survey_matches: &Option<T>,
        current_version: Option<i32>,
        now: f64,
        alert_aux_collection: &mongodb::Collection<K>,
        extra_set: Document,
    ) -> Result<(), AlertError>
    where
        T: Serialize + Sync,
        K: Serialize + Unpin + Send + Sync,
    {
        let update_doc = Self::make_filter_doc_aux_update(
            push_updates,
            survey_matches,
            current_version,
            now,
            extra_set,
        );

        let find_doc = Self::make_find_doc_aux_update(object_id, current_version);

        let update_result = alert_aux_collection
            .update_one(find_doc, update_doc)
            .await?;
        if update_result.matched_count == 0 {
            return Err(AlertError::ConcurrentAuxUpdate(object_id.to_string()));
        }
        Ok(())
    }

    async fn process_alert(&mut self, avro_bytes: &[u8]) -> Result<ProcessAlertStatus, AlertError>;
}

const STATS_FLUSH_INTERVAL: std::time::Duration = std::time::Duration::from_secs(10);

pub fn alert_temp_queue_name(input_queue_name: &str) -> String {
    format!("{}_temp", input_queue_name)
}

/// Requeue alerts left in the temp queue by a dead worker. No worker must be running.
pub async fn recover_temp_queue(
    con: &mut redis::aio::MultiplexedConnection,
    input_queue_name: &str,
) -> Result<usize, AlertWorkerError> {
    let temp_queue_name = alert_temp_queue_name(input_queue_name);
    let temp_queue = temp_queue_name.as_str();
    let pending: usize = retry_transient(
        "valkey_llen",
        DEFAULT_MAX_RETRIES,
        DEFAULT_BASE_BACKOFF,
        is_transient_redis_error,
        || {},
        || {
            let mut con = con.clone();
            async move { con.llen(temp_queue).await }
        },
    )
    .await?;
    let mut recovered = 0;
    // Onto the tail the worker pops next, the earliest-popped packet last, so
    // they are retried first and in their original order.
    for _ in 0..pending {
        let moved: Option<Vec<u8>> = retry_transient(
            "valkey_lmove",
            DEFAULT_MAX_RETRIES,
            DEFAULT_BASE_BACKOFF,
            is_transient_redis_error,
            || {},
            || {
                let mut con = con.clone();
                async move {
                    con.lmove(
                        temp_queue,
                        input_queue_name,
                        redis::Direction::Left,
                        redis::Direction::Right,
                    )
                    .await
                }
            },
        )
        .await
        .inspect_err(as_error!("failed to requeue an alert from the temp queue"))?;
        if moved.is_none() {
            break;
        }
        recovered += 1;
    }
    Ok(recovered)
}

async fn retry_valkey<T, Fut>(
    operation: &'static str,
    survey: &str,
    op: impl FnMut() -> Fut,
) -> Result<T, redis::RedisError>
where
    Fut: Future<Output = Result<T, redis::RedisError>>,
{
    retry_transient(
        operation,
        DEFAULT_MAX_RETRIES,
        DEFAULT_BASE_BACKOFF,
        is_transient_redis_error,
        || record_worker_retry("alert", survey, operation),
        op,
    )
    .await
}

#[instrument(skip_all, err)]
async fn retrieve_avro_bytes(
    con: &redis::aio::MultiplexedConnection,
    survey: &str,
    input_queue_name: &str,
    temp_queue_name: &str,
) -> Result<Option<Vec<u8>>, AlertWorkerError> {
    let result = retry_valkey("valkey_rpoplpush", survey, || {
        let mut con = con.clone();
        async move {
            con.rpoplpush::<&str, &str, Option<Vec<Vec<u8>>>>(input_queue_name, temp_queue_name)
                .await
        }
    })
    .await
    .inspect_err(as_error!("failed to pop from input queue"))?;

    match result {
        Some(mut value) => match value.remove(0) {
            avro_bytes if !avro_bytes.is_empty() => Ok(Some(avro_bytes)),
            _ => Err(AlertWorkerError::GetAvroBytesError),
        },
        None => Ok(None),
    }
}

async fn remove_from_temp_queue(
    con: &redis::aio::MultiplexedConnection,
    survey: &str,
    temp_queue_name: &str,
    avro_bytes: &Vec<u8>,
) -> Result<(), AlertWorkerError> {
    retry_valkey("valkey_lrem", survey, || {
        let mut con = con.clone();
        async move {
            con.lrem::<&str, &Vec<u8>, isize>(temp_queue_name, 1, avro_bytes)
                .await
        }
    })
    .await
    .inspect_err(as_error!("failed to remove alert from temp queue"))?;
    Ok(())
}

#[instrument(skip_all, err)]
async fn handle_process_result(
    con: &redis::aio::MultiplexedConnection,
    survey: &str,
    temp_queue_name: &str,
    output_queue_name: &str,
    avro_bytes: Vec<u8>,
    result: Result<ProcessAlertStatus, AlertError>,
) -> Result<(), AlertWorkerError> {
    match result {
        Ok(ProcessAlertStatus::Added(candid)) => {
            // queue the candid for processing by the classifier
            retry_valkey("valkey_lpush", survey, || {
                let mut con = con.clone();
                async move {
                    con.lpush::<&str, i64, isize>(output_queue_name, candid)
                        .await
                }
            })
            .await
            .inspect_err(as_error!("failed to push to output queue"))?;
            remove_from_temp_queue(con, survey, temp_queue_name, &avro_bytes).await?;
        }
        Ok(ProcessAlertStatus::Exists(candid)) => {
            debug!(?candid, "alert already exists");
            remove_from_temp_queue(con, survey, temp_queue_name, &avro_bytes).await?;
        }
        Err(
            error @ (AlertError::Avro(_)
            | AlertError::DecodeError(_)
            | AlertError::MagicBytesError
            | AlertError::MissingObjectId
            | AlertError::AmbiguousObjectId(..)
            | AlertError::MissingCutout
            | AlertError::MissingFluxPSF
            | AlertError::MissingFluxPSFError
            | AlertError::NonFiniteFluxPSF
            | AlertError::MissingFluxAperture
            | AlertError::MissingFluxApertureError
            | AlertError::MissingMagZPSci
            | AlertError::UnknownFid(_)
            | AlertError::DarkFrame
            | AlertError::MissingDiffmaglim
            | AlertError::InvalidDiffmaglim(_)
            | AlertError::InvalidTimeseriesInput(_)),
        ) => {
            log_error!(WARN, error, "invalid alert, dropping");
            remove_from_temp_queue(con, survey, temp_queue_name, &avro_bytes).await?;
        }
        Err(error) => {
            log_error!(WARN, error, "error processing alert, skipping");
        }
    }
    Ok(())
}

#[tokio::main]
// No `#[instrument]`: this is the long-lived alert worker loop; a wrapping
// span would put every per-alert span under a single root trace.
pub async fn run_alert_worker<T: AlertWorker>(
    mut receiver: mpsc::Receiver<WorkerCmd>,
    config_path: &str,
    worker_id: Uuid,
    queues: WorkerQueues,
) -> Result<(), AlertWorkerError> {
    debug!(?config_path);
    let config = AppConfig::from_path(config_path)?;
    let survey = T::survey();
    let worker_config = config
        .workers
        .get(&survey)
        .ok_or(AlertWorkerError::WorkerConfigMissing(survey.clone()))?;

    let mut alert_processor = T::new(config_path).await?;

    let input_queue_name = queues
        .input
        .unwrap_or_else(|| alert_processor.input_queue_name());
    let temp_queue_name = alert_temp_queue_name(&input_queue_name);
    let output_queue_name = queues
        .output
        .unwrap_or_else(|| alert_processor.output_queue_name());

    let con = config
        .build_redis()
        .await
        .inspect_err(as_error!("failed to create redis client"))?;
    let survey_name = survey.to_string();
    let db = config.build_db().await?;
    let mut stats = ingest_stats::MinuteStats::new();
    let mut last_stats_flush = std::time::Instant::now();

    let command_interval: usize = worker_config.command_interval;
    let mut command_check_countdown = command_interval;

    let worker_id_attr = KeyValue::new("worker.id", worker_id.to_string());
    let survey_attr = KeyValue::new("survey", survey.to_string());
    let active_attrs = [worker_id_attr.clone(), survey_attr.clone()];
    let ok_added_attrs = vec![
        worker_id_attr.clone(),
        survey_attr.clone(),
        KeyValue::new("status", "ok"),
        KeyValue::new("reason", "added"),
    ];
    let ok_exists_attrs = vec![
        worker_id_attr.clone(),
        survey_attr.clone(),
        KeyValue::new("status", "ok"),
        KeyValue::new("reason", "exists"),
    ];
    let input_error_attrs = vec![
        worker_id_attr.clone(),
        survey_attr.clone(),
        KeyValue::new("status", "error"),
        KeyValue::new("reason", "input_queue"),
    ];
    let processing_error_attrs = vec![
        worker_id_attr.clone(),
        survey_attr.clone(),
        KeyValue::new("status", "error"),
        KeyValue::new("reason", "processing"),
    ];
    let output_error_attrs = vec![
        worker_id_attr,
        survey_attr,
        KeyValue::new("status", "error"),
        KeyValue::new("reason", "output_queue"),
    ];
    loop {
        if !stats.is_empty() && last_stats_flush.elapsed() >= STATS_FLUSH_INTERVAL {
            ingest_stats::flush(&db, &survey_name, &mut stats).await;
            last_stats_flush = std::time::Instant::now();
        }
        // check for command from threadpool
        if command_check_countdown == 0 {
            if should_terminate(&mut receiver) {
                break;
            }
            command_check_countdown = command_interval;
        }

        ACTIVE.add(1, &active_attrs);

        command_check_countdown -= 1;
        let result =
            retrieve_avro_bytes(&con, &survey_name, &input_queue_name, &temp_queue_name).await;

        let avro_bytes = match result {
            Ok(Some(bytes)) => bytes,
            Ok(None) => {
                trace!("queue is empty");
                ACTIVE.add(-1, &active_attrs);
                tokio::time::sleep(tokio::time::Duration::from_millis(QUEUE_EMPTY_DELAY_MS)).await;
                command_check_countdown = 0;
                continue;
            }
            Err(e) => {
                log_error!(e, "failed to retrieve avro bytes");
                ACTIVE.add(-1, &active_attrs);
                ALERT_PROCESSED.add(1, &input_error_attrs);
                tokio::time::sleep(tokio::time::Duration::from_secs(VALKEY_ERROR_DELAY_SECS)).await;
                command_check_countdown = 0;
                continue;
            }
        };

        let (received_ms, payload) = ingest_stats::unwrap(&avro_bytes);
        let process_result = alert_processor.process_alert(payload).await;
        if let (Ok(ProcessAlertStatus::Added(candid)), Some(received_ms)) =
            (&process_result, received_ms)
        {
            ingest_stats::mark_received(&con, &survey_name, *candid, received_ms).await;
            stats
                .entry(ingest_stats::minute_of(received_ms))
                .or_default()
                .received += 1;
        }
        let mut attributes = match process_result {
            Ok(ProcessAlertStatus::Added(_)) => &ok_added_attrs,
            Ok(ProcessAlertStatus::Exists(_)) => &ok_exists_attrs,
            Err(_) => &processing_error_attrs,
        };
        let handle_result = handle_process_result(
            &con,
            &survey_name,
            &temp_queue_name,
            &output_queue_name,
            avro_bytes,
            process_result,
        )
        .await
        .inspect_err(as_error!("failed to handle process result"));
        if handle_result.is_err() {
            attributes = &output_error_attrs;
        }

        ACTIVE.add(-1, &active_attrs);
        ALERT_PROCESSED.add(1, attributes);
        count_processed_alert();

        handle_result?;
    }
    ingest_stats::flush(&db, &survey_name, &mut stats).await;
    Ok(())
}

#[cfg(test)]
mod queue_tests {
    use super::{alert_temp_queue_name, recover_temp_queue, retrieve_avro_bytes};
    use crate::{conf, kafka::push_to_queue, utils::testing::TEST_CONFIG_FILE};
    use redis::AsyncCommands;

    async fn pop(con: &redis::aio::MultiplexedConnection, input: &str) -> Option<String> {
        retrieve_avro_bytes(con, "TEST", input, &alert_temp_queue_name(input))
            .await
            .unwrap()
            .map(|packet| String::from_utf8(packet).unwrap())
    }

    #[tokio::test]
    async fn test_packets_are_processed_in_arrival_order() {
        let input = "TEST_order_alerts_packets_queue";
        let temp = alert_temp_queue_name(input);
        let config = conf::load_config(Some(TEST_CONFIG_FILE)).unwrap();
        let mut con = config.build_redis().await.unwrap();
        con.del::<_, usize>(&[input, temp.as_str()]).await.unwrap();

        for packet in ["a", "b", "c", "d"] {
            push_to_queue(&con, input, packet.as_bytes()).await.unwrap();
        }
        assert_eq!(pop(&con, input).await.as_deref(), Some("a"));
        assert_eq!(pop(&con, input).await.as_deref(), Some("b"));

        // The worker dies with "a" and "b" in flight; they are retried first.
        assert_eq!(recover_temp_queue(&mut con, input).await.unwrap(), 2);
        let mut order = vec![];
        while let Some(packet) = pop(&con, input).await {
            order.push(packet);
        }
        assert_eq!(order, ["a", "b", "c", "d"]);

        con.del::<_, usize>(&[input, temp.as_str()]).await.unwrap();
    }
}
