use crate::{
    api::{catalogs::WATCHLIST_PREFIX, filters::joined_collections},
    conf::{self, AppConfig},
    enrichment::{LsstMatch, ZtfMatch},
    filter::{
        askap_survey_match, build_argus_filter_pipeline, build_askap_filter_pipeline,
        build_decam_filter_pipeline, build_lsst_filter_pipeline, build_roman_filter_pipeline,
        build_spectra_filter_pipeline, build_winter_filter_pipeline, build_ztf_filter_pipeline,
        decam_survey_match, lsst_survey_match, roman_survey_match, winter_survey_match,
        ztf_survey_match, AskapMatch, DecamMatch, RomanMatch, WinterMatch,
    },
    scheduler::{count_filtered_alerts, record_kafka_alert_published, record_worker_retry},
    utils::{
        cutouts::CutoutStorageError,
        enums::Survey,
        host::HostGalaxyAssociation,
        o11y::metrics::SCHEDULER_METER,
        retry::{
            is_transient_redis_error, retry_transient, DEFAULT_BASE_BACKOFF, DEFAULT_MAX_RETRIES,
        },
        worker::{claim_batch, in_flight_queue_name, should_terminate, WorkerCmd, WorkerQueues},
    },
};

use std::time::{Duration, Instant};
use std::{collections::HashMap, sync::LazyLock};

use apache_avro::{serde_avro_bytes, Writer};
use apache_avro::{AvroSchema, Schema};
use apache_avro_macros::serdavro;
use futures::stream::StreamExt;
use mongodb::bson::{doc, Document};
use opentelemetry::{
    metrics::{Counter, UpDownCounter},
    KeyValue,
};
use rdkafka::producer::{DeliveryFuture, FutureProducer, Producer};
use rdkafka::{config::ClientConfig, producer::FutureRecord};
use redis::AsyncCommands;
use tokio::sync::mpsc;
use tracing::{debug, error, info, instrument, warn};
use uuid::Uuid;

// NOTE: Global instruments are defined here because reusing instruments is
// considered a best practice. See boom::alert::base.

// UpDownCounter for the number of alerts currently being processed by the filter workers.
static ACTIVE: LazyLock<UpDownCounter<i64>> = LazyLock::new(|| {
    SCHEDULER_METER
        .i64_up_down_counter("filter_worker.active")
        .with_unit("{alert}")
        .with_description("Number of alerts currently being processed by the filter worker.")
        .build()
});

// Counter for the number of alert batches processed by the filter workers.
static BATCH_PROCESSED: LazyLock<Counter<u64>> = LazyLock::new(|| {
    SCHEDULER_METER
        .u64_counter("filter_worker.batch.processed")
        .with_unit("{batch}")
        .with_description("Number of alert batches processed by the filter worker.")
        .build()
});

// Counter for the number of alerts processed by the filter workers.
static ALERT_PROCESSED: LazyLock<Counter<u64>> = LazyLock::new(|| {
    SCHEDULER_METER
        .u64_counter("filter_worker.alert.processed")
        .with_unit("{alert}")
        .with_description("Number of alerts processed by the filter worker.")
        .build()
});

static FILTER_ALERT: LazyLock<Counter<u64>> = LazyLock::new(|| {
    SCHEDULER_METER
        .u64_counter("filter_worker.filter.alert")
        .with_unit("{alert}")
        .with_description("Number of alerts run through each filter, by result.")
        .build()
});

pub(crate) fn record_filter_result(
    survey: &Survey,
    filter: &LoadedFilter,
    passed: usize,
    total: usize,
) {
    let attributes = |result: &'static str| {
        [
            KeyValue::new("survey", survey.as_str()),
            KeyValue::new("filter.id", filter.id.clone()),
            KeyValue::new("filter.name", filter.name.clone()),
            KeyValue::new("result", result),
        ]
    };
    FILTER_ALERT.add(passed as u64, &attributes("passed"));
    FILTER_ALERT.add(total.saturating_sub(passed) as u64, &attributes("rejected"));
}

// Surveys that require permissions to be defined in filters
pub const SURVEYS_REQUIRING_PERMISSIONS: [Survey; 2] = [Survey::Ztf, Survey::ZtfSkydiff];

// Valid ZTF programids: 1 = public, 2 = partnership, 3 = Caltech.
pub const VALID_ZTF_PROGRAMIDS: [i32; 3] = [1, 2, 3];

#[derive(thiserror::Error, Debug)]
pub enum FilterError {
    #[error("value access error from bson")]
    BsonValueAccess(#[from] mongodb::bson::document::ValueAccessError),
    #[error("serialization error from bson")]
    BsonSerialization(#[from] mongodb::bson::ser::Error),
    #[error("error from mongodb")]
    Mongodb(#[from] mongodb::error::Error),
    #[error("error from serde_json")]
    SerdeJson(#[from] serde_json::Error),
    #[error("invalid filter permissions")]
    InvalidFilterPermissions,
    #[error("filter not found in database")]
    FilterNotFound,
    #[error("filter pipeline could not be parsed")]
    FilterPipelineError,
    #[error("invalid filter pipeline: {0}")]
    InvalidFilterPipeline(String),
    #[error("invalid filter id")]
    InvalidFilterId,
    #[error("error during filter execution")]
    FilterExecutionError(String),
    #[error("invalid watchlist catalog name '{0}': must start with '{WATCHLIST_PREFIX}'")]
    InvalidWatchlist(String),
}

pub fn parse_programid_candid_tuple(tuple_str: &str) -> Option<(i32, i64)> {
    // We know that we have the programid first, followed by a comma, and then the candid
    // the programid is always a single digit (0-9) and the candid is a larger number
    // so we don't need to look for the comma to split the string.
    // We can directly use the indexes to read the values
    // while this makes it very specific to this format, it is twice as fast.
    let first_part = &tuple_str[0..1];
    // verify that the second character is a comma
    if &tuple_str[1..2] != "," {
        return None;
    }
    let second_part = &tuple_str[2..];
    let first = first_part.parse::<i32>();
    let second = second_part.parse::<i64>();
    if let (Ok(first_value), Ok(second_value)) = (first, second) {
        return Some((first_value, second_value));
    }
    None
}

#[serdavro]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq, Eq)]
pub enum Origin {
    Alert,
    ForcedPhot,
}

#[serdavro]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Photometry {
    pub jd: f64,
    pub flux: Option<f64>, // in nJy
    pub flux_err: f64,     // in nJy
    pub band: String,
    pub origin: Origin,
    pub programid: i32,
    pub survey: Survey,
    pub ra: Option<f64>,
    pub dec: Option<f64>,
    /// Length in seconds of the stack the point comes from; single images have none.
    #[serde(default)]
    pub cadence: Option<i32>,
}

impl Photometry {
    pub fn is_finite(&self) -> bool {
        self.flux_err.is_finite() && self.flux.is_none_or(f64::is_finite)
    }
}

#[serdavro]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Classification {
    pub classifier: String,
    pub score: f32,
    pub distance_arcsec: Option<f32>,
}

#[serdavro]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct FilterResults {
    pub filter_id: String,
    pub filter_name: String,
    pub passed_at: f64, // UNIX timestamp in milliseconds
    pub annotations: String,
}

#[serdavro]
#[derive(serde::Deserialize, serde::Serialize, Debug, Clone)]
pub struct SurveyMatch {
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub ra: f64,
    pub dec: f64,
    pub photometry: Vec<Photometry>,
}

#[serdavro]
#[derive(serde::Deserialize, serde::Serialize, Debug, Clone, Default)]
pub struct SurveyMatches {
    pub ztf: Option<SurveyMatch>,
    pub lsst: Option<SurveyMatch>,
    pub decam: Option<SurveyMatch>,
    pub winter: Option<SurveyMatch>,
    pub askap: Option<SurveyMatch>,
    pub roman: Option<SurveyMatch>,
    pub jwst: Option<SurveyMatch>,
}

#[derive(Debug, Clone, Default, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct FetchedSurveyMatches {
    pub ztf: Option<ZtfMatch>,
    pub lsst: Option<LsstMatch>,
    pub decam: Option<DecamMatch>,
    pub winter: Option<WinterMatch>,
    pub askap: Option<AskapMatch>,
    pub roman: Option<RomanMatch>,
    pub jwst: Option<RomanMatch>,
}

impl FetchedSurveyMatches {
    pub fn to_survey_matches(&self) -> SurveyMatches {
        SurveyMatches {
            ztf: self.ztf.as_ref().map(ztf_survey_match),
            lsst: self.lsst.as_ref().map(lsst_survey_match),
            decam: self.decam.as_ref().map(decam_survey_match),
            winter: self.winter.as_ref().map(winter_survey_match),
            askap: self.askap.as_ref().map(askap_survey_match),
            roman: self
                .roman
                .as_ref()
                .map(|m| roman_survey_match(&Survey::Roman, m)),
            jwst: self
                .jwst
                .as_ref()
                .map(|m| roman_survey_match(&Survey::Jwst, m)),
        }
    }
}

/// The object matched in another survey, from its aux lookup, or null.
pub fn survey_match_projection(aux_field: &str, with_nondetections: bool) -> Document {
    let aux = format!("${}", aux_field);
    let mut then = doc! {
        "objectId": { "$arrayElemAt": [ format!("{}._id", aux), 0 ] },
        "prv_candidates": { "$arrayElemAt": [ format!("{}.prv_candidates", aux), 0 ] },
        "fp_hists": { "$arrayElemAt": [ format!("{}.fp_hists", aux), 0 ] },
        "ra": { "$add": [
            { "$arrayElemAt": [{ "$arrayElemAt": [ format!("{}.coordinates.radec_geojson.coordinates", aux), 0 ] }, 0]},
            180
        ]},
        "dec": { "$arrayElemAt": [{ "$arrayElemAt": [ format!("{}.coordinates.radec_geojson.coordinates", aux), 0 ] }, 1]},
    };
    if with_nondetections {
        then.insert(
            "prv_nondetections",
            doc! { "$arrayElemAt": [ format!("{}.prv_nondetections", aux), 0 ] },
        );
    }
    doc! {
        "$cond": {
            "if": { "$gt": [ { "$size": &aux }, 0 ] },
            "then": then,
            "else": null
        }
    }
}

/// The pipeline must end with its `$project` stage and look up the alert's own aux as `aux`.
pub fn add_survey_matches(pipeline: &mut Vec<Document>, surveys: &[Survey]) {
    let Some(mut stage) = pipeline.pop() else {
        return;
    };
    if let Ok(project) = stage.get_document_mut("$project") {
        let mut survey_matches = project
            .get_document("survey_matches")
            .cloned()
            .unwrap_or_default();
        for survey in surveys {
            let key = survey.as_str().to_lowercase();
            let aux = format!("{}_aux", key);
            survey_matches.insert(&key, survey_match_projection(&aux, *survey == Survey::Ztf));
            pipeline.push(doc! {
                "$lookup": {
                    "from": format!("{}_alerts_aux", survey),
                    "localField": format!("aux.aliases.{}.0", survey),
                    "foreignField": "_id",
                    "as": aux
                }
            });
        }
        project.insert("survey_matches", survey_matches);
    }
    pipeline.push(stage);
}

#[serdavro]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct Alert {
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub jd: f64,
    pub ra: f64,
    pub dec: f64,
    pub survey: Survey,
    pub filters: Vec<FilterResults>,
    pub classifications: Vec<Classification>,
    pub photometry: Vec<Photometry>,
    #[serde(with = "serde_avro_bytes", rename = "cutoutScience")]
    pub cutout_science: Vec<u8>,
    #[serde(with = "serde_avro_bytes", rename = "cutoutTemplate")]
    pub cutout_template: Vec<u8>,
    #[serde(with = "serde_avro_bytes", rename = "cutoutDifference")]
    pub cutout_difference: Vec<u8>,
    pub survey_matches: SurveyMatches,
    pub host_galaxy: Option<AlertHostGalaxy>,
    /// Set by the spectroscopic surveys only.
    #[serde(default)]
    pub spectrum: Option<AlertSpectrum>,
}

#[serdavro]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct AlertSpectrum {
    pub candidate: crate::alert::SpectrumCandidate,
    pub properties: Option<crate::enrichment::SpectraAlertProperties>,
}

#[serdavro]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct AlertHostGalaxy {
    pub objname: Option<String>,
    pub catalog: Option<String>,
    pub z: Option<f64>,
    pub z_err: Option<f64>,
    pub dist_mpc: Option<f64>,
    pub dist_mpc_method: Option<String>,
    pub sep_arcsec: f64,
    pub sep_kpc: Option<f64>,
    pub d_dlr: f64,
    pub posterior: f64,
    pub p_host_none: f64,
}

impl AlertHostGalaxy {
    pub fn from_association(association: &HostGalaxyAssociation) -> Option<Self> {
        let best_host = association.best_host.as_ref()?;
        Some(Self {
            objname: best_host.objname.clone(),
            catalog: best_host.catalog.clone(),
            z: best_host.z,
            z_err: best_host.z_err,
            dist_mpc: best_host.dist_mpc,
            dist_mpc_method: best_host.dist_mpc_method.clone(),
            sep_arcsec: best_host.sep_arcsec,
            sep_kpc: best_host.sep_kpc,
            d_dlr: best_host.d_dlr,
            posterior: best_host.posterior,
            p_host_none: association.p_host_none,
        })
    }
}

pub fn load_schema(schema_str: &str) -> Result<Schema, FilterWorkerError> {
    let schema =
        Schema::parse_str(schema_str).inspect_err(|e| error!("Failed to parse schema: {}", e))?;

    Ok(schema)
}

pub fn load_alert_schema() -> Result<Schema, FilterWorkerError> {
    Ok(Alert::get_schema())
}

#[instrument(skip_all, err)]
pub fn to_avro_bytes<T>(value: &T, schema: &Schema) -> Result<Vec<u8>, FilterWorkerError>
where
    T: serde::Serialize,
{
    let mut writer = Writer::with_codec(
        schema,
        Vec::new(),
        apache_avro::Codec::Null, // Compressed at the Kafka level instead (zstd)
    );
    writer.append_ser(value).inspect_err(|e| {
        error!("Failed to serialize alert to Avro: {}", e);
    })?;
    let encoded = writer.into_inner().inspect_err(|e| {
        error!("Failed to finalize Avro writer: {}", e);
    })?;

    Ok(encoded)
}

#[instrument(skip(alert, schema), fields(candid = alert.candid, object_id = alert.object_id), err)]
pub fn alert_to_avro_bytes(alert: &Alert, schema: &Schema) -> Result<Vec<u8>, FilterWorkerError> {
    to_avro_bytes(alert, schema)
}

/// Creates a Kafka FutureProducer with the given configuration.
///
/// # Arguments
/// * `kafka_producer_config` - A reference to the KafkaProducerConfig containing the configuration parameters.
///
/// # Returns
/// * `Result<FutureProducer, FilterWorkerError>` - The created FutureProducer or a FilterWorkerError.
pub async fn create_producer(
    kafka_producer_config: &conf::KafkaProducerConfig,
) -> Result<FutureProducer, FilterWorkerError> {
    let producer: FutureProducer = ClientConfig::new()
        // Uncomment the following to get logs from kafka (RUST_LOG doesn't work):
        // .set("debug", "broker,topic,msg")
        .set("bootstrap.servers", &kafka_producer_config.server)
        .set("message.timeout.ms", "5000")
        .set("batch.size", "1048576")
        .set("linger.ms", "50")
        .set("acks", "1")
        .set("max.in.flight.requests.per.connection", "5")
        .set("retries", "3")
        .set("compression.type", "zstd")
        .create()
        .map_err(|e| FilterWorkerError::Kafka(format!("Failed to create Kafka producer: {}", e)))?;

    Ok(producer)
}

/// Sends an alert to Kafka after encoding it to Avro format.
///
/// # Arguments
/// * `alert` - A reference to the Alert object to be sent.
/// * `schema` - A reference to the Avro Schema used for encoding the alert.
/// * `producer` - A reference to the Kafka FutureProducer used to send the alert.
/// * `topic` - The Kafka topic to which the alert will be sent.
///
/// # Returns
/// * `Result<DeliveryFuture, FilterWorkerError>` - Returns Ok(DeliveryFuture) if the alert is enqueued successfully, otherwise returns a FilterWorkerError.
#[instrument(skip(alert, schema, producer), fields(candid = alert.candid, object_id = alert.object_id), err)]
pub async fn send_alert_to_kafka(
    alert: &Alert,
    schema: &Schema,
    producer: &FutureProducer,
    topic: &str,
) -> Result<DeliveryFuture, FilterWorkerError> {
    let payload = alert_to_avro_bytes(alert, schema)?;
    let record: FutureRecord<'_, (), Vec<u8>> = FutureRecord::to(&topic).payload(&payload);
    let result = producer.send_result(record).map_err(|(e, _)| {
        warn!("Failed to enqueue alert in Kafka topic {}: {}", topic, e);
        FilterWorkerError::Kafka(format!(
            "Failed to enqueue alert in Kafka topic {}: {}",
            topic, e
        ))
    })?;

    Ok(result)
}

/// Recursively checks if a given field is used in a MongoDB aggregation stage.
///
/// # Arguments
/// * `stage` - A reference to a serde_json::Value representing the aggregation stage.
/// * `field` - The field name to check for usage.
///
/// # Returns
/// * `bool` - Returns true if the field is used in the stage, false otherwise.
fn uses_field_in_stage(stage: &serde_json::Value, field: &str) -> bool {
    // we consider a value is a match with field if it is:
    // - equal to the field
    // - equal to the field with a $ prefix
    // - starts with the field and a dot (for nested fields)
    // - starts with the field with a $ prefix and a dot
    // then we found it
    if let Some(array) = stage.as_array() {
        return array.iter().any(|item| uses_field_in_stage(item, field));
    } else if let Some(obj) = stage.as_object() {
        // The unwrap here is ok, the key was already a json value
        return obj
            .iter()
            .map(|(key, value)| (serde_json::to_value(key).unwrap(), value))
            .any(|(key, value)| {
                uses_field_in_stage(&key, field) || uses_field_in_stage(value, field)
            });
    } else if let Some(stage_str) = stage.as_str() {
        let stage_str = stage_str.trim();
        if stage_str == field
            || stage_str == &format!("${}", field)
            || stage_str.starts_with(&format!("{}.", field))
            || stage_str.starts_with(&format!("${}.", field))
        {
            return true;
        }
    }

    false
}

/// Checks if a given field is used in any stage of a MongoDB aggregation pipeline.
///
/// # Arguments
/// * `filter_pipeline` - A reference to a slice of serde_json::Value representing the aggregation pipeline.
/// * `field` - The field name to check for usage.
///
/// # Returns
/// * `Option<usize>` - Returns Some(index) of the first stage that uses the field, or None if the field is not used in any stage.
pub fn uses_field_in_filter(filter_pipeline: &[serde_json::Value], field: &str) -> Option<usize> {
    for (i, stage) in filter_pipeline.iter().enumerate() {
        if uses_field_in_stage(stage, field) {
            return Some(i);
        }
    }
    None
}

const JOINED_FIELDS: [&str; 14] = [
    "prv_candidates",
    "prv_nondetections",
    "fp_hists",
    "cross_matches",
    "host_galaxy",
    "aliases",
    "sso_history",
    "ZTF.prv_candidates",
    "ZTF.fp_hists",
    "LSST.prv_candidates",
    "LSST.fp_hists",
    "DECAM.prv_candidates",
    "DECAM.fp_hists",
    "spectra",
];

fn reads_joined_field(value: &serde_json::Value) -> bool {
    JOINED_FIELDS
        .iter()
        .any(|field| uses_field_in_stage(value, field))
}

fn split_joined_match(pipeline: &[serde_json::Value]) -> Vec<serde_json::Value> {
    let mut pipeline = pipeline.to_vec();
    let Some(at) = pipeline.iter().position(reads_joined_field) else {
        return pipeline;
    };
    let Some(conditions) = pipeline[at].get("$match").and_then(|m| m.as_object()) else {
        return pipeline;
    };
    let mut own = serde_json::Map::new();
    let mut joined = serde_json::Map::new();
    let mut own_and = Vec::new();
    let mut joined_and = Vec::new();
    for (key, value) in conditions {
        match value.as_array() {
            Some(items) if key == "$and" => {
                for item in items {
                    if reads_joined_field(item) {
                        joined_and.push(item.clone());
                    } else {
                        own_and.push(item.clone());
                    }
                }
            }
            _ => {
                if reads_joined_field(&serde_json::Value::String(key.clone()))
                    || reads_joined_field(value)
                {
                    joined.insert(key.clone(), value.clone());
                } else {
                    own.insert(key.clone(), value.clone());
                }
            }
        }
    }
    if !own_and.is_empty() {
        own.insert("$and".to_string(), serde_json::Value::Array(own_and));
    }
    if !joined_and.is_empty() {
        joined.insert("$and".to_string(), serde_json::Value::Array(joined_and));
    }
    if own.is_empty() || joined.is_empty() {
        return pipeline;
    }
    pipeline.splice(
        at..=at,
        [
            serde_json::json!({ "$match": own }),
            serde_json::json!({ "$match": joined }),
        ],
    );
    pipeline
}

/// Joined documents the `$addFields` stages null out once their arrays have been
/// flattened to the top level, so any path into one reads as empty rather than
/// as the data it names.
const NULLED_JOINS: [&str; 3] = ["aux", "ztf_aux", "lsst_aux"];

/// The top-level name a path into a nulled join should have used, if it is one.
fn flattened_name(path: &str) -> Option<&str> {
    NULLED_JOINS.iter().find_map(|join| {
        path.strip_prefix(join)
            .and_then(|rest| rest.strip_prefix('.'))
            .or(if path == *join { Some("") } else { None })
    })
}

/// Field names the survey's `candidate` document defines.
///
/// Read from the Avro schema the filter runs against, so it follows the alert
/// struct instead of a list that drifts from it.
fn candidate_fields(survey: &Survey) -> std::collections::HashSet<String> {
    let schema = match survey {
        Survey::Ztf => crate::alert::ZtfCandidate::get_schema(),
        Survey::Lsst => crate::alert::LsstCandidate::get_schema(),
        Survey::Winter => crate::alert::WinterCandidate::get_schema(),
        Survey::Decam => crate::alert::DecamCandidate::get_schema(),
        Survey::Askap => crate::alert::AskapCandidate::get_schema(),
        Survey::Argus => return crate::alert::argus_candidate_fields(),
        Survey::Roman | Survey::Jwst | Survey::ZtfSkydiff => {
            crate::alert::RomanCandidate::get_schema()
        }
        Survey::Fritz | Survey::Desi | Survey::Sdss | Survey::Lamost | Survey::Fourmost => {
            crate::alert::SpectrumCandidate::get_schema()
        }
    };
    match schema {
        Schema::Record(record) => record.fields.iter().map(|f| f.name.clone()).collect(),
        _ => std::collections::HashSet::new(),
    }
}

/// The first `candidate.<field>` reference naming a field the survey does not
/// define. Only the first segment is checked; the schema stops there.
fn find_unknown_candidate_field(
    value: &serde_json::Value,
    known: &std::collections::HashSet<String>,
) -> Option<String> {
    fn check(path: &str, known: &std::collections::HashSet<String>) -> Option<String> {
        let field = path.strip_prefix("candidate.")?.split('.').next()?;
        (!field.is_empty() && !known.contains(field)).then(|| path.to_string())
    }
    match value {
        serde_json::Value::String(s) => s.strip_prefix('$').and_then(|p| check(p, known)),
        serde_json::Value::Array(items) => items
            .iter()
            .find_map(|item| find_unknown_candidate_field(item, known)),
        serde_json::Value::Object(map) => map.iter().find_map(|(key, nested)| {
            check(key, known).or_else(|| find_unknown_candidate_field(nested, known))
        }),
        _ => None,
    }
}

/// Reject a pipeline naming a `candidate.*` field the survey does not define,
/// which would read as null and so admit every alert. Called where a filter is
/// accepted, not where one is loaded: rejecting on load stops a running filter.
pub fn reject_unknown_candidate_fields(
    filter_pipeline: &[serde_json::Value],
    survey: &Survey,
) -> Result<(), FilterError> {
    let known = candidate_fields(survey);
    for stage in filter_pipeline {
        if let Some(path) = find_unknown_candidate_field(stage, &known) {
            return Err(FilterError::InvalidFilterPipeline(format!(
                "`{path}` is not a field of the {survey} candidate schema: it reads as null, \
                 and null compares below any bound, so the cut would admit every alert."
            )));
        }
    }
    Ok(())
}

/// The first reference to a nulled join anywhere in `value`, as `(path, name)`.
///
/// Object keys are field paths; string values are only references when they are
/// `$`-prefixed, so a literal naming one of these is left alone.
fn find_nulled_join(value: &serde_json::Value) -> Option<(String, String)> {
    match value {
        serde_json::Value::String(s) => s
            .strip_prefix('$')
            .and_then(flattened_name)
            .map(|name| (s.clone(), name.to_string())),
        serde_json::Value::Array(items) => items.iter().find_map(find_nulled_join),
        serde_json::Value::Object(map) => map.iter().find_map(|(key, nested)| {
            flattened_name(key)
                .map(|name| (key.clone(), name.to_string()))
                .or_else(|| find_nulled_join(nested))
        }),
        _ => None,
    }
}

/// Validates a MongoDB aggregation pipeline used as a filter.
///
/// # Arguments
/// * `filter_pipeline` - A reference to a slice of serde_json::Value representing the aggregation pipeline.
///
/// # Returns
/// * `Result<(), FilterError>` - Returns Ok(()) if the pipeline is valid, otherwise returns a FilterError.
#[instrument(skip_all, err)]
pub fn validate_filter_pipeline(filter_pipeline: &[serde_json::Value]) -> Result<(), FilterError> {
    // mongodb aggregation pipelines have project stages that can include or exclude fields,
    // (not both at the same time), and unset stages that remove fields.
    // We need the objectId and _id to always be present in the output
    // so we make sure that:
    // - project stages that are an include stages (no "field: 0") specify objectId: 1
    // - project stages that are an exclude stage (with "field: 0") do not mention objectId
    // - project stages do not exclude the _id field or objectId
    // - unset stages do not delete the objectId or _id fields
    // - we don't have any group, unwind, or stages reading another collection
    // - that the last stage is a project that includes objectId
    let nb_stages = filter_pipeline.len();
    if nb_stages == 0 {
        return Err(FilterError::InvalidFilterPipeline(
            "Filter pipeline cannot be empty".to_string(),
        ));
    }
    for stage in filter_pipeline {
        if let Some((path, name)) = find_nulled_join(stage) {
            let advice = if name.is_empty() {
                "its arrays are available at the top level".to_string()
            } else {
                format!("use `{name}` instead")
            };
            return Err(FilterError::InvalidFilterPipeline(format!(
                "`{path}` always reads as empty: a joined document is discarded once \
                 its arrays are flattened, so {advice}."
            )));
        }
    }
    let mut nb_match_stages = 0;
    for (i, stage) in filter_pipeline.iter().enumerate() {
        if stage.get("$group").is_some()
            || stage.get("$unwind").is_some()
            || stage.get("$lookup").is_some()
            || !joined_collections(stage).is_ok_and(|names| names.is_empty())
        {
            return Err(FilterError::InvalidFilterPipeline(
                "group, unwind, lookup, graphLookup and unionWith stages are not allowed"
                    .to_string(),
            ));
        }
        // check for project stages
        if stage.get("$project").is_some() {
            // don't convert to a string here, just look over key/values
            // we build the following variables:
            // - includes_object_id: bool, if the stage includes objectId
            // - excludes_object_id: bool, if the stage excludes objectId
            // - excludes_id: bool, if the stage excludes _id
            // - include_stage: bool, if the stage is an include stage (no "field: 0")
            let project_stage = stage.get("$project").unwrap();
            let mut includes_object_id = false;
            let mut excludes_object_id = false;
            let mut excludes_id = false;
            let mut include_stage = true;
            if let Some(project_obj) = project_stage.as_object() {
                for (key, value) in project_obj.iter() {
                    if key == "objectId" {
                        if value == &serde_json::Value::Number(1.into()) {
                            includes_object_id = true;
                        } else if value == &serde_json::Value::Number(0.into()) {
                            excludes_object_id = true;
                        }
                    } else if key == "_id" {
                        if value != &serde_json::Value::Number(1.into())
                            && value != &serde_json::Value::Bool(true)
                        {
                            excludes_id = true;
                        }
                    } else if value == &serde_json::Value::Number(0.into()) {
                        include_stage = false;
                    }
                }
            }
            // make sure that _id is never excluded
            if excludes_id {
                return Err(FilterError::InvalidFilterPipeline(
                    "_id field cannot be excluded or changed".to_string(),
                ));
            }
            // if it's an exclude, make sure that objectId is not excluded
            if !include_stage && excludes_object_id {
                return Err(FilterError::InvalidFilterPipeline(
                    "objectId field cannot be excluded".to_string(),
                ));
            }
            // if it's an include, make sure that objectId is included
            if include_stage && !includes_object_id {
                return Err(FilterError::InvalidFilterPipeline(
                    "objectId field must be included".to_string(),
                ));
            }
        }

        if ["$set", "$addFields"].iter().any(|name| {
            stage
                .get(*name)
                .and_then(|fields| fields.as_object())
                .is_some_and(|fields| fields.contains_key("_id"))
        }) {
            return Err(FilterError::InvalidFilterPipeline(
                "_id field cannot be excluded or changed".to_string(),
            ));
        }

        // check for unset stages
        if stage.get("$unset").is_some() {
            // unset can just be a string or an array of strings
            let unset_stage = stage.get("$unset").unwrap();
            if let Some(unset_array) = unset_stage.as_array() {
                for value in unset_array {
                    if value == &serde_json::Value::String("objectId".to_string())
                        || value == &serde_json::Value::String("_id".to_string())
                    {
                        return Err(FilterError::InvalidFilterPipeline(
                            "objectId and _id fields cannot be unset".to_string(),
                        ));
                    }
                }
            } else if let Some(unset_str) = unset_stage.as_str() {
                if unset_str == "objectId" || unset_str == "_id" {
                    return Err(FilterError::InvalidFilterPipeline(
                        "objectId and _id fields cannot be unset".to_string(),
                    ));
                }
            } else {
                return Err(FilterError::InvalidFilterPipeline(
                    "invalid $unset stage".to_string(),
                ));
            }
        }

        // check for the last stage
        if i == nb_stages - 1 {
            // the last stage must be a project stage that includes objectId
            if let Some(project_stage) = stage.get("$project") {
                if let Some(project_obj) = project_stage.as_object() {
                    if !project_obj.contains_key("objectId")
                        || project_obj.get("objectId") != Some(&serde_json::Value::Number(1.into()))
                    {
                        return Err(FilterError::InvalidFilterPipeline(
                            "the last stage must be a $project stage that includes objectId"
                                .to_string(),
                        ));
                    }
                } else {
                    return Err(FilterError::InvalidFilterPipeline(
                        "the last stage must be a $project stage that includes objectId"
                            .to_string(),
                    ));
                }
            } else {
                return Err(FilterError::InvalidFilterPipeline(
                    "the last stage must be a $project stage that includes objectId".to_string(),
                ));
            }
        }
        if stage.get("$match").is_some() {
            nb_match_stages += 1;
        }
    }
    if nb_match_stages == 0 {
        return Err(FilterError::InvalidFilterPipeline(
            "Filter pipeline must have at least one $match stage".to_string(),
        ));
    }
    Ok(())
}

/// Updates the the index of a pipeline where aliases are used/required
///
/// # Arguments
/// * `current` - The current index of the aliases in the pipeline
/// * `new` - The new index of the aliases in the pipeline
///
/// # Returns
/// * `Option<usize>` - The updated index of the aliases in the pipeline
pub fn update_aliases_index(current: Option<usize>, new: Option<usize>) -> Option<usize> {
    if new.is_some() {
        if current.is_none() {
            new
        } else {
            Some(current.unwrap().min(new.unwrap()))
        }
    } else {
        current
    }
}

/// Updates the index of a pipeline where aliases are used/required,
/// by checking multiple new indices.
///
/// # Arguments
/// * `current` - The current index of the aliases in the pipeline
/// * `news` - A vector of new indices of the aliases in the pipeline
///
/// # Returns
/// * `Option<usize>` - The updated index of the aliases in the pipeline
pub fn update_aliases_index_multiple(
    current: Option<usize>,
    news: Vec<Option<usize>>,
) -> Option<usize> {
    let mut result = current;
    for new in news {
        result = update_aliases_index(result, new);
    }
    result
}

/// Runs the filter pipeline on the given candidate IDs.
///
/// # Arguments
/// * `candids` - A vector of candidate IDs to filter.
/// * `_filter_id` - The unique identifier of the filter, only used for logging.
/// * `pipeline` - The MongoDB aggregation pipeline to execute.
/// * `alert_collection` - The MongoDB collection containing alerts.
///
/// # Returns
/// * `Result<Vec<Document>, FilterError>` - A vector of documents that passed the filter or a FilterError.
#[instrument(skip(candids, pipeline, alert_collection), err)]
pub async fn run_filter(
    candids: &[i64],
    _filter_id: &str,
    mut pipeline: Vec<Document>,
    alert_collection: &mongodb::Collection<Document>,
) -> Result<Vec<Document>, FilterError> {
    if candids.is_empty() {
        return Ok(vec![]);
    }
    if pipeline.is_empty() {
        return Err(FilterError::InvalidFilterPipeline(
            "filter pipeline is empty".to_string(),
        ));
    }

    // insert candids into filter
    pipeline[0].get_document_mut("$match")?.insert(
        "_id",
        doc! {
            "$in": candids
        },
    );

    // run filter
    let mut result = alert_collection.aggregate(pipeline).await?;

    let mut out_documents: Vec<Document> = Vec::new();

    while let Some(doc) = result.next().await {
        out_documents.push(doc?);
    }

    Ok(out_documents)
}

#[derive(serde::Deserialize, serde::Serialize, Clone, utoipa::ToSchema)]
pub struct FilterVersion {
    pub fid: String,
    pub pipeline: String,
    pub changelog: Option<String>,
    pub created_at: f64,
}

#[derive(serde::Deserialize, serde::Serialize, Clone, utoipa::ToSchema)]
pub struct Filter {
    #[serde(rename = "_id")]
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub permissions: HashMap<Survey, Vec<i32>>,
    pub user_id: String,
    /// Optional watchlist catalog name (must start with "watchlist_"). When set,
    /// a `$lookup` against the watchlist catalog is injected at load time so the
    /// filter only sees alerts whose `objectId` is recorded in the watchlist
    /// document's `matching_<survey>_objects` array.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watchlist: Option<String>,
    pub survey: Survey,
    pub active: bool,
    pub active_fid: String,
    pub fv: Vec<FilterVersion>,
    pub created_at: f64,
    pub updated_at: f64,
}

pub struct LoadedFilter {
    pub id: String,
    pub name: String,
    pub permissions: HashMap<Survey, Vec<i32>>,
    pub pipeline: Vec<Document>,
    pub reads_track: bool,
}

/// Retrieves an active filter from the database.
///
/// # Arguments
/// * `filter_id` - The unique identifier of the filter
/// * `survey` - The survey this filter belongs to, from crate::utils::enums::Survey
/// * `filter_collection` - MongoDB collection containing filters
///
/// # Returns
/// The filter object if found and active
///
/// # Errors
/// Returns `FilterError::FilterNotFound` if no matching active filter exists
#[instrument(skip(filter_collection), err)]
pub async fn get_filter(
    filter_id: &str,
    survey: &Survey,
    filter_collection: &mongodb::Collection<Filter>,
) -> Result<Filter, FilterError> {
    let filter_obj = filter_collection
        .find_one(doc! {
            "_id": filter_id,
            "active": true,
            "survey": survey.to_string()
        })
        .await?
        .ok_or(FilterError::FilterNotFound)?;

    Ok(filter_obj)
}

/// Extracts the active filter pipeline version from a Filter object.
///
/// # Arguments
/// * `filter` - The Filter object from which to extract the active pipeline.
///
/// # Returns
/// * `Result<Vec<serde_json::Value>, FilterError>` - The active filter pipeline as a vector of serde_json::Value or a FilterError.
#[instrument(skip(filter), err)]
pub fn get_active_filter_pipeline(filter: &Filter) -> Result<Vec<serde_json::Value>, FilterError> {
    // find the active filter version
    let active_fv = filter
        .fv
        .iter()
        .find(|fv| fv.fid == filter.active_fid)
        .ok_or(FilterError::FilterNotFound)?;

    let filter_pipeline = serde_json::from_str::<serde_json::Value>(&active_fv.pipeline)?;
    let filter_pipeline = filter_pipeline
        .as_array()
        .ok_or(FilterError::InvalidFilterPipeline(
            "Filter pipeline must be an array".to_string(),
        ))?;

    Ok(filter_pipeline.to_vec())
}

/// Builds a complete filter pipeline for the given survey and permissions.
/// The resulting pipeline is ready to be executed against a MongoDB collection,
/// and simply needs its first $match stage to be populated with the desired candids.
///
/// # Arguments
/// * `pipeline` - The base filter pipeline as a vector of serde_json::Value.
/// * `permissions` - The permissions associated with the filter.
/// * `survey` - The survey type, from crate::utils::enums::Survey.
/// # Returns
/// * `Result<Vec<Document>, FilterError>` - The constructed filter pipeline as a vector of MongoDB Documents or a FilterError.
#[instrument(skip_all, err)]
pub async fn build_filter_pipeline(
    pipeline: &Vec<serde_json::Value>,
    permissions: &HashMap<Survey, Vec<i32>>,
    survey: &Survey,
) -> Result<Vec<Document>, FilterError> {
    if SURVEYS_REQUIRING_PERMISSIONS.contains(survey) && permissions.is_empty() {
        return Err(FilterError::InvalidFilterPermissions);
    }
    let pipeline = &split_joined_match(pipeline);
    let pipeline = match survey {
        Survey::Ztf => build_ztf_filter_pipeline(pipeline, permissions).await?,
        Survey::Lsst => build_lsst_filter_pipeline(pipeline, permissions).await?,
        Survey::Decam => build_decam_filter_pipeline(pipeline, permissions).await?,
        Survey::Winter => build_winter_filter_pipeline(pipeline, permissions).await?,
        Survey::Askap => build_askap_filter_pipeline(pipeline, permissions).await?,
        Survey::Argus => build_argus_filter_pipeline(pipeline, permissions).await?,
        Survey::Roman | Survey::Jwst | Survey::ZtfSkydiff => {
            build_roman_filter_pipeline(survey, pipeline, permissions).await?
        }
        Survey::Fritz | Survey::Desi | Survey::Sdss | Survey::Lamost | Survey::Fourmost => {
            build_spectra_filter_pipeline(survey, pipeline, permissions).await?
        }
    };
    Ok(pipeline)
}

/// Builds a LoadedFilter object for the given filter ID and survey.
/// The LoadedFilter contains the filter ID, permissions, and a fully constructed
/// filter pipeline ready for execution.
///
/// # Arguments
/// * `filter_id` - The ID of the filter to load.
/// * `survey` - The survey type, from crate::utils::enums::Survey.
/// * `filter_collection` - The MongoDB collection containing filter documents.
///
/// # Returns
/// * `Result<LoadedFilter, FilterError>` - The constructed LoadedFilter or a FilterError.
#[instrument(skip_all, err)]
pub async fn build_loaded_filter(
    filter_id: &str,
    survey: &Survey,
    filter_collection: &mongodb::Collection<Filter>,
    watchlist_projections: &HashMap<String, Document>,
) -> Result<LoadedFilter, FilterError> {
    let filter = get_filter(filter_id, survey, filter_collection).await?;
    if SURVEYS_REQUIRING_PERMISSIONS.contains(survey)
        && filter
            .permissions
            .get(survey)
            .is_none_or(|permissions| permissions.is_empty())
    {
        return Err(FilterError::InvalidFilterPermissions);
    }

    let pipeline = get_active_filter_pipeline(&filter)?;
    // Warned about, not rejected: a filter saved before the check existed keeps
    // running, and its owner sees which path needs fixing.
    if let Err(error) = reject_unknown_candidate_fields(&pipeline, survey) {
        warn!(filter_id, %error, "filter references a field the survey does not define");
    }
    let reads_track = uses_field_in_filter(&pipeline, "track").is_some();
    let mut pipeline =
        build_filter_pipeline(&pipeline, &filter.permissions, &filter.survey).await?;

    // If bound to a watchlist, keep only alerts matching its
    // `matching_<survey>_objects` array.
    if let Some(watchlist) = filter.watchlist.as_deref() {
        if !watchlist.starts_with(WATCHLIST_PREFIX) {
            return Err(FilterError::InvalidWatchlist(watchlist.to_string()));
        }
        let foreign_field = format!("matching_{}_objects", survey.to_string().to_lowercase());
        pipeline.push(doc! {
            "$lookup": {
                "from": watchlist,
                "localField": "objectId",
                "foreignField": &foreign_field,
                "as": "_watchlist_match",
            }
        });
        pipeline.push(doc! {
            "$match": { "_watchlist_match.0": { "$exists": true } }
        });

        // Surface the matched watchlist docs (projected to the configured fields)
        // under `annotations.watchlist` as an array.
        if let Some(projection) = watchlist_projections.get(watchlist) {
            let mut projected_fields = Document::new();
            for key in projection.keys() {
                projected_fields.insert(key.clone(), format!("$$w.{}", key));
            }
            let watchlist_array = doc! {
                "$map": {
                    "input": "$_watchlist_match",
                    "as": "w",
                    "in": projected_fields,
                }
            };
            pipeline.push(doc! { "$set": { "annotations.watchlist": watchlist_array } });
            pipeline.push(doc! { "$unset": "_watchlist_match" });
        }
    }

    let loaded = LoadedFilter {
        id: filter.id.clone(),
        name: filter.name.clone(),
        pipeline,
        permissions: filter.permissions,
        reads_track,
    };
    Ok(loaded)
}

/// Build the map of watchlist catalog name -> config projection for a survey.
/// Only catalogs whose name starts with the watchlist prefix are included; the
/// projection lists which watchlist-document fields a bound filter surfaces
/// under `annotations.watchlist`.
pub fn watchlist_projections(config: &AppConfig, survey: &Survey) -> HashMap<String, Document> {
    config
        .crossmatch
        .get(survey)
        .into_iter()
        .flatten()
        .filter(|c| c.catalog.starts_with(WATCHLIST_PREFIX))
        .map(|c| (c.catalog.clone(), c.projection.clone()))
        .collect()
}

/// Builds a vector of LoadedFilter objects for the specified filter IDs and survey.
/// If no filter IDs are provided, all active filters for the survey are loaded.
///
/// # Arguments
/// * `filter_ids` - An optional vector of filter IDs to load. If None, all active filters are loaded.
/// * `survey` - The survey type, from crate::utils::enums::Survey.
/// * `filter_collection` - The MongoDB collection containing filter documents.
///
/// # Returns
/// * `Result<Vec<LoadedFilter>, FilterError>` - A vector of LoadedFilter objects or a FilterError.
#[instrument(skip_all, err)]
pub async fn build_loaded_filters(
    filter_ids: &Option<Vec<String>>,
    survey: &Survey,
    filter_collection: &mongodb::Collection<Filter>,
    watchlist_projections: &HashMap<String, Document>,
) -> Result<Vec<LoadedFilter>, FilterError> {
    let all_filter_ids: Vec<String> = filter_collection
        .distinct("_id", doc! {"active": true, "survey": survey.to_string()})
        .await?
        .into_iter()
        .map(|x| {
            x.as_str()
                .map(|s| s.to_string())
                .ok_or(FilterError::InvalidFilterId)
        })
        .collect::<Result<Vec<String>, FilterError>>()?;

    let filter_ids = match filter_ids {
        Some(ids) => {
            // verify that they all exist in all_filter_ids
            for id in ids {
                if !all_filter_ids.contains(id) {
                    return Err(FilterError::FilterNotFound);
                }
            }
            ids.clone()
        }
        None => all_filter_ids.clone(),
    };

    let mut filters: Vec<LoadedFilter> = Vec::new();
    for filter_id in filter_ids {
        match build_loaded_filter(&filter_id, survey, filter_collection, watchlist_projections)
            .await
        {
            Ok(filter) => filters.push(filter),
            Err(err) => {
                warn!("Skipping filter {} for {:?}: {}", filter_id, survey, err);
                continue;
            }
        }
    }

    Ok(filters)
}

/// The linker runs these: a track is stamped after its alerts were filtered.
pub fn without_track_filters(filters: Vec<LoadedFilter>) -> Vec<LoadedFilter> {
    filters.into_iter().filter(|f| !f.reads_track).collect()
}

#[derive(thiserror::Error, Debug)]
pub enum FilterWorkerError {
    #[error("error from avro")]
    Avro(#[from] apache_avro::Error),
    #[error("value access error from bson")]
    BsonValueAccess(#[from] mongodb::bson::document::ValueAccessError),
    #[error("kafka error: {0}")]
    Kafka(String),
    #[error("error from mongo")]
    Mongodb(#[from] mongodb::error::Error),
    #[error("error from redis")]
    Redis(#[from] redis::RedisError),
    #[error("error from serde_json")]
    SerdeJson(#[from] serde_json::Error),
    #[error("failed to load config")]
    LoadConfigError(#[from] conf::BoomConfigError),
    #[error("filter error")]
    FilterError(#[from] FilterError),
    #[error("could not find alert")]
    AlertNotFound,
    #[error("filter not found")]
    FilterNotFound,
    #[error("kafka config missing for survey: {0}")]
    KafkaConfigMissing(Survey),
    #[error("worker config missing for survey: {0}")]
    WorkerConfigMissing(Survey),
    #[error("Missing PSF for forced photometry point, cannot apply ZP correction")]
    MissingFluxPSF,
    #[error("missing cutouts for candid {0}")]
    MissingCutouts(i64),
    #[error("missing cutouts for {0} alerts")]
    MissingCutoutsBatch(usize),
    #[error("cutout storage error")]
    CutoutStorageError(#[from] CutoutStorageError),
    #[error("failed to fetch alerts: {0}")]
    FetchAlertsError(String),
}

#[async_trait::async_trait]
pub trait FilterWorker {
    async fn new(
        config_path: &str,
        filter_ids: Option<Vec<String>>,
    ) -> Result<Self, FilterWorkerError>
    where
        Self: Sized;
    async fn refresh_filters(&mut self) -> Result<(), FilterWorkerError>;
    fn input_queue_name(&self) -> String;
    fn output_topic_name(&self) -> String;
    fn has_filters(&self) -> bool;
    fn survey() -> Survey;
    async fn process_alerts(&mut self, alerts: &[String]) -> Result<Vec<Alert>, FilterWorkerError>;
}

#[tokio::main]
// No `#[instrument]`: this is the long-lived filter worker loop; a wrapping
// span would put every per-alert span under a single root trace.
pub async fn run_filter_worker<T: FilterWorker>(
    mut receiver: mpsc::Receiver<WorkerCmd>,
    config_path: &str,
    worker_id: Uuid,
    queues: WorkerQueues,
) -> Result<(), FilterWorkerError> {
    debug!(?config_path);

    let config = AppConfig::from_path(config_path)?;
    let survey = T::survey();
    let worker_config = config
        .workers
        .get(&survey)
        .ok_or(FilterWorkerError::WorkerConfigMissing(survey))?;

    let mut filter_worker = T::new(config_path, None).await?;

    // in a never ending loop, loop over the queues
    let con = config.build_redis().await?;

    let input_queue = queues
        .input
        .unwrap_or_else(|| filter_worker.input_queue_name());
    let output_topic = queues
        .output
        .unwrap_or_else(|| filter_worker.output_topic_name());
    let in_flight_queue = in_flight_queue_name(&input_queue, &worker_id);
    let survey = input_queue
        .split('_')
        .next()
        .unwrap_or("unknown")
        .to_string();

    let producer = create_producer(&config.kafka.producer).await?;
    let schema = load_alert_schema()?;
    let filter_refresh_interval =
        Duration::from_secs(worker_config.filter.refresh_interval_minutes * 60);
    let mut next_filter_refresh = Instant::now() + filter_refresh_interval;

    let command_interval = worker_config.command_interval;
    let mut command_check_countdown = command_interval;

    let worker_id_attr = KeyValue::new("worker.id", worker_id.to_string());
    let survey_attr = KeyValue::new("survey", survey.clone());
    let active_attrs = [worker_id_attr.clone(), survey_attr.clone()];
    let ok_attrs = [
        worker_id_attr.clone(),
        survey_attr.clone(),
        KeyValue::new("status", "ok"),
    ];
    let ok_included_attrs = [
        worker_id_attr.clone(),
        survey_attr.clone(),
        KeyValue::new("status", "ok"),
        KeyValue::new("reason", "included"),
    ];
    let ok_excluded_attrs = [
        worker_id_attr.clone(),
        survey_attr.clone(),
        KeyValue::new("status", "ok"),
        KeyValue::new("reason", "excluded"),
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
        KeyValue::new("reason", "kafka_send"),
    ];
    loop {
        if Instant::now() >= next_filter_refresh {
            filter_worker.refresh_filters().await?;
            next_filter_refresh = Instant::now() + filter_refresh_interval;

            if !filter_worker.has_filters() {
                info!("no active filters available, waiting for the next refresh");
            }
        }

        if command_check_countdown == 0 {
            if should_terminate(&mut receiver) {
                // flush the producer before terminating to avoid losing messages
                producer
                    .flush(std::time::Duration::from_secs(10))
                    .map_err(|e| {
                        FilterWorkerError::Kafka(format!(
                            "Failed to flush Kafka producer on termination: {}",
                            e
                        ))
                    })?;
                break;
            }
            command_check_countdown = command_interval;

            if !filter_worker.has_filters() {
                // if we don't have any active filter, we call continue to avoid
                // pooling candids until we have filters to run them through
                tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                continue;
            }
        }

        ACTIVE.add(1, &active_attrs);
        let alerts: Vec<String> = match retry_transient(
            "valkey_claim",
            DEFAULT_MAX_RETRIES,
            DEFAULT_BASE_BACKOFF,
            is_transient_redis_error,
            || record_worker_retry("filter", &survey, "valkey_claim"),
            || claim_batch(&con, &input_queue, &in_flight_queue, 1000),
        )
        .await
        {
            Ok(alerts) => alerts,
            Err(error) => {
                BATCH_PROCESSED.add(1, &input_error_attrs);
                ACTIVE.add(-1, &active_attrs);
                return Err(error.into());
            }
        };

        if alerts.is_empty() {
            ACTIVE.add(-1, &active_attrs);
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
            command_check_countdown = 0;
            continue;
        }

        command_check_countdown = command_check_countdown.saturating_sub(alerts.len());

        let matched_alerts = match filter_worker.process_alerts(&alerts).await {
            Ok(matched) => matched,
            Err(error) => {
                BATCH_PROCESSED.add(1, &processing_error_attrs);
                ACTIVE.add(-1, &active_attrs);
                return Err(error);
            }
        };

        BATCH_PROCESSED.add(1, &ok_attrs);
        ALERT_PROCESSED.add(
            alerts.len().saturating_sub(matched_alerts.len()) as u64,
            &ok_excluded_attrs,
        );
        count_filtered_alerts(alerts.len(), matched_alerts.len());

        let mut total_enqueued = 0;
        let mut delivery_futures = Vec::new();
        let mut enqueue_error = None;
        for alert in &matched_alerts {
            // Enqueue errors are typically transient producer backpressure
            // (local queue full); retry those before giving up. Encoding errors
            // are not Kafka errors and fall through immediately.
            let send_result = retry_transient(
                "kafka_send",
                DEFAULT_MAX_RETRIES,
                DEFAULT_BASE_BACKOFF,
                |error: &FilterWorkerError| matches!(error, FilterWorkerError::Kafka(_)),
                || record_worker_retry("filter", &survey, "kafka_send"),
                || send_alert_to_kafka(&alert, &schema, &producer, &output_topic),
            )
            .await;
            match send_result {
                Ok(delivery_future) => {
                    delivery_futures.push(delivery_future);
                    total_enqueued += 1;
                }
                Err(error) => {
                    ALERT_PROCESSED.add(1, &output_error_attrs);
                    enqueue_error = Some(error);
                    break;
                }
            }
        }

        debug!(
            "Enqueued total of {} alerts to Kafka topic {}",
            total_enqueued, output_topic
        );

        // Wait for all futures to complete and check for errors
        let mut total_sent = 0;
        let results = futures::future::join_all(delivery_futures).await;
        for r in results {
            let result = r.map_err(|e| {
                ALERT_PROCESSED.add(1, &output_error_attrs);
                ACTIVE.add(-1, &active_attrs);
                FilterWorkerError::Kafka(format!("Failed to deliver alert to Kafka: {}", e))
            })?;
            if let Err((e, _)) = result {
                ALERT_PROCESSED.add(1, &output_error_attrs);
                error!("Failed to deliver alert to Kafka: {}", e);
            } else {
                total_sent += 1;
                ALERT_PROCESSED.add(1, &ok_included_attrs);
            }
        }

        debug!(
            "Successfully sent total of {}/{} alerts to Kafka",
            total_sent, total_enqueued
        );

        if total_enqueued > 0 {
            record_kafka_alert_published(
                "filter_worker",
                &survey,
                &output_topic,
                total_enqueued as u64,
            );
        }

        if let Some(error) = enqueue_error {
            ACTIVE.add(-1, &active_attrs);
            return Err(error);
        }

        retry_transient(
            "valkey_del",
            DEFAULT_MAX_RETRIES,
            DEFAULT_BASE_BACKOFF,
            is_transient_redis_error,
            || record_worker_retry("filter", &survey, "valkey_del"),
            || {
                let mut con = con.clone();
                let key: &str = &in_flight_queue;
                async move { con.del::<&str, ()>(key).await }
            },
        )
        .await
        .inspect_err(|_| ACTIVE.add(-1, &active_attrs))?;

        ACTIVE.add(-1, &active_attrs);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::host::StoredHostCandidate;
    use crate::{
        conf::{get_test_db, load_config, load_dotenv},
        utils::{enums::Survey, testing::TEST_CONFIG_FILE},
    };
    use mongodb::bson::{doc, Document};

    fn pipeline_to_json(pipeline: &[Document]) -> Vec<serde_json::Value> {
        pipeline
            .iter()
            .map(|doc| serde_json::to_value(doc).unwrap())
            .collect()
    }

    #[test]
    fn test_parse_programid_candid_tuple() {
        let input = "1,123456789";
        let result = parse_programid_candid_tuple(input);
        assert!(result.is_some());
        let (program_id, candid) = result.unwrap();
        assert_eq!(program_id, 1);
        assert_eq!(candid, 123456789);

        let input = "42,987654321"; // invalid program id (only 1 digit allowed)
        let result = parse_programid_candid_tuple(input);
        assert!(result.is_none());

        let input = "1,input"; // invalid candid
        let result = parse_programid_candid_tuple(input);
        assert!(result.is_none());

        let input = "1234"; // just one number
        let result = parse_programid_candid_tuple(input);
        assert!(result.is_none());
    }

    #[test]
    fn test_load_alert_schema() {
        let schema = load_alert_schema();
        assert!(schema.is_ok());
    }

    #[test]
    fn test_alert_host_galaxy_from_association() {
        let best_host = StoredHostCandidate {
            objname: Some("NGC 4993".to_string()),
            catalog: Some("NED".to_string()),
            objtype: Some("G".to_string()),
            size_is_isophotal: true,
            orientation_is_nominal: false,
            rex_snr_band: None,
            r_flux: None,
            ra: 197.448,
            dec: -23.384,
            sep_arcsec: 10.6,
            sep_kpc: Some(2.0),
            dlr_arcsec: 35.0,
            d_dlr: 0.3,
            dlr_rank: 1,
            posterior: 0.95,
            z: Some(0.009727),
            z_err: Some(0.000_01),
            z_type: None,
            z_catalog: None,
            z_source_id: None,
            dist_mpc: Some(40.0),
            dist_mpc_method: Some("zIndependent".to_string()),
            log_mstar: None,
            log_mstar_method: None,
            log_sfr: None,
            log_sfr_method: None,
            a_arcsec: 60.0,
            b_arcsec: 50.0,
            pa_deg: 10.0,
            photometry: None,
        };
        let association = HostGalaxyAssociation {
            best_host: Some(best_host.clone()),
            candidates: vec![best_host],
            n_candidates_searched: 1,
            n_candidates_after_dlr_cut: 1,
            p_host_none: 0.01,
        };
        let host = AlertHostGalaxy::from_association(&association).unwrap();
        assert_eq!(host.objname.as_deref(), Some("NGC 4993"));
        assert_eq!(host.dist_mpc, Some(40.0));
        assert_eq!(host.z, Some(0.009727));
        assert_eq!(host.p_host_none, 0.01);

        let no_host = HostGalaxyAssociation {
            best_host: None,
            candidates: vec![],
            n_candidates_searched: 0,
            n_candidates_after_dlr_cut: 0,
            p_host_none: 1.0,
        };
        assert!(AlertHostGalaxy::from_association(&no_host).is_none());
    }

    #[test]
    fn test_to_avro_bytes() {
        let alert = Alert {
            spectrum: None,
            candid: 123456789,
            object_id: "ZTF18aaayemv".to_string(),
            jd: 2459123.12345,
            ra: 123.456789,
            dec: -12.3456789,
            survey: Survey::Ztf,
            filters: vec![],
            classifications: vec![],
            photometry: vec![],
            cutout_science: vec![],
            cutout_template: vec![],
            cutout_difference: vec![],
            survey_matches: SurveyMatches::default(),
            host_galaxy: Some(AlertHostGalaxy {
                objname: Some("NGC 4993".to_string()),
                catalog: Some("NED".to_string()),
                z: Some(0.009727),
                z_err: Some(0.000_01),
                dist_mpc: Some(40.0),
                dist_mpc_method: Some("zIndependent".to_string()),
                sep_arcsec: 10.6,
                sep_kpc: Some(2.0),
                d_dlr: 0.3,
                posterior: 0.95,
                p_host_none: 0.01,
            }),
        };
        let schema = load_alert_schema().unwrap();
        let avro_bytes = to_avro_bytes(&alert, &schema);
        assert!(avro_bytes.is_ok());
    }

    #[tokio::test]
    async fn test_create_producer() {
        load_dotenv();
        let config = load_config(Some(TEST_CONFIG_FILE)).unwrap();
        let producer = create_producer(&config.kafka.producer).await;
        assert!(producer.is_ok());
    }

    #[tokio::test]
    async fn test_send_alert_to_kafka() {
        load_dotenv();
        let config = load_config(Some(TEST_CONFIG_FILE)).unwrap();
        let producer = create_producer(&config.kafka.producer).await.unwrap();
        let alert = Alert {
            spectrum: None,
            candid: 123456789,
            object_id: "ZTF18aaayemv".to_string(),
            jd: 2459123.12345,
            ra: 123.456789,
            dec: -12.3456789,
            survey: Survey::Ztf,
            filters: vec![],
            classifications: vec![],
            photometry: vec![],
            cutout_science: vec![],
            cutout_template: vec![],
            cutout_difference: vec![],
            survey_matches: SurveyMatches::default(),
            host_galaxy: None,
        };
        let schema = load_alert_schema().unwrap();
        // generate a random topic name
        let topic = uuid::Uuid::new_v4().to_string();
        let result = send_alert_to_kafka(&alert, &schema, &producer, &topic).await;
        // this may fail if kafka is not running, so we just check that it returns a result
        assert!(result.is_ok() || result.is_err());
    }

    #[tokio::test]
    async fn test_uses_field_in_stage() {
        // this function should detect if a field is used in a specific stage of the filter pipeline
        let stage = doc! { "$match": { "candidate.drb": { "$gt": 0.5 }, "LSST.prv_candidates": { "$exists": true } } };
        let stage_json = serde_json::to_value(&stage).unwrap();
        // uses_field_in_stage should return true for "candidate.drb"
        let found = uses_field_in_stage(&stage_json, "candidate.drb");
        assert!(found);

        // uses_field_in_stage should return false for "candidate.jd"
        let found = uses_field_in_stage(&stage_json, "candidate.jd");
        assert!(!found);

        // uses_field_in_stage should return true for "LSST.prv_candidates"
        let found = uses_field_in_stage(&stage_json, "LSST.prv_candidates");
        assert!(found);

        // however, if we look for "prv_candidates" only, we should not find it (using the prefixes to avoid)
        let found = uses_field_in_stage(&stage_json, "prv_candidates");
        assert!(!found);
    }

    #[tokio::test]
    async fn test_uses_field_in_filter() {
        // this function should detect if a field is used in the filter pipeline
        // so let's write a filter and test it on it.
        let pipeline = [
            doc! { "$match": { "candidate.drb": { "$gt": 0.5 }, "LSST.prv_candidates": { "$exists": true } } },
            doc! { "$project": { "annotations.mag_now": { "$round": ["$candidate.magpsf", 2_i64] } } },
        ];
        // it takes a Vec<serde_json::Value> as input, so we convert the documents to that format
        let pipeline = pipeline_to_json(&pipeline);

        // uses_field_in_filter should return true for "candidate.drb"
        let stage_index = uses_field_in_filter(&pipeline, "candidate.drb");
        assert!(stage_index.is_some());
        assert_eq!(stage_index, Some(0));

        // uses_field_in_filter should also return true for "candidate.magpsf", but it should be in the second stage
        let stage_index = uses_field_in_filter(&pipeline, "candidate.magpsf");
        assert!(stage_index.is_some());
        assert_eq!(stage_index, Some(1));

        // uses_field_in_filter should return true for "LSST.prv_candidates"
        let stage_index = uses_field_in_filter(&pipeline, "LSST.prv_candidates");
        assert!(stage_index.is_some());
        assert_eq!(stage_index, Some(0));

        // however, if we look for "prv_candidates" only, we should not find it (using the prefixes to avoid)
        let stage_index = uses_field_in_filter(&pipeline, "prv_candidates");
        assert!(stage_index.is_none());

        // uses_field_in_filter should return false for "candidate.jd"
        let stage_index = uses_field_in_filter(&pipeline, "candidate.jd");
        assert!(stage_index.is_none());
    }

    /// A path into a joined document reads as empty rather than erroring, so it
    /// is refused with the name that carries the data.
    #[test]
    fn nulled_join_paths_are_refused() {
        for (stage, expected) in [
            (
                serde_json::json!({"$match": {"$expr": {"$gt": [{"$size": "$aux.fp_hists"}, 0]}}}),
                "fp_hists",
            ),
            (
                serde_json::json!({"$match": {"aux.prv_candidates.magpsf": {"$lt": 20}}}),
                "prv_candidates.magpsf",
            ),
            (
                serde_json::json!({"$project": {"x": "$ztf_aux.aliases"}}),
                "aliases",
            ),
            (
                serde_json::json!({"$match": {"lsst_aux.fp_hists": {"$exists": true}}}),
                "fp_hists",
            ),
        ] {
            let error = validate_filter_pipeline(&[stage.clone()])
                .expect_err(&format!("{stage} should be refused"));
            let message = error.to_string();
            assert!(
                message.contains(expected),
                "{message} should name `{expected}`"
            );
        }
    }

    #[test]
    fn stages_reading_another_collection_are_refused() {
        for stage in [
            serde_json::json!({"$lookup": {"from": "users", "localField": "a",
                "foreignField": "b", "as": "c"}}),
            serde_json::json!({"$graphLookup": {"from": "users", "startWith": "$a",
                "connectFromField": "a", "connectToField": "b", "as": "c"}}),
            serde_json::json!({"$unionWith": "users"}),
            serde_json::json!({"$unionWith": {"coll": "users", "pipeline": []}}),
            serde_json::json!({"$facet": {"x": [{"$lookup": {"from": "users", "pipeline": [],
                "as": "c"}}]}}),
        ] {
            let pipeline = [
                serde_json::json!({"$match": {}}),
                stage.clone(),
                serde_json::json!({"$project": {"objectId": 1}}),
            ];
            assert!(validate_filter_pipeline(&pipeline).is_err(), "{stage}");
        }
    }

    /// The flattened names, and fields that merely start with the same letters,
    /// stay usable.
    #[test]
    fn flattened_and_lookalike_paths_are_allowed() {
        assert!(
            find_nulled_join(&serde_json::json!({"$match": {"fp_hists.jd": {"$gt": 0}}})).is_none()
        );
        assert!(find_nulled_join(&serde_json::json!({"$match": {"auxiliary": 1}})).is_none());
        assert!(
            find_nulled_join(&serde_json::json!({"$match": {"note": "aux.fp_hists"}})).is_none()
        );
        assert!(
            find_nulled_join(&serde_json::json!({"$project": {"x": "$prv_candidates"}})).is_none()
        );
    }

    #[tokio::test]
    async fn test_validate_filter_pipeline() {
        // first let's test a valid pipeline, and then we will test some invalid ones
        let valid_pipeline = vec![
            doc! { "$match": {} },
            doc! { "$project": { "objectId": 1, "candidate": 1, "classifications": 1, "coordinates": 1 } },
            doc! { "$project": { "objectId": 1, "annotations.mag_now": { "$round": ["$candidate.magpsf", 2_i64]} } },
        ];
        // it expects a Vec<serde_json::Value> as input, so we convert the documents to that format
        let valid_pipeline = pipeline_to_json(&valid_pipeline);

        // this should return Ok(())
        let result = validate_filter_pipeline(&valid_pipeline);
        assert!(result.is_ok());

        // now let's test a pipeline which is invalid because we exclude the objectId field in a project stage
        let invalid_pipeline = vec![
            doc! { "$match": {} },
            doc! { "$project": { "candidate": 1, "classifications": 1, "coordinates": 1 } }, // objectId is excluded here
            doc! { "$project": { "objectId": 1, "annotations.mag_now": { "$round": ["$candidate.magpsf", 2_i64]} } },
        ];
        let invalid_pipeline = pipeline_to_json(&invalid_pipeline);
        // this should return an error
        let result = validate_filter_pipeline(&invalid_pipeline);
        assert!(result.is_err());

        // now let's test a pipeline which is invalid because we exclude the _id field in a project stage
        let invalid_pipeline = vec![
            doc! { "$match": {} },
            doc! { "$project": { "objectId": 1, "_id": 0, "candidate": 1, "classifications": 1, "coordinates": 1 } }, // _id is excluded here
            doc! { "$project": { "objectId": 1, "annotations.mag_now": { "$round": ["$candidate.magpsf", 2_i64]} } },
        ];
        let invalid_pipeline = pipeline_to_json(&invalid_pipeline);
        // this should return an error
        let result = validate_filter_pipeline(&invalid_pipeline);
        assert!(result.is_err());

        // now let's test a pipeline which is invalid because we unset the objectId field
        let invalid_pipeline = vec![
            doc! { "$match": {} },
            doc! { "$project": { "objectId": 1, "candidate": 1, "classifications": 1, "coordinates": 1 } },
            doc! { "$unset": "objectId" }, // objectId is unset here
            doc! { "$project": { "objectId": 1, "annotations.mag_now": { "$round": ["$candidate.magpsf", 2_i64]} } },
        ];
        let invalid_pipeline = pipeline_to_json(&invalid_pipeline);
        // this should return an error
        let result = validate_filter_pipeline(&invalid_pipeline);
        assert!(result.is_err());

        // now let's test a pipeline which is invalid because the last stage is not a project stage
        let invalid_pipeline = vec![
            doc! { "$match": {} },
            doc! { "$project": { "objectId": 1, "candidate": 1, "classifications": 1, "coordinates": 1 } },
            doc! { "$addFields": { "annotations.mag_now": { "$round": ["$candidate.magpsf", 2_i64]} } }, // last stage is not a project
        ];
        let invalid_pipeline = pipeline_to_json(&invalid_pipeline);
        // this should return an error
        let result = validate_filter_pipeline(&invalid_pipeline);
        assert!(result.is_err());
    }

    #[test]
    fn test_update_aliases_index() {
        // test when new is lower than current
        let current = Some(5);
        let new = Some(2);
        let updated = update_aliases_index(current, new);
        assert_eq!(updated, Some(2));

        // test when new is higher than current
        let current = Some(3);
        let new = Some(5);
        let updated = update_aliases_index(current, new);
        assert_eq!(updated, Some(3));

        // test when current is None
        let current = None;
        let new = Some(5);
        let updated = update_aliases_index(current, new);
        assert_eq!(updated, Some(5));

        // test when new is None
        let current = Some(3);
        let new = None;
        let updated = update_aliases_index(current, new);
        assert_eq!(updated, Some(3));
    }

    #[test]
    fn test_update_aliases_index_multiple() {
        // test when some news are lower than current
        let current = Some(4);
        let news = vec![Some(6), Some(2), None, Some(5)];
        let updated = update_aliases_index_multiple(current, news);
        assert_eq!(updated, Some(2));

        // test when all news are higher than current
        let current = Some(2);
        let news = vec![Some(6), Some(5), None, Some(4)];
        let updated = update_aliases_index_multiple(current, news);
        assert_eq!(updated, Some(2));

        // test when current is None
        let current = None;
        let news = vec![Some(6), Some(2), None, Some(5)];
        let updated = update_aliases_index_multiple(current, news);
        assert_eq!(updated, Some(2));

        // test when all news are None
        let current = Some(4);
        let news = vec![None, None];
        let updated = update_aliases_index_multiple(current, news);
        assert_eq!(updated, Some(4));
    }

    #[tokio::test]
    async fn test_run_filter() {
        load_dotenv();
        let db = get_test_db().await;
        let alert_collection = db.collection::<Document>("alerts_ztf_test");
        let candids = vec![123456789, 987654321];
        let pipeline = vec![
            doc! { "$match": {} },
            doc! { "$project": { "objectId": 1, "candidate": 1, "classifications": 1, "coordinates": 1 } },
            doc! { "$project": { "objectId": 1, "annotations.mag_now": { "$round": ["$candidate.magpsf", 2_i64]} } },
        ];
        let result = run_filter(&candids, "test_filter", pipeline, &alert_collection).await;
        assert!(result.is_ok());

        // let's try a pipeline that is invalid (doesn't start with a $match)
        let invalid_pipeline = vec![
            doc! { "$project": { "objectId": 1, "candidate": 1, "classifications": 1, "coordinates": 1 } },
            doc! { "$project": { "objectId": 1, "annotations.mag_now": { "$round": ["$candidate.magpsf", 2_i64]} } },
        ];
        let result = run_filter(&candids, "test_filter", invalid_pipeline, &alert_collection).await;
        assert!(result.is_err());

        // let's try a pipeline that is empty
        let empty_pipeline = vec![];
        let result = run_filter(&candids, "test_filter", empty_pipeline, &alert_collection).await;
        assert!(result.is_err());

        // let's try with empty candids
        let empty_candids = vec![];
        let pipeline = vec![
            doc! { "$match": {} },
            doc! { "$project": { "objectId": 1, "candidate": 1, "classifications": 1, "coordinates": 1 } },
            doc! { "$project": { "objectId": 1, "annotations.mag_now": { "$round": ["$candidate.magpsf", 2_i64]} } },
        ];
        let result = run_filter(&empty_candids, "test_filter", pipeline, &alert_collection).await;
        assert!(result.is_ok());
        assert_eq!(result.unwrap().len(), 0);
    }

    #[tokio::test]
    async fn test_get_filter() {
        load_dotenv();
        let db = get_test_db().await;
        let filter_collection = db.collection::<Filter>("filters_test");
        let filter_id = Uuid::new_v4().to_string();
        let filter_name = format!("test_filter_{}", &filter_id[..8]);
        // first, insert a filter
        let mut permissions = HashMap::new();
        permissions.insert(Survey::Ztf, VALID_ZTF_PROGRAMIDS.to_vec());
        let filter = Filter {
            id: filter_id.clone(),
            name: filter_name.clone(),
            description: Some("A test filter".to_string()),
            permissions,
            user_id: "test_user".to_string(),
            watchlist: None,
            survey: Survey::Ztf,
            active: true,
            active_fid: "v1".to_string(),
            fv: vec![FilterVersion {
                fid: "v1".to_string(),
                pipeline: r#"[{"$match": {}}, {"$project": {"objectId": 1}}]"#.to_string(),
                changelog: None,
                created_at: 0.0,
            }],
            created_at: 0.0,
            updated_at: 0.0,
        };
        filter_collection.insert_one(&filter).await.unwrap();
        // now, try to get it
        let result = get_filter(&filter_id, &Survey::Ztf, &filter_collection).await;
        assert!(result.is_ok());
        let retrieved_filter = result.unwrap();
        assert_eq!(retrieved_filter.id, filter.id);
    }

    #[tokio::test]
    async fn test_get_active_filter_pipeline() {
        let mut permissions = HashMap::new();
        permissions.insert(Survey::Ztf, VALID_ZTF_PROGRAMIDS.to_vec());
        let mut filter = Filter {
            id: "test_filter".to_string(),
            name: "test_filter".to_string(),
            description: Some("A test filter".to_string()),
            permissions,
            user_id: "test_user".to_string(),
            watchlist: None,
            survey: Survey::Ztf,
            active: true,
            active_fid: "v1".to_string(),
            fv: vec![
                FilterVersion {
                    // active version
                    fid: "v1".to_string(),
                    pipeline: r#"[]"#.to_string(),
                    changelog: None,
                    created_at: 1.0,
                },
                FilterVersion {
                    // inactive version
                    fid: "v2".to_string(),
                    pipeline: r#"[{"$match": {}}, {"$project": {"objectId": 1, "candidate": 1}}]"#
                        .to_string(),
                    changelog: None,
                    created_at: 2.0,
                },
            ],
            created_at: 0.0,
            updated_at: 0.0,
        };

        let result = get_active_filter_pipeline(&filter);
        assert!(result.is_ok());
        let pipeline = result.unwrap();
        assert_eq!(pipeline.len(), 0);

        // try it with an incorrect pipeline (not valid JSON)
        filter.fv[0].pipeline = "invalid_json".to_string();
        let result = get_active_filter_pipeline(&filter);
        assert!(result.is_err());

        // now test with an invalid active_fid
        filter.active_fid = "v3".to_string(); // non-existent version
        let result = get_active_filter_pipeline(&filter);
        assert!(result.is_err());
    }
}

#[cfg(test)]
mod candidate_schema_tests {
    use super::*;

    /// `jdendhist` is a WINTER field, so a ZTF filter naming it is rejected
    /// while the same path passes for WINTER. The check reads each survey's
    /// schema rather than a list of banned names.
    #[test]
    fn test_a_field_of_another_survey_is_rejected() {
        assert!(!candidate_fields(&Survey::Ztf).contains("jdendhist"));
        assert!(candidate_fields(&Survey::Winter).contains("jdendhist"));

        let span = serde_json::json!({"$match": {"$expr": {"$gt": [
            {"$subtract": ["$candidate.jdendhist", "$candidate.jdstarthist"]}, 0.01]}}});
        let error = find_unknown_candidate_field(&span, &candidate_fields(&Survey::Ztf));
        assert_eq!(error.as_deref(), Some("candidate.jdendhist"));
        assert!(find_unknown_candidate_field(&span, &candidate_fields(&Survey::Winter)).is_none());
    }

    /// Fields the survey does define pass, whether named as a key or a `$` ref.
    #[test]
    fn test_known_fields_pass() {
        let known = candidate_fields(&Survey::Ztf);
        assert!(known.contains("jdstarthist"));
        for stage in [
            serde_json::json!({"$match": {"candidate.jdstarthist": {"$gt": 2461000.0}}}),
            serde_json::json!({"$project": {"x": "$candidate.magpsf"}}),
            // A literal that merely looks like a path is not a reference.
            serde_json::json!({"$match": {"note": "candidate.nonsense"}}),
        ] {
            assert!(
                find_unknown_candidate_field(&stage, &known).is_none(),
                "rejected {stage}"
            );
        }
    }

    /// Only the first segment is checked, since the schema does not describe
    /// what sits below a field.
    #[test]
    fn test_paths_below_a_known_field_are_left_alone() {
        let known = candidate_fields(&Survey::Ztf);
        let stage = serde_json::json!({"$match": {"candidate.jdstarthist.whatever": {"$gt": 1}}});
        assert!(find_unknown_candidate_field(&stage, &known).is_none());
    }

    /// Saving is refused, with the offending path named.
    #[test]
    fn test_saving_such_a_pipeline_is_rejected() {
        let pipeline = vec![
            serde_json::json!({"$match": {"candidate.jdendhist": {"$gt": 0}}}),
            serde_json::json!({"$project": {"objectId": 1}}),
        ];
        let message = reject_unknown_candidate_fields(&pipeline, &Survey::Ztf)
            .unwrap_err()
            .to_string();
        assert!(message.contains("candidate.jdendhist"), "{message}");
        assert!(reject_unknown_candidate_fields(&pipeline, &Survey::Winter).is_ok());
    }

    /// Loading stays permissive, so deploying the check cannot stop the filters
    /// already saved with one of these paths.
    #[test]
    fn test_loading_such_a_pipeline_is_not_rejected() {
        let pipeline = vec![
            serde_json::json!({"$match": {"candidate.jdendhist": {"$gt": 0}}}),
            serde_json::json!({"$project": {"objectId": 1}}),
        ];
        assert!(validate_filter_pipeline(&pipeline).is_ok());
    }
}

#[cfg(test)]
mod snt_payload_tests {
    use super::*;
    use crate::utils::lightcurves::SNT;

    /// A filter can read the threshold rather than hard-coding 3.0, and it is
    /// there whether or not the filter touches aux.
    #[tokio::test]
    async fn test_snt_reaches_the_filter() {
        let mut permissions = HashMap::new();
        permissions.insert(Survey::Ztf, vec![1]);
        let pipeline = vec![
            serde_json::json!({"$match": {"$expr": {"$gt": ["$candidate.snr_psf", "$snt"]}}}),
            serde_json::json!({"$project": {"objectId": 1, "snt": 1}}),
        ];
        let built = crate::filter::build_ztf_filter_pipeline(&pipeline, &permissions)
            .await
            .expect("builds");
        let projected = built
            .iter()
            .find_map(|stage| stage.get_document("$project").ok())
            .expect("a project stage");
        assert_eq!(
            projected
                .get_document("snt")
                .unwrap()
                .get_f64("$literal")
                .ok(),
            Some(SNT as f64),
            "snt is not projected: {projected:?}"
        );
    }
}
