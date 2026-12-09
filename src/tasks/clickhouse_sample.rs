//! Copy a random sample of ZTF aux photometry into ClickHouse and compare it
//! with the same objects in MongoDB: storage size, per-object read latency,
//! and one aggregate. See docs/clickhouse.md.
//!
//! The sample lives apart from live data on both sides: `ZTF_alerts_aux_sample`
//! in MongoDB, and the `<clickhouse.database>_sample` database in ClickHouse.

use super::context::TaskContext;
use super::ledger::{MutationTarget, Operation};
use crate::clickhouse::{
    photometry,
    schema::{ensure_tables, ZTF_TABLES},
    ClickhouseClient, ClickhouseError,
};
use futures::TryStreamExt;
use mongodb::{
    bson::{doc, Bson, Document},
    Collection,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use std::time::{Duration, Instant};
use utoipa::ToSchema;

/// Stable identifier for this task type.
pub const TASK_TYPE: &str = "clickhouse_sample";

const AUX_COLLECTION: &str = "ZTF_alerts_aux";
pub const SAMPLE_COLLECTION: &str = "ZTF_alerts_aux_sample";
/// Aux arrays and the ClickHouse table each one is copied to, in `ZTF_TABLES` order.
const ARRAYS: [&str; 3] = ["prv_candidates", "prv_nondetections", "fp_hists"];

/// Highest version, so a sampled point outranks any later copy of it.
const SAMPLE_VERSION: u64 = u64::MAX;

const MAX_SAMPLE_SIZE: u64 = 5_000_000;
const MAX_BATCH_SIZE: usize = 10_000;
/// Objects drawn per `$sample`; below 5% of the collection it reads random
/// documents instead of sorting the whole collection.
const SAMPLE_CHUNK: u64 = 10_000;
const WARMUP_QUERIES: usize = 100;
const AGGREGATE_RUNS: usize = 3;
/// WiredTiger checkpoints every 60 s by default, and `storageSize` counts
/// only what has been checkpointed.
const CHECKPOINT_WAIT: Duration = Duration::from_secs(70);

fn default_sample_size() -> u64 {
    100_000
}

fn default_batch_size() -> usize {
    1_000
}

fn default_latency_queries() -> usize {
    2_000
}

/// What a client may ask for.
#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct ClickhouseSampleParams {
    /// ZTF objects to sample. An existing sample is reused and topped up to
    /// this size, so a rerun measures the same objects.
    #[serde(default = "default_sample_size")]
    pub sample_size: u64,
    /// Drop the existing sample and draw a new one.
    #[serde(default)]
    pub resample: bool,
    /// Objects per ClickHouse insert.
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
    /// Random objects read from each database for the latency comparison; 0 skips it.
    #[serde(default = "default_latency_queries")]
    pub latency_queries: usize,
}

impl ClickhouseSampleParams {
    pub fn validate_params(&self) -> Result<(), String> {
        if self.sample_size == 0 || self.sample_size > MAX_SAMPLE_SIZE {
            return Err(format!(
                "sample_size must be between 1 and {MAX_SAMPLE_SIZE}"
            ));
        }
        if self.batch_size == 0 || self.batch_size > MAX_BATCH_SIZE {
            return Err(format!("batch_size must be between 1 and {MAX_BATCH_SIZE}"));
        }
        Ok(())
    }
}

fn mongo_failed(e: mongodb::error::Error) -> super::TaskError {
    super::TaskError::Failed(e.to_string())
}

fn ch_failed(e: ClickhouseError) -> super::TaskError {
    super::TaskError::Failed(e.to_string())
}

fn canceled(ctx: &TaskContext, phase: &str) -> super::TaskError {
    ctx.warn(format!(
        "canceled during {phase}; rerunning reuses the sample and reloads ClickHouse"
    ));
    super::TaskError::Canceled
}

/// One aux point as a JSON value ClickHouse accepts. Non-finite doubles become
/// null, since JSON has no NaN.
fn bson_to_json(value: &Bson) -> Result<serde_json::Value, String> {
    Ok(match value {
        Bson::Double(f) => serde_json::Number::from_f64(*f)
            .map(serde_json::Value::Number)
            .unwrap_or(serde_json::Value::Null),
        Bson::Int32(i) => (*i).into(),
        Bson::Int64(i) => (*i).into(),
        Bson::Boolean(b) => (*b).into(),
        Bson::String(s) => s.clone().into(),
        Bson::Null => serde_json::Value::Null,
        other => return Err(format!("unsupported BSON type {:?}", other.element_type())),
    })
}

/// One object's points, as JSONEachRow bytes per table.
#[derive(Debug, Default)]
pub struct ObjectRows {
    pub rows: [Vec<u8>; 3],
    pub counts: [u64; 3],
    /// Points left out because a field held a type with no column type.
    pub skipped: u64,
    /// Fields left out for having no column, as `array.field`, with how often.
    pub dropped: BTreeMap<String, u64>,
}

/// Each table's column names, in `ZTF_TABLES` order.
pub type Columns = [HashSet<String>; 3];

pub async fn table_columns(ch: &ClickhouseClient) -> Result<Columns, ClickhouseError> {
    let mut columns = Columns::default();
    for (i, table) in ZTF_TABLES.iter().enumerate() {
        columns[i] = ch
            .query(
                "SELECT name FROM system.columns \
                 WHERE database = {db:String} AND table = {table:String} FORMAT TabSeparated",
                &[("db", ch.database()), ("table", table.name)],
            )
            .await?
            .lines()
            .map(str::to_string)
            .collect();
    }
    Ok(columns)
}

/// With `columns`, fields that have no column are left out and counted in
/// `dropped`; without it, they reach ClickHouse, which rejects the insert.
pub fn rows_for_object(
    aux: &Document,
    version: u64,
    columns: Option<&Columns>,
) -> Result<ObjectRows, String> {
    let object_id = aux
        .get_str("_id")
        .map_err(|_| "aux document without a string _id".to_string())?;
    let mut out = ObjectRows::default();
    for (i, array) in ARRAYS.iter().enumerate() {
        let Ok(points) = aux.get_array(array) else {
            continue;
        };
        'points: for point in points {
            let Bson::Document(point) = point else {
                out.skipped += 1;
                continue;
            };
            let mut row = serde_json::Map::with_capacity(point.len() + 2);
            row.insert("objectId".into(), object_id.into());
            row.insert("_version".into(), version.into());
            for (key, value) in point {
                // ClickHouse computes these; `snr` is `snr_psf` from before #406.
                let key = key.as_str();
                if key == "snr" || ZTF_TABLES[i].is_computed(key) {
                    continue;
                }
                if columns.is_some_and(|columns| !columns[i].contains(key)) {
                    *out.dropped.entry(format!("{array}.{key}")).or_default() += 1;
                    continue;
                }
                match bson_to_json(value) {
                    Ok(v) => {
                        row.insert(key.to_string(), v);
                    }
                    Err(_) => {
                        out.skipped += 1;
                        continue 'points;
                    }
                }
            }
            photometry::write_row(&mut out.rows[i], &row).map_err(|e| e.to_string())?;
            out.counts[i] += 1;
        }
    }
    Ok(out)
}

/// What one or more calls to [`load_objects`] wrote and left out.
#[derive(Debug, Default)]
pub struct Loaded {
    pub rows: [u64; 3],
    pub skipped: u64,
    pub dropped: BTreeMap<String, u64>,
}

impl Loaded {
    pub fn add(&mut self, other: Loaded) {
        for i in 0..3 {
            self.rows[i] += other.rows[i];
        }
        self.skipped += other.skipped;
        for (field, n) in other.dropped {
            *self.dropped.entry(field).or_default() += n;
        }
    }
}

/// Inserts every point of `docs` at `version`; `columns` as in [`rows_for_object`].
pub async fn load_objects(
    ch: &ClickhouseClient,
    docs: &[Document],
    version: u64,
    columns: Option<&Columns>,
) -> Result<Loaded, String> {
    let mut batch: [Vec<u8>; 3] = Default::default();
    let mut loaded = Loaded::default();
    for aux in docs {
        let rows = rows_for_object(aux, version, columns)?;
        for i in 0..3 {
            batch[i].extend_from_slice(&rows.rows[i]);
        }
        loaded.add(Loaded {
            rows: rows.counts,
            skipped: rows.skipped,
            dropped: rows.dropped,
        });
    }
    for (table, rows) in ZTF_TABLES.iter().zip(batch) {
        if !rows.is_empty() {
            ch.insert_json_rows(table.name, rows)
                .await
                .map_err(|e| format!("{}: {e}", table.name))?;
        }
    }
    Ok(loaded)
}

/// Tops the sample collection up to `target` objects drawn at random from aux.
async fn draw_sample(
    ctx: &TaskContext,
    aux: &Collection<Document>,
    sample: &Collection<Document>,
    target: u64,
) -> Result<u64, super::TaskError> {
    let mut have = sample
        .count_documents(doc! {})
        .await
        .map_err(mongo_failed)?;
    let mut stalled = 0;
    while have < target {
        if ctx.is_canceled() {
            return Err(canceled(ctx, "sampling"));
        }
        let pipeline = vec![
            doc! { "$sample": { "size": (target - have).min(SAMPLE_CHUNK) as i64 } },
            doc! { "$project": { "prv_candidates": 1, "prv_nondetections": 1, "fp_hists": 1 } },
            doc! { "$merge": {
                "into": SAMPLE_COLLECTION,
                "on": "_id",
                "whenMatched": "keepExisting",
                "whenNotMatched": "insert",
            } },
        ];
        aux.aggregate(pipeline)
            .allow_disk_use(true)
            .await
            .map_err(mongo_failed)?
            .try_collect::<Vec<_>>()
            .await
            .map_err(mongo_failed)?;
        let now = sample
            .count_documents(doc! {})
            .await
            .map_err(mongo_failed)?;
        // `$sample` can repeat objects; only a collection smaller than the
        // target stops it growing for good.
        stalled = if now == have { stalled + 1 } else { 0 };
        if stalled >= 3 {
            ctx.warn(format!(
                "{AUX_COLLECTION} has only {now} objects; sampling all of them"
            ));
            break;
        }
        have = now;
        ctx.progress(have.min(target), target, "sampling objects")
            .await;
    }
    Ok(have)
}

async fn load_sample(
    ctx: &TaskContext,
    ch: &ClickhouseClient,
    sample: &Collection<Document>,
    total: u64,
    batch_size: usize,
) -> Result<([u64; 3], u64), super::TaskError> {
    let mut counts = [0u64; 3];
    let mut skipped = 0;
    let mut done = 0u64;
    let mut after: Option<Bson> = None;
    loop {
        if ctx.is_canceled() {
            return Err(canceled(ctx, "loading"));
        }
        let filter = match &after {
            Some(id) => doc! { "_id": { "$gt": id.clone() } },
            None => doc! {},
        };
        let docs: Vec<Document> = sample
            .find(filter)
            .sort(doc! { "_id": 1 })
            .limit(batch_size as i64)
            .await
            .map_err(mongo_failed)?
            .try_collect()
            .await
            .map_err(mongo_failed)?;
        let Some(last) = docs.last() else {
            break;
        };
        after = last.get("_id").cloned();
        let batch = load_objects(ch, &docs, SAMPLE_VERSION, None)
            .await
            .map_err(super::TaskError::Failed)?;
        for i in 0..3 {
            counts[i] += batch.rows[i];
        }
        skipped += batch.skipped;
        done += docs.len() as u64;
        ctx.progress(done, total.max(done), "loading ClickHouse")
            .await;
    }
    Ok((counts, skipped))
}

#[derive(Debug, Serialize)]
pub struct Latency {
    pub queries: usize,
    pub p50_ms: f64,
    pub p90_ms: f64,
    pub p99_ms: f64,
    pub mean_ms: f64,
}

pub fn summarize(mut samples: Vec<Duration>) -> Option<Latency> {
    if samples.is_empty() {
        return None;
    }
    samples.sort();
    let ms = |d: Duration| d.as_secs_f64() * 1e3;
    let at = |p: f64| ms(samples[((samples.len() - 1) as f64 * p).round() as usize]);
    Some(Latency {
        queries: samples.len(),
        p50_ms: at(0.50),
        p90_ms: at(0.90),
        p99_ms: at(0.99),
        mean_ms: samples.iter().copied().map(ms).sum::<f64>() / samples.len() as f64,
    })
}

fn point_query(ch: &ClickhouseClient, table: &str) -> String {
    format!(
        "SELECT * FROM {} FINAL WHERE objectId = {{oid:String}} ORDER BY jd \
         FORMAT JSONEachRow SETTINGS asterisk_include_alias_columns = 1",
        ch.qualified(table)
    )
}

/// Reads random sampled objects from both databases, alternating which goes
/// first so neither benefits from the other warming a shared cache.
async fn measure_latency(
    ctx: &TaskContext,
    ch: &ClickhouseClient,
    sample: &Collection<Document>,
    queries: usize,
) -> Result<serde_json::Value, super::TaskError> {
    let ids: Vec<String> = sample
        .aggregate(vec![
            doc! { "$sample": { "size": (queries + WARMUP_QUERIES) as i64 } },
            doc! { "$project": { "_id": 1 } },
        ])
        .await
        .map_err(mongo_failed)?
        .try_collect::<Vec<Document>>()
        .await
        .map_err(mongo_failed)?
        .iter()
        .filter_map(|d| d.get_str("_id").ok().map(str::to_string))
        .collect();
    // A sample smaller than asked for gives up warm-up before measured reads.
    let warmup = ids.len().saturating_sub(queries).min(WARMUP_QUERIES);
    let full_sql: Vec<String> = ZTF_TABLES.iter().map(|t| point_query(ch, t.name)).collect();
    let all_arrays = doc! { "prv_candidates": 1, "prv_nondetections": 1, "fp_hists": 1 };
    let detections_only = doc! { "prv_candidates": 1 };

    let mut mongo_full = Vec::new();
    let mut ch_full = Vec::new();
    let mut mongo_det = Vec::new();
    let mut ch_det = Vec::new();
    for (n, id) in ids.iter().enumerate() {
        if n % 100 == 0 {
            if ctx.is_canceled() {
                return Err(canceled(ctx, "the latency comparison"));
            }
            ctx.progress(n as u64, ids.len() as u64, "measuring latency")
                .await;
        }
        let record = n >= warmup;
        for mongo_first in [n % 2 == 0, n % 2 != 0] {
            if mongo_first {
                let t = Instant::now();
                sample
                    .find_one(doc! { "_id": id })
                    .projection(all_arrays.clone())
                    .await
                    .map_err(mongo_failed)?;
                let full = t.elapsed();
                let t = Instant::now();
                sample
                    .find_one(doc! { "_id": id })
                    .projection(detections_only.clone())
                    .await
                    .map_err(mongo_failed)?;
                if record {
                    mongo_full.push(full);
                    mongo_det.push(t.elapsed());
                }
            } else {
                let params = [("oid", id.as_str())];
                let t = Instant::now();
                futures::future::try_join_all(full_sql.iter().map(|sql| ch.query(sql, &params)))
                    .await
                    .map_err(ch_failed)?;
                let full = t.elapsed();
                let t = Instant::now();
                ch.query(&full_sql[0], &params).await.map_err(ch_failed)?;
                if record {
                    ch_full.push(full);
                    ch_det.push(t.elapsed());
                }
            }
        }
    }
    Ok(serde_json::json!({
        "all_three_arrays": { "mongo": summarize(mongo_full), "clickhouse": summarize(ch_full) },
        "prv_candidates_only": { "mongo": summarize(mongo_det), "clickhouse": summarize(ch_det) },
    }))
}

/// Detections with drb above 0.5, per band, counted by each database. The
/// counts double as a check that both hold the same points.
async fn measure_aggregate(
    ch: &ClickhouseClient,
    sample: &Collection<Document>,
) -> Result<serde_json::Value, super::TaskError> {
    let pipeline = vec![
        doc! { "$unwind": "$prv_candidates" },
        doc! { "$match": { "prv_candidates.drb": { "$gt": 0.5 } } },
        doc! { "$group": { "_id": "$prv_candidates.band", "n": { "$sum": 1 } } },
    ];
    let sql = format!(
        "SELECT band, count() FROM {} FINAL WHERE drb > 0.5 GROUP BY band FORMAT TSV",
        ch.qualified(ZTF_TABLES[0].name)
    );
    let mut mongo_times = Vec::new();
    let mut ch_times = Vec::new();
    let mut mongo_counts = BTreeMap::new();
    let mut ch_counts = BTreeMap::new();
    for _ in 0..AGGREGATE_RUNS {
        let t = Instant::now();
        let groups: Vec<Document> = sample
            .aggregate(pipeline.clone())
            .allow_disk_use(true)
            .await
            .map_err(mongo_failed)?
            .try_collect()
            .await
            .map_err(mongo_failed)?;
        mongo_times.push(t.elapsed());
        mongo_counts = groups
            .iter()
            .map(|g| {
                let band = g.get_str("_id").unwrap_or("?").to_string();
                let n = g
                    .get_i32("n")
                    .map(i64::from)
                    .or_else(|_| g.get_i64("n"))
                    .unwrap_or(-1);
                (band, n)
            })
            .collect();

        let t = Instant::now();
        let body = ch.execute(&sql).await.map_err(ch_failed)?;
        ch_times.push(t.elapsed());
        ch_counts = body
            .lines()
            .filter_map(|l| {
                let (band, n) = l.split_once('\t')?;
                Some((band.to_string(), n.parse::<i64>().ok()?))
            })
            .collect();
    }
    Ok(serde_json::json!({
        "query": "detections with drb > 0.5, counted per band",
        "mongo": summarize(mongo_times),
        "clickhouse": summarize(ch_times),
        "counts_match": mongo_counts == ch_counts,
        "mongo_counts": mongo_counts,
        "clickhouse_counts": ch_counts,
    }))
}

async fn storage_stats(collection: &Collection<Document>) -> Result<Document, super::TaskError> {
    collection
        .aggregate(vec![doc! { "$collStats": { "storageStats": {} } }])
        .await
        .map_err(mongo_failed)?
        .try_next()
        .await
        .map_err(mongo_failed)?
        .and_then(|d| d.get_document("storageStats").ok().cloned())
        .ok_or_else(|| super::TaskError::Failed(format!("no $collStats for {}", collection.name())))
}

fn stat(stats: &Document, key: &str) -> u64 {
    match stats.get(key) {
        Some(Bson::Int32(v)) => *v as u64,
        Some(Bson::Int64(v)) => *v as u64,
        Some(Bson::Double(v)) => *v as u64,
        _ => 0,
    }
}

/// Points per aux array across the sample.
async fn mongo_point_counts(sample: &Collection<Document>) -> Result<[u64; 3], super::TaskError> {
    let mut group = doc! { "_id": Bson::Null };
    for array in ARRAYS {
        group.insert(
            array,
            doc! { "$sum": { "$size": { "$ifNull": [format!("${array}"), []] } } },
        );
    }
    let totals = sample
        .aggregate(vec![doc! { "$group": group }])
        .await
        .map_err(mongo_failed)?
        .try_next()
        .await
        .map_err(mongo_failed)?
        .unwrap_or_default();
    Ok(ARRAYS.map(|a| stat(&totals, a)))
}

#[derive(Debug, Deserialize)]
struct PartsRow {
    table: String,
    rows: u64,
    bytes_on_disk: u64,
    data_compressed_bytes: u64,
    data_uncompressed_bytes: u64,
}

async fn measure_size(
    ch: &ClickhouseClient,
    aux: &Collection<Document>,
    sample: &Collection<Document>,
    loaded: [u64; 3],
) -> Result<serde_json::Value, super::TaskError> {
    let mongo = storage_stats(sample).await?;
    let mongo_bytes = stat(&mongo, "storageSize") + stat(&mongo, "totalIndexSize");
    let objects = stat(&mongo, "count");
    let mongo_points = mongo_point_counts(sample).await?;

    let body = ch
        .query(
            "SELECT table, sum(rows) AS rows, sum(bytes_on_disk) AS bytes_on_disk, \
             sum(data_compressed_bytes) AS data_compressed_bytes, \
             sum(data_uncompressed_bytes) AS data_uncompressed_bytes \
             FROM system.parts WHERE active AND database = {db:String} GROUP BY table \
             FORMAT JSONEachRow SETTINGS output_format_json_quote_64bit_integers = 0",
            &[("db", ch.database())],
        )
        .await
        .map_err(ch_failed)?;
    let parts: Vec<PartsRow> = body
        .lines()
        .filter_map(|l| serde_json::from_str(l).ok())
        .collect();
    let ch_bytes: u64 = parts.iter().map(|p| p.bytes_on_disk).sum();
    let tables: serde_json::Map<String, serde_json::Value> = ZTF_TABLES
        .iter()
        .enumerate()
        .map(|(i, t)| {
            let p = parts.iter().find(|p| p.table == t.name);
            (
                t.name.to_string(),
                serde_json::json!({
                    "mongo_points": mongo_points[i],
                    "loaded_rows": loaded[i],
                    "rows": p.map_or(0, |p| p.rows),
                    "bytes_on_disk": p.map_or(0, |p| p.bytes_on_disk),
                    "compressed_bytes": p.map_or(0, |p| p.data_compressed_bytes),
                    "uncompressed_bytes": p.map_or(0, |p| p.data_uncompressed_bytes),
                }),
            )
        })
        .collect();

    let full = storage_stats(aux).await?;
    let full_objects = stat(&full, "count");
    let scale = |bytes: u64| {
        if objects == 0 {
            0
        } else {
            (bytes as f64 * full_objects as f64 / objects as f64) as u64
        }
    };
    Ok(serde_json::json!({
        "objects": objects,
        "mongo_bytes": mongo_bytes,
        "mongo_storage_bytes": stat(&mongo, "storageSize"),
        "mongo_index_bytes": stat(&mongo, "totalIndexSize"),
        "mongo_uncompressed_bytes": stat(&mongo, "size"),
        "clickhouse_bytes": ch_bytes,
        "ratio_mongo_to_clickhouse": if ch_bytes == 0 { 0.0 } else { mongo_bytes as f64 / ch_bytes as f64 },
        "tables": tables,
        "projected_to_all_objects": {
            "objects": full_objects,
            "mongo_bytes": scale(mongo_bytes),
            "clickhouse_bytes": scale(ch_bytes),
        },
    }))
}

fn sample_clickhouse(ctx: &TaskContext) -> Result<ClickhouseClient, super::TaskError> {
    let mut config = ctx.config().clickhouse.clone();
    config.database = format!("{}_sample", config.database);
    ClickhouseClient::new(&config).map_err(ch_failed)
}

fn mib(bytes: u64) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

pub async fn run(
    ctx: &TaskContext,
    params: ClickhouseSampleParams,
) -> Result<serde_json::Value, super::TaskError> {
    params
        .validate_params()
        .map_err(super::TaskError::InvalidParams)?;
    let ch = sample_clickhouse(ctx)?;
    let db = ctx.db().clone();
    let aux = db.collection::<Document>(AUX_COLLECTION);
    let sample = db.collection::<Document>(SAMPLE_COLLECTION);

    ensure_tables(&ch, &ZTF_TABLES).await.map_err(ch_failed)?;
    if params.resample {
        sample.drop().await.map_err(mongo_failed)?;
    }
    let objects = draw_sample(ctx, &aux, &sample, params.sample_size).await?;
    let sampled_at = Instant::now();
    ctx.info(format!("{objects} objects in {SAMPLE_COLLECTION}"));

    // Reloaded from the Mongo sample every run, so ClickHouse holds exactly it.
    for table in ZTF_TABLES.iter() {
        ch.execute(&format!("TRUNCATE TABLE {}", ch.qualified(table.name)))
            .await
            .map_err(ch_failed)?;
    }
    let (loaded, skipped) = load_sample(ctx, &ch, &sample, objects, params.batch_size).await?;
    if skipped > 0 {
        ctx.warn(format!(
            "{skipped} point(s) skipped: a field held a value with no column type"
        ));
    }
    // Merges every insert's parts, so the size is that of settled data.
    for table in ZTF_TABLES.iter() {
        ch.execute(&format!(
            "OPTIMIZE TABLE {} FINAL",
            ch.qualified(table.name)
        ))
        .await
        .map_err(ch_failed)?;
    }
    for (table, n) in ZTF_TABLES.iter().zip(loaded) {
        ctx.record_mutation(
            MutationTarget {
                database: format!("clickhouse:{}", ch.database()),
                collection: table.name.to_string(),
                catalog: None,
                survey: Some("ztf".to_string()),
            },
            Operation::Ingest,
            doc! { "rows": n as i64, "source": SAMPLE_COLLECTION },
        )
        .await;
    }
    ctx.record_mutation(
        MutationTarget {
            database: db.name().to_string(),
            collection: SAMPLE_COLLECTION.to_string(),
            catalog: None,
            survey: Some("ztf".to_string()),
        },
        Operation::Ingest,
        doc! { "objects": objects as i64, "source": AUX_COLLECTION },
    )
    .await;

    let latency = if params.latency_queries > 0 {
        measure_latency(ctx, &ch, &sample, params.latency_queries).await?
    } else {
        serde_json::Value::Null
    };
    let aggregate = measure_aggregate(&ch, &sample).await?;
    let wait = CHECKPOINT_WAIT.saturating_sub(sampled_at.elapsed());
    if !wait.is_zero() {
        ctx.info(format!(
            "waiting {}s for MongoDB to checkpoint the sample before measuring its size",
            wait.as_secs()
        ));
        tokio::time::sleep(wait).await;
    }
    let size = measure_size(&ch, &aux, &sample, loaded).await?;

    ctx.info(format!(
        "size: MongoDB {:.1} MiB, ClickHouse {:.1} MiB ({:.1}x smaller)",
        mib(size["mongo_bytes"].as_u64().unwrap_or(0)),
        mib(size["clickhouse_bytes"].as_u64().unwrap_or(0)),
        size["ratio_mongo_to_clickhouse"].as_f64().unwrap_or(0.0),
    ));
    if !latency.is_null() {
        let p50 = |db: &str| {
            latency["all_three_arrays"][db]["p50_ms"]
                .as_f64()
                .unwrap_or(0.0)
        };
        ctx.info(format!(
            "one object's light curve, median: MongoDB {:.2} ms, ClickHouse {:.2} ms",
            p50("mongo"),
            p50("clickhouse"),
        ));
    }
    if aggregate["counts_match"] != serde_json::Value::Bool(true) {
        ctx.warn("MongoDB and ClickHouse disagree on the drb > 0.5 detection counts");
    }

    Ok(serde_json::json!({
        "objects": objects,
        "skipped_points": skipped,
        "size": size,
        "latency": latency,
        "aggregate": aggregate,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_bounds() {
        let ok = ClickhouseSampleParams {
            sample_size: 10,
            resample: false,
            batch_size: 10,
            latency_queries: 0,
        };
        assert!(ok.validate_params().is_ok());
        assert!(ClickhouseSampleParams {
            sample_size: 0,
            ..ok.clone()
        }
        .validate_params()
        .is_err());
        assert!(ClickhouseSampleParams {
            batch_size: 0,
            ..ok
        }
        .validate_params()
        .is_err());
    }

    #[test]
    fn rows_carry_object_and_version_and_skip_unsupported_points() {
        let aux = doc! {
            "_id": "ZTF24aaaaaaa",
            "prv_candidates": [
                { "jd": 2460600.5, "magpsf": 19.1, "band": "g", "isdiffpos": true },
                { "jd": 2460601.5, "magpsf": f64::NAN, "band": "r" },
                { "jd": 2460602.5, "extra": { "nested": 1 } },
            ],
            "fp_hists": [ { "jd": 2460603.5, "pid": 7_i64 } ],
        };
        let rows = rows_for_object(&aux, 9, None).unwrap();
        assert_eq!(rows.counts, [2, 0, 1]);
        assert_eq!(rows.skipped, 1);
        let first: serde_json::Value =
            serde_json::from_slice(rows.rows[0].split(|b| *b == b'\n').next().unwrap()).unwrap();
        assert_eq!(first["objectId"], "ZTF24aaaaaaa");
        assert_eq!(first["_version"], 9);
        assert_eq!(first["isdiffpos"], true);
        let second: serde_json::Value =
            serde_json::from_slice(rows.rows[0].split(|b| *b == b'\n').nth(1).unwrap()).unwrap();
        assert!(second["magpsf"].is_null());
    }

    #[test]
    fn fields_without_a_column_are_left_out_and_counted() {
        let aux = doc! {
            "_id": "ZTF24aaaaaaa",
            "prv_candidates": [
                { "jd": 2460600.5, "retired": 12.0 },
                { "jd": 2460601.5, "retired": 8.0 },
            ],
        };
        let mut columns = Columns::default();
        columns[0] = ["objectId", "_version", "jd"].map(String::from).into();
        let rows = rows_for_object(&aux, 9, Some(&columns)).unwrap();
        assert_eq!(rows.counts, [2, 0, 0]);
        assert_eq!(rows.dropped.get("prv_candidates.retired"), Some(&2));
        assert!(!String::from_utf8_lossy(&rows.rows[0]).contains("retired"));
    }

    #[test]
    fn computed_fields_and_legacy_snr_are_left_out() {
        let aux = doc! {
            "_id": "ZTF24aaaaaaa",
            "prv_candidates": [
                { "jd": 2460600.5, "magpsf": 19.1, "psfFlux": 5.0e4, "snr_psf": 9.0, "band": "g" },
            ],
            "fp_hists": [
                { "jd": 2460600.5, "forcediffimflux": 120.0, "magpsf": 19.0, "snr": 12.0 },
            ],
        };
        let rows = rows_for_object(&aux, 9, None).unwrap();
        let first = |i: usize| -> serde_json::Value {
            serde_json::from_slice(rows.rows[i].split(|b| *b == b'\n').next().unwrap()).unwrap()
        };
        let detection = first(0);
        assert_eq!(detection["magpsf"], 19.1);
        for key in ["psfFlux", "snr_psf", "band"] {
            assert!(detection.get(key).is_none(), "{key}");
        }
        let forced = first(2);
        assert_eq!(forced["forcediffimflux"], 120.0);
        for key in ["magpsf", "snr", "snr_psf"] {
            assert!(forced.get(key).is_none(), "{key}");
        }
        assert!(rows.dropped.is_empty());
    }

    #[test]
    fn summarizes_percentiles() {
        let samples = (1..=100).map(Duration::from_millis).collect();
        let s = summarize(samples).unwrap();
        assert_eq!(s.queries, 100);
        assert!((s.p50_ms - 51.0).abs() < 1e-9 || (s.p50_ms - 50.0).abs() < 1e-9);
        assert!((s.p99_ms - 99.0).abs() < 1.01);
        assert!(summarize(Vec::new()).is_none());
    }

    /// Every field of an alert's points, as aux stored them, has a column:
    /// the insert rejects unknown keys.
    #[tokio::test]
    async fn loads_a_processed_alerts_points() {
        use crate::alert::{ZtfObject, ZtfRawAvroAlert};
        use crate::utils::enums::Survey;
        use crate::utils::spatial::Coordinates;
        use crate::utils::testing::{AlertRandomizer, TEST_CONFIG_FILE};

        let (_, object_id, ra, dec, bytes) =
            AlertRandomizer::new_randomized(Survey::Ztf).get().await;
        let value = apache_avro::Reader::new(&bytes[..])
            .unwrap()
            .next()
            .unwrap()
            .unwrap();
        let alert: ZtfRawAvroAlert = apache_avro::from_value(&value).unwrap();
        let (detections, nondetections) = alert
            .prv_candidates
            .unwrap_or_default()
            .into_iter()
            .partition(|p| p.prv_candidate.magpsf.is_some());
        let aux_doc = mongodb::bson::to_document(&ZtfObject {
            object_id: object_id.clone(),
            prv_candidates: detections,
            prv_nondetections: nondetections,
            fp_hists: alert.fp_hists.unwrap_or_default(),
            cross_matches: None,
            host_galaxy: None,
            aliases: None,
            coordinates: Coordinates::new(ra, dec),
            created_at: 0.0,
            updated_at: 0.0,
        })
        .unwrap();

        let config = crate::conf::load_config(Some(TEST_CONFIG_FILE)).unwrap();
        let mut ch_config = config.clickhouse.clone();
        ch_config.database = format!("{}_sample", ch_config.database);
        let ch = ClickhouseClient::new(&ch_config).unwrap();
        ensure_tables(&ch, &ZTF_TABLES).await.unwrap();
        let loaded = load_objects(&ch, std::slice::from_ref(&aux_doc), SAMPLE_VERSION, None)
            .await
            .unwrap();
        let counts = loaded.rows;
        assert_eq!(loaded.skipped, 0);

        for (i, table) in ZTF_TABLES.iter().enumerate() {
            let expected = aux_doc.get_array(ARRAYS[i]).map_or(0, |a| a.len()) as u64;
            assert_eq!(counts[i], expected, "{}", table.name);
            let stored: u64 = ch
                .query(
                    &format!(
                        "SELECT count() FROM {} FINAL WHERE objectId = {{oid:String}}",
                        ch.qualified(table.name)
                    ),
                    &[("oid", object_id.as_str())],
                )
                .await
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            assert_eq!(stored, expected, "{}", table.name);
        }
        assert!(counts[0] > 0);
    }
}
