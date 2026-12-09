//! Alert photometry rows: one per point, keyed by `(objectId, jd)`.

use super::{client::ClickhouseClient, client::ClickhouseError, schema::Table};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::collections::HashMap;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::warn;

#[derive(Serialize)]
struct Row<'a, T> {
    #[serde(rename = "objectId")]
    object_id: &'a str,
    #[serde(rename = "_version")]
    version: u64,
    #[serde(flatten)]
    point: &'a T,
}

/// Falls as processing time rises, so a point's copy from the earliest alert
/// outranks its repeats in later alerts' history.
pub fn version_now() -> u64 {
    let micros = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_micros() as u64);
    u64::MAX - micros
}

pub fn encode_rows<T: Serialize>(
    object_id: &str,
    version: u64,
    points: &[T],
) -> Result<Vec<u8>, serde_json::Error> {
    let mut bytes = Vec::new();
    for point in points {
        serde_json::to_writer(
            &mut bytes,
            &Row {
                object_id,
                version,
                point,
            },
        )?;
        bytes.push(b'\n');
    }
    Ok(bytes)
}

pub async fn insert_points<T: Serialize>(
    ch: &ClickhouseClient,
    table: &Table,
    object_id: &str,
    version: u64,
    points: &[T],
) -> Result<(), ClickhouseError> {
    if points.is_empty() {
        return Ok(());
    }
    let rows = encode_rows(object_id, version, points)?;
    ch.insert_json_rows_batched(table.name, rows).await
}

/// An object's rows in `table`, oldest first, each as a JSON object.
pub async fn object_rows(
    ch: &ClickhouseClient,
    table: &Table,
    object_id: &str,
) -> Result<Vec<serde_json::Value>, ClickhouseError> {
    let body = ch
        .query(
            &format!(
                "SELECT * FROM {} FINAL WHERE objectId = {{oid:String}} ORDER BY jd \
                 FORMAT JSONEachRow SETTINGS output_format_json_quote_64bit_integers = 0",
                ch.qualified(table.name)
            ),
            &[("oid", object_id)],
        )
        .await?;
    Ok(body
        .lines()
        .map(serde_json::from_str)
        .collect::<Result<_, _>>()?)
}

#[derive(Deserialize)]
struct Keyed<T> {
    #[serde(rename = "objectId")]
    object_id: String,
    #[serde(flatten)]
    point: T,
}

/// Several objects' rows in `table` from `min_jd` on, oldest first, keyed by
/// `objectId`, holding only `columns`, or every column when it is empty. A row
/// that does not deserialize as `T` is skipped, and the count logged.
pub async fn objects_points<T: DeserializeOwned>(
    ch: &ClickhouseClient,
    table: &Table,
    columns: &[&str],
    object_ids: &[&str],
    min_jd: Option<f64>,
) -> Result<HashMap<String, Vec<T>>, ClickhouseError> {
    let mut points: HashMap<String, Vec<T>> = HashMap::new();
    if object_ids.is_empty() {
        return Ok(points);
    }
    let oids = array_param(object_ids);
    let min_jd = min_jd.unwrap_or(f64::NEG_INFINITY).to_string();
    let select = if columns.is_empty() {
        "*".to_string()
    } else {
        std::iter::once("objectId")
            .chain(columns.iter().copied())
            .map(|column| format!("`{column}`"))
            .collect::<Vec<_>>()
            .join(", ")
    };
    // `LIMIT 1 BY` keeps each point's newest version, the rows `FINAL` would
    // return, without `FINAL`'s merge of every part the objects span.
    let body = ch
        .query(
            &format!(
                "SELECT {select} FROM {} \
                 WHERE objectId IN {{oids:Array(String)}} AND jd >= {{min_jd:Float64}} \
                 ORDER BY objectId, jd, _version DESC LIMIT 1 BY objectId, jd \
                 FORMAT JSONEachRow SETTINGS output_format_json_quote_64bit_integers = 0",
                ch.qualified(table.name)
            ),
            &[("oids", oids.as_str()), ("min_jd", min_jd.as_str())],
        )
        .await?;
    let mut skipped = 0usize;
    for line in body.lines() {
        match serde_json::from_str::<Keyed<T>>(line) {
            Ok(row) => points.entry(row.object_id).or_default().push(row.point),
            Err(_) => skipped += 1,
        }
    }
    if skipped > 0 {
        warn!(
            table = table.name,
            skipped, "skipped rows that did not deserialize"
        );
    }
    Ok(points)
}

/// A string array in the text form ClickHouse parses query parameters from.
fn array_param(values: &[&str]) -> String {
    let quoted: Vec<String> = values
        .iter()
        .map(|v| format!("'{}'", v.replace('\\', "\\\\").replace('\'', "\\'")))
        .collect();
    format!("[{}]", quoted.join(","))
}
