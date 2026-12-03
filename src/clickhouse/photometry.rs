//! Alert photometry rows: one per point, keyed by `(objectId, jd)`.

use super::{client::ClickhouseClient, client::ClickhouseError, schema::Table};
use serde::Serialize;
use std::time::{SystemTime, UNIX_EPOCH};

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
