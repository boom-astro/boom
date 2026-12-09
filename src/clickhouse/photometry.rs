//! Alert photometry rows: one per point, keyed by `(objectId, jd)`.

use super::{client::ClickhouseClient, client::ClickhouseError, schema::Table};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use std::collections::HashMap;
use std::io;
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::warn;

#[derive(Serialize)]
struct Row<'a, T> {
    #[serde(rename = "objectId")]
    object_id: &'a str,
    #[serde(rename = "_version")]
    version: u64,
    #[serde(flatten)]
    point: T,
}

/// Falls as processing time rises, so a point's copy from the earliest alert
/// outranks its repeats in later alerts' history.
pub fn version_now() -> u64 {
    let micros = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_micros() as u64);
    u64::MAX - micros
}

/// Points as JSONEachRow rows. Each point must serialize to stored columns
/// only: ClickHouse rejects values for its computed ones.
pub fn encode_rows<T: Serialize>(
    object_id: &str,
    version: u64,
    points: impl IntoIterator<Item = T>,
) -> Result<Vec<u8>, serde_json::Error> {
    let mut bytes = Vec::new();
    for point in points {
        write_row(
            &mut bytes,
            &Row {
                object_id,
                version,
                point,
            },
        )?;
    }
    Ok(bytes)
}

/// Appends `row` as a JSONEachRow line, with floats ClickHouse parses exactly.
pub fn write_row(bytes: &mut Vec<u8>, row: &impl Serialize) -> Result<(), serde_json::Error> {
    row.serialize(&mut serde_json::Serializer::with_formatter(
        &mut *bytes,
        PositionalFloats,
    ))?;
    bytes.push(b'\n');
    Ok(())
}

/// Writes floats without an exponent, and an f32 as its f64. ClickHouse 25.8
/// parses ~1% of shortest f32 decimals to a neighboring Float32, and many
/// decimals with an exponent to a neighboring Float32 or Float64; it parses
/// every positional f64 decimal of ZTF's values exactly.
struct PositionalFloats;

impl serde_json::ser::Formatter for PositionalFloats {
    fn write_f32<W: ?Sized + io::Write>(&mut self, writer: &mut W, value: f32) -> io::Result<()> {
        // `Display` is the shortest decimal that round-trips, never with an exponent.
        write!(writer, "{}", value as f64)
    }

    fn write_f64<W: ?Sized + io::Write>(&mut self, writer: &mut W, value: f64) -> io::Result<()> {
        write!(writer, "{value}")
    }
}

pub async fn insert_points<T: Serialize>(
    ch: &ClickhouseClient,
    table: &Table,
    object_id: &str,
    version: u64,
    points: impl IntoIterator<Item = T>,
) -> Result<(), ClickhouseError> {
    let rows = encode_rows(object_id, version, points)?;
    if rows.is_empty() {
        return Ok(());
    }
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
                 FORMAT JSONEachRow \
                 SETTINGS output_format_json_quote_64bit_integers = 0, \
                 asterisk_include_alias_columns = 1",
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
///
/// Each object costs a granule of every column read in every part, so callers
/// name the columns they use. Repeats of a point that merges have not collapsed
/// yet are dropped with `LIMIT 1 BY`, keeping the copy `FINAL` would: `FINAL`
/// reads several times more rows, and turns off the `objectId` index.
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
    let body = ch
        .query(
            &format!(
                "SELECT {select} FROM {} \
                 WHERE objectId IN {{oids:Array(String)}} AND jd >= {{min_jd:Float64}} \
                 ORDER BY objectId, jd, _version DESC LIMIT 1 BY objectId, jd \
                 FORMAT JSONEachRow \
                 SETTINGS output_format_json_quote_64bit_integers = 0, \
                 asterisk_include_alias_columns = 1",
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

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Serialize)]
    struct Point {
        magpsf: f32,
    }

    /// ClickHouse 25.8 misparses 19.19242 and 2.90060006591375e-6.
    #[test]
    fn floats_are_written_positionally_as_f64() {
        let points = [Point { magpsf: 19.19242 }, Point { magpsf: 2.9006e-6 }];
        let rows = String::from_utf8(encode_rows("ZTF24aaaaaaa", 1, points).unwrap()).unwrap();
        let rows: Vec<&str> = rows.lines().collect();
        assert!(
            rows[0].ends_with(r#""magpsf":19.192419052124023}"#),
            "{}",
            rows[0]
        );
        assert!(
            rows[1].ends_with(r#""magpsf":0.00000290060006591375}"#),
            "{}",
            rows[1]
        );
    }
}
