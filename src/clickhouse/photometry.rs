//! Alert photometry rows: one per point, keyed by `(objectId, jd)`.

use super::{client::ClickhouseClient, client::ClickhouseError, schema::Table};
use serde::Serialize;
use std::io;
use std::time::{SystemTime, UNIX_EPOCH};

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
