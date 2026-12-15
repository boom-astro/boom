//! ClickHouse copy of alert photometry, written after MongoDB and never read by
//! the alert pipeline. See docs/clickhouse.md.

pub mod client;
pub mod photometry;
pub mod schema;
pub mod writer;

pub use client::{ClickhouseClient, ClickhouseError};
pub use schema::Table;
pub use writer::PhotometryWriter;
