//! ClickHouse store for alert photometry. See docs/clickhouse.md.

pub mod client;
pub mod photometry;
pub mod schema;

pub use client::{ClickhouseClient, ClickhouseError};
pub use schema::Table;
