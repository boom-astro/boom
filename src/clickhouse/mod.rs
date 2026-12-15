//! ClickHouse copy of alert photometry, kept apart from the alert pipeline.
//! See docs/clickhouse.md.

pub mod client;
pub mod schema;

pub use client::{ClickhouseClient, ClickhouseError};
pub use schema::Table;
