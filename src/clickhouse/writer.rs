//! Copies alert photometry to ClickHouse in the background. A worker queues an
//! alert's rows once MongoDB holds the alert, and a task inserts them, so a
//! slow, failing or unreachable ClickHouse never delays or fails the alert.
//! Rows it misses are still in aux. See docs/clickhouse.md.

use super::{
    client::{ClickhouseClient, ClickhouseError},
    schema::{ensure_tables, Table},
};
use crate::conf::ClickhouseConfig;
use crate::utils::o11y::logging::{as_error, log_error};
use std::sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};
use tracing::warn;

/// Alerts waiting to be written, per writer. Past this, new alerts' rows are
/// dropped rather than held in memory.
const QUEUE_CAPACITY: usize = 1_000;
/// Alerts per insert, at most.
const MAX_ALERTS_PER_INSERT: usize = 1_000;
/// Longest wait after a failed insert before the next one.
const MAX_BACKOFF: Duration = Duration::from_secs(30);

enum Message {
    /// One alert's JSONEachRow rows for each of the writer's tables, in order.
    Rows(Vec<Vec<u8>>),
    /// Answered once everything queued before it is written or dropped.
    Flush(oneshot::Sender<()>),
}

pub struct PhotometryWriter {
    sender: mpsc::Sender<Message>,
    /// Alerts dropped on a full queue since the last successful insert.
    dropped: Arc<AtomicU64>,
}

impl PhotometryWriter {
    /// Starts a writer for `tables` on the current Tokio runtime, or returns
    /// `None` when ClickHouse is not configured or cannot be set up. ClickHouse
    /// being unreachable is not checked here: it shows up as failed inserts.
    pub fn spawn(config: &ClickhouseConfig, tables: &'static [Table]) -> Option<Self> {
        if !config.is_enabled() {
            return None;
        }
        let client = ClickhouseClient::new(config)
            .inspect_err(as_error!("photometry will not be copied to clickhouse"))
            .ok()?;
        let runtime = tokio::runtime::Handle::try_current()
            .inspect_err(as_error!("no runtime to copy photometry to clickhouse on"))
            .ok()?;
        let (sender, receiver) = mpsc::channel(QUEUE_CAPACITY);
        let dropped = Arc::new(AtomicU64::new(0));
        runtime.spawn(write_batches(client, tables, receiver, dropped.clone()));
        Some(Self { sender, dropped })
    }

    /// Queues one alert's rows, `rows[i]` for `tables[i]`, without waiting.
    /// Drops them when the queue is full.
    pub fn send(&self, rows: Vec<Vec<u8>>) {
        if self.sender.try_send(Message::Rows(rows)).is_err()
            && self.dropped.fetch_add(1, Ordering::Relaxed) == 0
        {
            warn!("clickhouse photometry queue is full; dropping alerts' rows until it drains");
        }
    }

    /// Waits until everything queued so far has been written or dropped.
    pub async fn flush(&self) {
        let (done, wait) = oneshot::channel();
        if self.sender.send(Message::Flush(done)).await.is_ok() {
            let _ = wait.await;
        }
    }
}

/// Inserts whatever has queued up while the previous insert ran, so inserts
/// grow with the alert rate instead of falling behind it.
async fn write_batches(
    client: ClickhouseClient,
    tables: &'static [Table],
    mut receiver: mpsc::Receiver<Message>,
    dropped: Arc<AtomicU64>,
) {
    let mut tables_ready = false;
    let mut backoff = Duration::ZERO;
    while let Some(first) = receiver.recv().await {
        let mut rows = vec![Vec::new(); tables.len()];
        let mut alerts = 0usize;
        let mut flushes = Vec::new();
        let mut next = Some(first);
        while let Some(message) = next {
            match message {
                Message::Rows(alert_rows) => {
                    for (all, one) in rows.iter_mut().zip(alert_rows) {
                        all.extend(one);
                    }
                    alerts += 1;
                }
                Message::Flush(done) => flushes.push(done),
            }
            next = if alerts < MAX_ALERTS_PER_INSERT {
                receiver.try_recv().ok()
            } else {
                None
            };
        }

        if alerts > 0 {
            match write(&client, tables, rows, &mut tables_ready).await {
                Ok(()) => {
                    backoff = Duration::ZERO;
                    let missed = dropped.swap(0, Ordering::Relaxed);
                    if missed > 0 {
                        warn!(
                            missed,
                            "clickhouse photometry queue drained after dropping rows"
                        );
                    }
                }
                Err(error) => {
                    log_error!(error, "dropped the photometry of {} alerts", alerts);
                    tables_ready = false;
                    backoff = (backoff * 2).clamp(Duration::from_secs(1), MAX_BACKOFF);
                }
            }
        }
        for done in flushes {
            let _ = done.send(());
        }
        if !backoff.is_zero() {
            tokio::time::sleep(backoff).await;
        }
    }
}

async fn write(
    client: &ClickhouseClient,
    tables: &[Table],
    rows: Vec<Vec<u8>>,
    tables_ready: &mut bool,
) -> Result<(), ClickhouseError> {
    if !*tables_ready {
        ensure_tables(client, tables).await?;
        *tables_ready = true;
    }
    // Async inserts, so the server merges every worker's inserts into few parts.
    futures::future::try_join_all(
        tables
            .iter()
            .zip(rows)
            .filter(|(_, rows)| !rows.is_empty())
            .map(|(table, rows)| client.insert_json_rows_batched(table.name, rows)),
    )
    .await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::clickhouse::schema::ZTF_TABLES;

    fn unreachable() -> ClickhouseConfig {
        ClickhouseConfig {
            url: "http://127.0.0.1:1".to_string(),
            password: "unused".to_string(),
            ..Default::default()
        }
    }

    fn alert_rows() -> Vec<Vec<u8>> {
        vec![b"{}\n".to_vec(), Vec::new(), Vec::new()]
    }

    #[test]
    fn off_without_a_password() {
        assert!(PhotometryWriter::spawn(&ClickhouseConfig::default(), &ZTF_TABLES).is_none());
    }

    #[tokio::test]
    async fn unreachable_clickhouse_drops_rows_without_blocking() {
        let writer = PhotometryWriter::spawn(&unreachable(), &ZTF_TABLES).unwrap();
        writer.send(alert_rows());
        tokio::time::timeout(Duration::from_secs(10), writer.flush())
            .await
            .expect("a failed insert should not hold up flush");

        // The writer is now backing off, so the queue fills and the rest drop.
        for _ in 0..QUEUE_CAPACITY + 5 {
            writer.send(alert_rows());
        }
        assert_eq!(writer.dropped.load(Ordering::Relaxed), 5);
    }
}
