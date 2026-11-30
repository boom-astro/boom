use config::Config;
use redis::{aio::MultiplexedConnection, AsyncCommands, FromRedisValue, RedisResult, Script};
use std::{
    fmt,
    sync::{Arc, LazyLock, Mutex},
};
use tokio::sync::mpsc::{error::TryRecvError, Receiver};
use tracing::{info, instrument, warn};
use uuid::Uuid;

// checks if a flag is set to true and, if so, exits the program
pub fn check_exit(flag: Arc<Mutex<bool>>) {
    match flag.try_lock() {
        Ok(x) => {
            if *x {
                std::process::exit(0)
            }
        }
        _ => {}
    }
}

pub fn get_check_command_interval(conf: Config, stream_name: &str) -> i64 {
    let table = conf
        .get_table("workers")
        .expect("worker table not found in config");
    let stream_table = table
        .get(stream_name)
        .expect(format!("stream name {} not found in config", stream_name).as_str())
        .to_owned()
        .into_table()
        .unwrap();
    let check_command_interval = stream_table
        .get("command_interval")
        .expect("command_interval not found in config")
        .to_owned()
        .into_int()
        .unwrap();
    return check_command_interval;
}

#[derive(Clone, Debug)]
pub enum WorkerType {
    Alert,
    Enrichment,
    Filter,
}

impl Copy for WorkerType {}

impl fmt::Display for WorkerType {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let enum_str = match self {
            WorkerType::Alert => "Alert",
            WorkerType::Filter => "Filter",
            WorkerType::Enrichment => "Enrichment",
        };
        write!(f, "{}", enum_str)
    }
}

#[derive(Clone, Debug, Default)]
pub struct WorkerQueues {
    pub input: Option<String>,
    pub output: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum WorkerCmd {
    TERM,
}

impl fmt::Display for WorkerCmd {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        let enum_str = match self {
            WorkerCmd::TERM => "TERM",
        };
        write!(f, "{}", enum_str)
    }
}

#[instrument(skip_all)]
pub fn should_terminate(receiver: &mut Receiver<WorkerCmd>) -> bool {
    match receiver.try_recv() {
        Ok(WorkerCmd::TERM) => {
            info!("received termination command");
            true
        }
        Err(TryRecvError::Disconnected) => {
            warn!("disconnected from worker command sender");
            true
        }
        Err(TryRecvError::Empty) => false,
    }
}

const CLAIM_BATCH: &str = r#"
-- a retry returns what the attempt whose reply was lost claimed
local held = redis.call('LRANGE', KEYS[2], 0, -1)
if #held > 0 then return held end
local items = {}
for i = 1, tonumber(ARGV[1]) do
  local item = redis.call('LMOVE', KEYS[1], KEYS[2], 'RIGHT', 'LEFT')
  if not item then break end
  items[i] = item
end
return items
"#;

static CLAIM_BATCH_SCRIPT: LazyLock<Script> = LazyLock::new(|| Script::new(CLAIM_BATCH));

pub fn in_flight_queue_name(input_queue: &str, worker_id: &Uuid) -> String {
    format!("{input_queue}_in_flight_{worker_id}")
}

pub async fn claim_batch<T: FromRedisValue>(
    con: &MultiplexedConnection,
    input_queue: &str,
    in_flight_queue: &str,
    count: usize,
) -> RedisResult<Vec<T>> {
    let mut con = con.clone();
    CLAIM_BATCH_SCRIPT
        .key(input_queue)
        .key(in_flight_queue)
        .arg(count)
        .invoke_async(&mut con)
        .await
}

pub async fn recover_in_flight_queues(
    con: &mut MultiplexedConnection,
    input_queue: &str,
) -> RedisResult<usize> {
    let mut keys = Vec::new();
    {
        let mut iter: redis::AsyncIter<String> =
            con.scan_match(format!("{input_queue}_in_flight_*")).await?;
        while let Some(key) = iter.next_item().await {
            keys.push(key?);
        }
    }
    let mut recovered = 0;
    for key in keys {
        loop {
            let moved: redis::Value = con.rpoplpush(&key, input_queue).await?;
            if matches!(moved, redis::Value::Nil) {
                break;
            }
            recovered += 1;
        }
    }
    Ok(recovered)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_worker_type_display() {
        assert_eq!(format!("{}", WorkerType::Alert), "Alert");
        assert_eq!(format!("{}", WorkerType::Enrichment), "Enrichment");
        assert_eq!(format!("{}", WorkerType::Filter), "Filter");
    }

    #[test]
    fn test_worker_type_clone_copy() {
        let wt = WorkerType::Enrichment;
        let wt2 = wt; // Copy
        let wt3 = wt.clone(); // Clone
        assert_eq!(format!("{}", wt2), "Enrichment");
        assert_eq!(format!("{}", wt3), "Enrichment");
    }

    #[test]
    fn test_worker_cmd_display() {
        assert_eq!(format!("{}", WorkerCmd::TERM), "TERM");
    }

    #[tokio::test]
    async fn test_should_terminate_on_term_signal() {
        let (tx, mut rx) = tokio::sync::mpsc::channel(1);
        tx.send(WorkerCmd::TERM).await.unwrap();
        assert!(should_terminate(&mut rx));
    }

    #[tokio::test]
    async fn test_should_terminate_empty_channel() {
        let (_tx, mut rx) = tokio::sync::mpsc::channel::<WorkerCmd>(1);
        assert!(!should_terminate(&mut rx));
    }

    #[tokio::test]
    async fn test_should_terminate_disconnected() {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<WorkerCmd>(1);
        drop(tx); // disconnect sender
        assert!(should_terminate(&mut rx));
    }
}
