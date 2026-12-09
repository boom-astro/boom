#!/usr/bin/env bash

# Script to benchmark BOOM throughput using Docker containers.
# Usage: $0 [--keep-up] [logs_dir]
#   --keep-up     Leave services running after the script finishes
#   logs_dir      Log directory (optional; default: $BOOM_REPO_ROOT/logs/boom_benchmark)

set -euo pipefail

YELLOW="\e[33m"
GREEN="\e[32m"
RED="\e[31m"
END="\e[0m"

# A function that returns the current date and time
current_datetime() {
    TZ=utc date "+%Y-%m-%d %H:%M:%S"
}

if [ -z "${BOOM_REPO_ROOT:-}" ]; then
    echo "Error: BOOM_REPO_ROOT is not set; set BOOM_REPO_ROOT environment variable"
    exit 1
fi

# Paths
TESTS_DIR="$BOOM_REPO_ROOT/tests"
BG_PIDS=()

# Parse args
KEEP_UP=false
POSITIONAL_ARGS=()
while [ "$#" -gt 0 ]; do
    case "$1" in
        --keep-up)
            KEEP_UP=true
            shift
            ;;
        --*)
            echo "Unknown option: $1"
            echo "Usage: $0 [--keep-up] [logs_dir]"
            exit 1
            ;;
        *)
            POSITIONAL_ARGS+=("$1")
            shift
            ;;
    esac
done
if [ ${#POSITIONAL_ARGS[@]} -gt 1 ]; then
    echo "Usage: $0 [--keep-up] [logs_dir]"
    exit 1
fi

COMPOSE_CONFIG=("-f" "$TESTS_DIR/throughput/compose.yaml")

# Select the cutout storage overlay based on BOOM_CUTOUTS_STORAGE__TYPE (default: mongo)
CUTOUTS_TYPE="${BOOM_CUTOUTS_STORAGE__TYPE:-mongo}"
if [ "$CUTOUTS_TYPE" = "s3" ]; then
    COMPOSE_CONFIG+=("-f" "$BOOM_REPO_ROOT/tests/throughput/compose.cutouts-s3.yaml")
else
    COMPOSE_CONFIG+=("-f" "$BOOM_REPO_ROOT/tests/throughput/compose.cutouts-mongo.yaml")
fi

# If BOOM_GPU__ENABLED is true and we're on Linux, add the GPU override to enable CUDA support
PLATFORM=$(uname -s | tr '[:upper:]' '[:lower:]')
if [ "${BOOM_GPU__ENABLED:-false}" = "true" ] && [ "$PLATFORM" = "linux" ]; then
    echo "BOOM_GPU__ENABLED is true and platform is Linux; adding GPU override to Docker Compose configuration (CUDA support)"
    COMPOSE_CONFIG+=("-f" "$TESTS_DIR/throughput/compose.cuda.yaml")
fi

if [ "${EXTERNAL_MONGO:-false}" = "true" ]; then
    COMPOSE_CONFIG+=("-f" "$TESTS_DIR/throughput/compose.external-mongo.yaml")
fi
DB_NAME="${BOOM_DB_NAME:-boom-benchmarking}"

# Further overrides, colon-separated, e.g. to start from prepared databases.
if [ -n "${EXTRA_COMPOSE_FILES:-}" ]; then
    IFS=: read -ra EXTRA <<< "$EXTRA_COMPOSE_FILES"
    for f in "${EXTRA[@]}"; do COMPOSE_CONFIG+=("-f" "$f"); done
fi

# If LOW_STORAGE mode is enabled, use the override to prevent volume mounts
if [ "${LOW_STORAGE:-}" = "true" ]; then
    COMPOSE_CONFIG+=("-f" "$TESTS_DIR/throughput/compose.low-storage.yaml")
fi

# Logs folder is the optional positional argument to the script
LOGS_DIR="${POSITIONAL_ARGS[0]:-$BOOM_REPO_ROOT/logs/boom_benchmark}"

cleanup() {
    trap '' INT TERM # Ignore further signals during cleanup
    echo "$(current_datetime) - Cleaning up background processes"
    if [ ${#BG_PIDS[@]} -gt 0 ]; then
        kill "${BG_PIDS[@]}" 2>/dev/null || true
        wait "${BG_PIDS[@]}" 2>/dev/null || true
    fi
    stop_all_instances
}

trap cleanup EXIT INT TERM

stop_all_instances() {
  if [ "$KEEP_UP" = true ]; then
      echo -e "$(current_datetime) - ${YELLOW}--keep-up flag is set; leaving BOOM services running${END}"
      return
  fi
  echo -e "$(current_datetime) - ${GREEN}Shutting down BOOM services${END}"
  docker compose "${COMPOSE_CONFIG[@]}" down
}

run_mongo_query(){
    local query="$1"
    local as_admin="${2:-false}"
    local auth=""
    if [ "$as_admin" == "true" ] || [ "${EXTERNAL_MONGO:-false}" = "true" ]; then
        auth="/admin?authSource=admin"
    fi
    # The external login stays in the container's environment, off the command line.
    docker compose "${COMPOSE_CONFIG[@]}" exec -T mongo sh -c 'mongosh "${MONGO_BASE_URI:-mongodb://mongoadmin:mongoadminsecret@localhost:27017}$0" --quiet --eval "$1"' "$auth" "$query"
}

# Run a MongoDB count query and return a clean integer string.
mongo_count() {
    local query="$1"
    local raw
    raw=$(run_mongo_query "$query")
    raw=$(printf '%s\n' "$raw" | tail -n 1 | tr -d '\r')
    raw=$(printf '%s' "$raw" | tr -cd '0-9')
    echo "${raw:-0}"
}

# Each collection's latency counters (ops, total micros, histogram);
# io_stats.py takes the difference of two of them.
mongo_latency() {
    run_mongo_query '
const d = db.getSiblingDB("'"$DB_NAME"'");
const out = {};
for (const name of d.getCollectionNames().filter((n) => !'"${EXTERNAL_MONGO:-false}"' || /^(ZTF_|filters)/.test(n))) {
  let s;
  try {
    s = d.getCollection(name).aggregate([{ $collStats: { latencyStats: { histograms: true } } }]).toArray()[0];
  } catch (e) {
    continue;
  }
  if (!s) continue;
  out[name] = {};
  for (const kind of ["reads", "writes", "commands"]) {
    const l = s.latencyStats[kind];
    out[name][kind] = {
      ops: Number(l.ops),
      micros: Number(l.latency),
      histogram: (l.histogram || []).map((b) => [Number(b.micros), Number(b.count)]),
    };
  }
}
print(JSON.stringify(out));' | tail -n 1
}

# Remove any existing containers
docker compose "${COMPOSE_CONFIG[@]}" down

# Spin up BOOM services with Docker Compose
if ! docker compose "${COMPOSE_CONFIG[@]}" up --build -d; then
    echo "$(current_datetime) - ERROR: Failed to start Docker Compose services"
    # Every service, not just mongo-init: whichever one exited is the one whose
    # log says why, and naming a single service hides exactly that.
    docker compose "${COMPOSE_CONFIG[@]}" ps --all || true
    docker compose "${COMPOSE_CONFIG[@]}" logs --no-color || true
    exit 1
fi

# Send the logs to file so we can analyze later
mkdir -p "$LOGS_DIR"
docker compose "${COMPOSE_CONFIG[@]}" logs -f producer > "$LOGS_DIR/producer.log" &
BG_PIDS+=($!)
docker compose "${COMPOSE_CONFIG[@]}" logs -f consumer > "$LOGS_DIR/consumer.log" &
BG_PIDS+=($!)
docker compose "${COMPOSE_CONFIG[@]}" logs -f scheduler > "$LOGS_DIR/scheduler.log" &
BG_PIDS+=($!)
docker compose "${COMPOSE_CONFIG[@]}" logs -f mongo-init > "$LOGS_DIR/mongo-init.log" &
BG_PIDS+=($!)
docker compose "${COMPOSE_CONFIG[@]}" logs -f task-worker > "$LOGS_DIR/task-worker.log" &
BG_PIDS+=($!)
docker compose "${COMPOSE_CONFIG[@]}" logs -f clickhouse-backfill > "$LOGS_DIR/clickhouse-backfill.log" &
BG_PIDS+=($!)
# Also log stats from containers for later analysis
docker compose "${COMPOSE_CONFIG[@]}" stats consumer --format json > "$LOGS_DIR/consumer.stats.log" &
BG_PIDS+=($!)
docker compose "${COMPOSE_CONFIG[@]}" stats scheduler --format json > "$LOGS_DIR/scheduler.stats.log" &
BG_PIDS+=($!)
if [ "$CUTOUTS_TYPE" = "s3" ]; then
    docker compose "${COMPOSE_CONFIG[@]}" stats valkey-cutouts --format json > "$LOGS_DIR/valkey-cutouts.stats.log" &
    BG_PIDS+=($!)
fi

EXPECTED_ALERTS=${EXPECTED_ALERTS:-29142}
N_FILTERS=25
TIMEOUT_SECS=${TIMEOUT_SECS:-300} # 5 minutes default

# -----------------------------
# Wait for the kafka consumer to start expecting messages (when it logs "Consumer received first message, continuing...")
# -----------------------------
echo && echo "$(current_datetime) - Waiting for Kafka consumer to start"
START_TIME=$(date +%s)
while true; do
  docker compose "${COMPOSE_CONFIG[@]}" logs consumer | grep -q "Consumer received first message, continuing..." && break
    MONGO_INIT_CONTAINER_ID=$(docker compose "${COMPOSE_CONFIG[@]}" ps -aq mongo-init | tail -n 1)
    if [ -n "$MONGO_INIT_CONTAINER_ID" ]; then
        MONGO_INIT_EXIT_CODE=$(docker inspect -f '{{.State.ExitCode}}' "$MONGO_INIT_CONTAINER_ID" 2>/dev/null || true)
        if [[ "$MONGO_INIT_EXIT_CODE" =~ ^[0-9]+$ ]] && [ "$MONGO_INIT_EXIT_CODE" -ne 0 ]; then
            echo "$(current_datetime) - ERROR: mongo-init did not complete successfully (exit $MONGO_INIT_EXIT_CODE)"
            stop_all_instances
            exit 1
        fi
    fi

    CURRENT_TIME=$(date +%s)
    ELAPSED_TIME=$((CURRENT_TIME - START_TIME))
    if [ $ELAPSED_TIME -ge $TIMEOUT_SECS ]; then
        echo -e "$(current_datetime) - ${RED} Timeout reached while waiting for Kafka consumer to start${END}"
        stop_all_instances
        exit 1
    fi
    sleep 1
done
END_TIME=$(date +%s)
STARTUP_TIME=$((END_TIME - START_TIME))
echo "$(current_datetime) - Kafka consumer started in $STARTUP_TIME seconds"

# If we are in LOW_STORAGE mode, clean up the downloaded files (producer files are not mounted)
if [ "${LOW_STORAGE:-}" = "true" ]; then
    echo "$(current_datetime) - LOW_STORAGE mode enabled; cleaning up downloaded files to save space"
    rm -rf ./data/alerts/BOOM.NED.json.gz || true
    rm -rf ./data/alerts/boom_throughput.ZTF_alerts_aux.dump.gz || true
fi

# If GPU support is enabled, we wait until we have confirmed that GPU inference is working.
# On some architectures (recent GPUs, mostly) we may have to wait for CUDA to compile
# some kernels and populate the cache before we see successful GPU inference,
# so we wait until we see logs indicating that the ONNX CUDA warmup has completed.
if [ "${BOOM_GPU__ENABLED:-false}" = "true" ] && [ "$PLATFORM" = "linux" ]; then
    echo "$(current_datetime) - GPU support is enabled; waiting for GPUs to be inference-ready"
    START_TIME=$(date +%s)

    check_gpu_ready() {
      ( set +o pipefail; docker compose "${COMPOSE_CONFIG[@]}" logs scheduler | grep -q "Confirmed GPU runtime preconditions, free VRAM guardrail, and GPU inference" )
    }

    while ! check_gpu_ready; do
        CURRENT_TIME=$(date +%s)
        ELAPSED_TIME=$((CURRENT_TIME - START_TIME))
        if [ $ELAPSED_TIME -ge $TIMEOUT_SECS ]; then
            echo "$(current_datetime) - Timeout reached while waiting for GPU inference to be validated"
            exit 1
        fi
        sleep 1
    done
    END_TIME=$(date +%s)
    WARMUP_TIME=$((END_TIME - START_TIME))
    echo "$(current_datetime) - ONNX CUDA warmup completed in $WARMUP_TIME seconds"
fi

# -----------------------------
# Wait for alerts ingestion
# -----------------------------
echo "$(current_datetime) - Waiting for all alerts to be ingested"
# Read/write speeds cover from here to the last filter; see io_stats.py.
IO_START=$(date -u +%s)
mongo_latency > "$LOGS_DIR/mongo_latency_start.json" || echo "WARNING: no MongoDB latency snapshot"
START_TIME=$(date +%s)
# With ACCEPT_SHORT_SECS set, a count that stops growing for that long is all
# that will arrive, as when several consumer processes replay a night.
LAST_COUNT=-1
LAST_CHANGE=$START_TIME
while true; do
    COUNT=$(mongo_count "db.getSiblingDB('$DB_NAME').ZTF_alerts.countDocuments()")
    [ "$COUNT" -ge "$EXPECTED_ALERTS" ] && break
    if [ "$COUNT" -ne "$LAST_COUNT" ]; then
        LAST_COUNT=$COUNT
        LAST_CHANGE=$(date +%s)
    elif [ -n "${ACCEPT_SHORT_SECS:-}" ] && [ $(($(date +%s) - LAST_CHANGE)) -ge "$ACCEPT_SHORT_SECS" ]; then
        echo -e "$(current_datetime) - ${YELLOW}Ingestion stopped at $COUNT of $EXPECTED_ALERTS alerts; continuing with $COUNT${END}"
        EXPECTED_ALERTS=$COUNT
        break
    fi
    CURRENT_TIME=$(date +%s)
    ELAPSED_TIME=$((CURRENT_TIME - START_TIME))
    if [ $ELAPSED_TIME -ge $TIMEOUT_SECS ]; then
        echo -e "$(current_datetime) - ${RED}Timeout reached while waiting for alerts to be ingested${END}"
        stop_all_instances
        exit 1
    fi
    sleep 1
done
END_TIME=$(date +%s)
INGESTION_TIME=$((END_TIME - START_TIME))
echo "$(current_datetime) - All $EXPECTED_ALERTS alerts ingested in $INGESTION_TIME seconds"

# -----------------------------
# Wait for alerts classification
# -----------------------------
echo "$(current_datetime) - Waiting for all alerts to be classified"
START_TIME=$(date +%s)
while [ "$(mongo_count "db.getSiblingDB('$DB_NAME').ZTF_alerts.countDocuments({ classifications: { \$exists: true } })")" -lt "$EXPECTED_ALERTS" ]; do
    CURRENT_TIME=$(date +%s)
    ELAPSED_TIME=$((CURRENT_TIME - START_TIME))
    if [ $ELAPSED_TIME -ge $TIMEOUT_SECS ]; then
        echo -e "$(current_datetime) - ${RED}Timeout reached while waiting for alerts to be classified${END}"
        stop_all_instances
        exit 1
    fi
    sleep 1
done
END_TIME=$(date +%s)
CLASSIFICATION_TIME=$((END_TIME - START_TIME))
echo "$(current_datetime) - All $EXPECTED_ALERTS alerts classified in $CLASSIFICATION_TIME seconds"

# -----------------------------
# Wait for all filters to run on all alerts
# -----------------------------
echo "$(current_datetime) - Waiting for filters to run on all alerts"
START_TIME=$(date +%s)
PASSED_ALERTS=0
while [ $PASSED_ALERTS -lt $EXPECTED_ALERTS ]; do
    PASSED_ALERTS=$(docker compose "${COMPOSE_CONFIG[@]}" logs scheduler | grep "passed filter" | awk -F'/' '{sum += $NF} END {print sum}' || true)
    PASSED_ALERTS=${PASSED_ALERTS:-0}
    PASSED_ALERTS=$((PASSED_ALERTS / N_FILTERS))
    CURRENT_TIME=$(date +%s)
    ELAPSED_TIME=$((CURRENT_TIME - START_TIME))
    if [ $ELAPSED_TIME -ge $TIMEOUT_SECS ]; then
        echo "$(current_datetime) - Timeout reached while waiting for filters to run on all alerts"
        stop_all_instances
        exit 1
    fi
    sleep 1
done
END_TIME=$(date +%s)
FILTERING_TIME=$((END_TIME - START_TIME))
echo "$(current_datetime) - All $EXPECTED_ALERTS alerts filtered in $FILTERING_TIME seconds"
IO_END=$(date -u +%s)
mongo_latency > "$LOGS_DIR/mongo_latency_end.json" || echo "WARNING: no MongoDB latency snapshot"

echo "$(current_datetime) - All alerts ingested, classified, and filtered"
echo "$(current_datetime) - Reading from Kafka output topic"
uv run "$TESTS_DIR/throughput/read-kafka-output.py"

# -----------------------------
# Export MongoDB collection stats to JSON for analysis
# -----------------------------
echo "$(current_datetime) - Collecting MongoDB collection stats"

MONGO_RESULT="$({ run_mongo_query '
const dbName = "'"$DB_NAME"'";
const d = db.getSiblingDB(dbName);
function collectionStats(name) {
	const c = d.getCollection(name);
	const s = c.stats();
  return {
	collection: name,
	count: c.countDocuments(),
	data_size_bytes: s.size,
	storage_size_bytes: s.storageSize,
	total_index_size_bytes: s.totalIndexSize,
	total_size_bytes: s.totalSize
  };
}
const collectionNames = d
	.getCollectionInfos({ type: "collection" })
	.map((info) => info.name)
	// An external database also holds the catalogs, too large to count.
	.filter((n) => !'"${EXTERNAL_MONGO:-false}"' || /^(ZTF_|filters)/.test(n))
	.sort();
// The share of aux that is light curves, to set against ClickHouse below.
const lightCurveTotals = { _id: null, objects: { $sum: 1 }, bson_bytes: { $sum: { $bsonSize: "$$ROOT" } } };
for (const a of ["prv_candidates", "prv_nondetections", "fp_hists"]) {
  lightCurveTotals[a + "_points"] = { $sum: { $size: { $ifNull: ["$" + a, []] } } };
  lightCurveTotals[a + "_bson_bytes"] = { $sum: { $bsonSize: { v: { $ifNull: ["$" + a, []] } } } };
}
const dbStats = d.stats();
const out = {
  generated_at_utc: new Date().toISOString(),
  database: dbName,
  database_totals: {
    data_size_bytes: dbStats.dataSize,
    storage_size_bytes: dbStats.storageSize,
    index_size_bytes: dbStats.indexSize,
    total_size_bytes: dbStats.totalSize
  },
  wiredtiger_cache_bytes: db.serverStatus().wiredTiger.cache["bytes currently in the cache"],
  collections: collectionNames.map(collectionStats),
  aux_light_curves: d.ZTF_alerts_aux.aggregate([{ $group: lightCurveTotals }]).toArray()[0] || null
};
print(JSON.stringify(out));
' "true"; } | tail -n 1)"

if [ -n "$MONGO_RESULT" ]; then
	mkdir -p "$LOGS_DIR"
	if command -v jq >/dev/null 2>&1; then
		printf '%s\n' "$MONGO_RESULT" | jq . > "$LOGS_DIR/collection_stats.json"
	else
		printf '%s\n' "$MONGO_RESULT" > "$LOGS_DIR/collection_stats.json"
	fi
	echo "$(current_datetime) - Wrote collection stats to $LOGS_DIR/collection_stats.json"
fi

echo "$(current_datetime) - Collecting ClickHouse table stats"
run_clickhouse_query() {
    docker compose "${COMPOSE_CONFIG[@]}" exec -T clickhouse \
        clickhouse-client --user boom --password boomthroughput --query "$1"
}
# Merged first, so the sizes are those of settled data.
for table in ztf_prv_candidates ztf_prv_nondetections ztf_fp_hists; do
    run_clickhouse_query "OPTIMIZE TABLE boom.$table FINAL"
done
run_clickhouse_query "
    SELECT table, sum(rows) AS rows, sum(bytes_on_disk) AS bytes_on_disk,
           sum(data_compressed_bytes) AS compressed_bytes,
           sum(data_uncompressed_bytes) AS uncompressed_bytes
    FROM system.parts WHERE database = 'boom' AND active
    GROUP BY table ORDER BY table FORMAT JSON" > "$LOGS_DIR/clickhouse_stats.json"
echo "$(current_datetime) - Wrote ClickHouse table stats to $LOGS_DIR/clickhouse_stats.json"

echo "$(current_datetime) - Collecting read/write speeds"
IO_WINDOW="event_time BETWEEN toDateTime($IO_START) AND toDateTime($IO_END)"
{
    run_clickhouse_query "SYSTEM FLUSH LOGS"
    # Async inserts show 0 rows here; the async insert log below has them.
    run_clickhouse_query "
        SELECT replaceOne(tables[1], 'boom.', '') AS table,
               multiIf(query_kind = 'Insert', 'write',
                       startsWith(query, 'SELECT *'), 'read all columns', 'read') AS kind,
               count() AS queries, round(avg(query_duration_ms)) AS avg_ms,
               quantile(0.5)(query_duration_ms) AS p50_ms,
               quantile(0.9)(query_duration_ms) AS p90_ms,
               quantile(0.99)(query_duration_ms) AS p99_ms,
               sum(result_rows) AS rows,
               round(sum(result_bytes) / 1e6, 1) AS mb,
               round(sum(read_bytes) / 1e6) AS mb_scanned
        FROM system.query_log
        WHERE type = 'QueryFinish' AND query_kind IN ('Insert', 'Select') AND user = 'boom'
          AND length(tables) = 1 AND startsWith(tables[1], 'boom.') AND $IO_WINDOW
        GROUP BY table, kind ORDER BY table, kind FORMAT JSON" > "$LOGS_DIR/clickhouse_queries.json"
    run_clickhouse_query "
        SELECT table, count() AS flushes, sum(rows) AS rows, sum(bytes) AS bytes
        FROM system.asynchronous_insert_log WHERE status = 'Ok' AND $IO_WINDOW
        GROUP BY table FORMAT JSON" > "$LOGS_DIR/clickhouse_async_inserts.json"
    uv run "$TESTS_DIR/throughput/io_stats.py" "$LOGS_DIR" "$((IO_END - IO_START))"
} || echo "WARNING: read/write speeds not collected"

# -----------------------------
# Stop all instances
# -----------------------------
EXIT_CODE=$(docker compose "${COMPOSE_CONFIG[@]}" ps -aq | xargs docker inspect -f '{{.State.ExitCode}}' | grep -v '^0$' || true)
if [ -n "$EXIT_CODE" ]; then
    echo "$(current_datetime) - ERROR: One or more containers exited with a non-zero status"
    stop_all_instances
    exit 1
fi

echo -e "$(current_datetime) - ${GREEN}All tasks completed successfully${END}"
echo && stop_all_instances

exit 0
