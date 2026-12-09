"""Summarizes a throughput run's MongoDB and ClickHouse read/write speeds.

Reads the snapshots `_run.sh` leaves in the logs directory and writes
`io_stats.json` there, printing a table of the same numbers.
"""
# /// script
# requires-python = ">=3.11"
# ///

import json
import os
import sys

logs_dir = sys.argv[1]
window_s = float(sys.argv[2])


def load(name):
    path = os.path.join(logs_dir, name)
    if not os.path.exists(path):
        return None
    with open(path) as f:
        return json.load(f)


def percentile(histogram, q):
    """Upper bound of the latency bucket holding the q-th operation, in ms."""
    total = sum(count for _, count in histogram)
    if total == 0:
        return None
    seen = 0
    for i, (micros, count) in enumerate(histogram):
        seen += count
        if seen >= q * total:
            upper = histogram[i + 1][0] if i + 1 < len(histogram) else micros * 2
            return upper / 1000
    return None


# MongoDB: per-collection latency counters, end minus the start of ingestion.
mongo = []
start, end = load("mongo_latency_start.json") or {}, load("mongo_latency_end.json") or {}
for collection, kinds in sorted(end.items()):
    for kind, e in kinds.items():
        s = start.get(collection, {}).get(kind, {"ops": 0, "micros": 0, "histogram": []})
        ops = e["ops"] - s["ops"]
        if ops <= 0:
            continue
        before = dict(map(tuple, s["histogram"]))
        histogram = sorted(
            (micros, count - before.get(micros, 0)) for micros, count in e["histogram"]
        )
        mongo.append({
            "collection": collection,
            "kind": kind,
            "ops": ops,
            "ops_per_s": round(ops / window_s, 1),
            "avg_ms": round((e["micros"] - s["micros"]) / ops / 1000, 2),
            "p50_ms": percentile(histogram, 0.5),
            "p90_ms": percentile(histogram, 0.9),
            "p99_ms": percentile(histogram, 0.99),
        })

# ClickHouse: query_log for latency and reads; the async insert log for the
# rows writes carry, which query_log records as 0 for an async insert.
clickhouse = []
for row in (load("clickhouse_queries.json") or {}).get("data", []):
    row = {k: (float(v) if isinstance(v, str) and k != "table" and k != "kind" else v)
           for k, v in row.items()}
    row["queries_per_s"] = round(row["queries"] / window_s, 1)
    clickhouse.append(row)
inserts = {r["table"]: r for r in (load("clickhouse_async_inserts.json") or {}).get("data", [])}
for row in clickhouse:
    if row["kind"] == "write" and row["table"] in inserts:
        flushed = inserts[row["table"]]
        row["rows"] = int(flushed["rows"])
        row["mb"] = round(float(flushed["bytes"]) / 1e6, 1)
    row["rows_per_s"] = round(row["rows"] / window_s)
    row["mb_per_s"] = round(row["mb"] / window_s, 1)

out = {"window_seconds": window_s, "mongo": mongo, "clickhouse": clickhouse}
with open(os.path.join(logs_dir, "io_stats.json"), "w") as f:
    json.dump(out, f, indent=2)

print(f"Read/write speeds over the {window_s:.0f} s from ingestion start to the last filter")
print(f"{'MongoDB':<32}{'ops':>9}{'ops/s':>9}{'avg ms':>9}{'p50':>8}{'p90':>8}{'p99':>8}")
for r in mongo:
    print(f"{r['collection'] + ' ' + r['kind']:<32}{r['ops']:>9}{r['ops_per_s']:>9}"
          f"{r['avg_ms']:>9}{r['p50_ms'] or '-':>8}{r['p90_ms'] or '-':>8}{r['p99_ms'] or '-':>8}")
print(f"{'ClickHouse':<32}{'queries':>9}{'rows/s':>9}{'MB/s':>9}{'avg ms':>8}{'p50':>8}{'p90':>8}{'p99':>8}")
for r in clickhouse:
    print(f"{r['table'] + ' ' + r['kind']:<32}{int(r['queries']):>9}{r['rows_per_s']:>9}"
          f"{r['mb_per_s']:>9}{r['avg_ms']:>8.0f}{r['p50_ms']:>8.0f}{r['p90_ms']:>8.0f}{r['p99_ms']:>8.0f}")
