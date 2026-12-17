# ClickHouse photometry

ClickHouse keeps a copy of ZTF alert photometry, for reads outside the alert
pipeline. MongoDB is unchanged: the ZTF alert worker writes each alert to
MongoDB as before, the light curve in `ZTF_alerts_aux` included, and only then
hands the alert's points to ClickHouse. Nothing in the pipeline reads
ClickHouse.

| Mongo (`ZTF_alerts_aux`) | ClickHouse table        |
| ------------------------ | ----------------------- |
| `prv_candidates`         | `ztf_prv_candidates`    |
| `prv_nondetections`      | `ztf_prv_nondetections` |
| `fp_hists`               | `ztf_fp_hists`          |

## How alerts get there

ClickHouse gets the points the alert added to aux. Every ZTF alert repeats
about 30 days of history, and `upsert_aux` adds only the points aux does not
have yet; those are the ones sent. When it cannot say which points were new
(a new object, or the fallback update after a concurrent write), all of the
alert's points are sent, and the table collapses the repeats.

Once the alert itself is in MongoDB, the last of its writes, the worker puts
those rows on a queue and moves on to the next alert. A task in the same
worker process takes everything queued, up to 1,000 alerts, and inserts it,
then does the same again with whatever queued up meanwhile. Inserts are
asynchronous on the server, which merges the inserts of every worker into few
parts.

ClickHouse never delays or fails an alert:

- With 1,000 alerts already queued, a new alert's rows are dropped, with a
  warning when dropping starts and the count when the queue drains.
- A failed insert drops its batch, logs the error, and waits before the next
  one: 1 s, doubling to at most 30 s, until an insert succeeds.
- Rows still queued when a worker stops are lost.

Every point is still in aux, so whatever ClickHouse misses can be copied from
there.

ClickHouse is off unless `BOOM_CLICKHOUSE__PASSWORD` is set, and the alert
worker runs as before without it.

## Tables

One row per point, with the point's fields as columns under the names they
have in Mongo, plus `objectId`. The columns are in `src/clickhouse/schema.rs`.

Only the fields the alert carries are stored, at their width in the alert
(`Float32` where it is a float), compressed with ZSTD, after Delta for `pid`,
`candid`, `rfid`, `ra` and `dec`. Rows go through `photometry::write_row`,
which writes each f32 as its f64 and every float without an exponent:
ClickHouse 25.8 parses about 1% of shortest f32 decimals, the form serde_json
writes, to a neighboring `Float32`, and many decimals with an exponent to a
neighboring `Float32` or `Float64`. The fields BOOM derives at ingest
(`psfFlux`, `psfFluxErr`, `snr_psf`, `apFlux`, `apFluxErr`, `snr_ap` and
`band`, and for forced photometry `magpsf`, `sigmapsf` and `isdiffpos` too) are
`ALIAS` columns: computed on read with the same formulas as ingest, to within
f32 rounding. Writers must leave them out, since ClickHouse rejects a value for
one, and `SELECT *` returns them only with `asterisk_include_alias_columns = 1`.
Naming a computed column works in any query. Inserts reject unknown keys, so a
field without a column fails loudly rather than being dropped.

The worker creates the tables with `IF NOT EXISTS`, so one made with an older
schema keeps it: drop it to pick up changes.

Each table is a `ReplacingMergeTree` ordered by `(objectId, jd)`: rows with the
same object and `jd` collapse to the one with the highest `_version`, at merge
time, so a query that must not double-count reads with `FINAL`:

```sql
SELECT jd, band, magpsf, sigmapsf
FROM boom.ztf_prv_candidates FINAL
WHERE objectId = 'ZTF24aaaaaaa'
ORDER BY jd
```

Repeats reach the table when all of an alert's points are sent. The copy of a
point from the earliest alert is the one to keep, because only that one
carries `drb`.

## Backfill

The `clickhouse_backfill` task, run from the admin page, copies every
`ZTF_alerts_aux` object's light curves into ClickHouse: the history from before
the worker wrote there, and whatever it dropped. It walks aux in `_id` order,
`batch_size` objects at a time (500 by default), and reports the last
`objectId` it copied; `start_after` resumes after that one.

It writes at `_version` `u64::MAX`, so aux's copy of a point outranks any the
worker wrote. Running it again, or alongside the worker, is safe: the repeats
collapse. An object it cannot read is skipped and named in the task's log and
result. The task worker needs the same `BOOM_CLICKHOUSE__*` variables as the
scheduler.

## Running it

Set `BOOM_CLICKHOUSE__PASSWORD` in `.env` and start the service:

```sh
docker compose --profile clickhouse up -d clickhouse
```

The ZTF scheduler reaches it at `http://clickhouse:8123` unless
`BOOM_CLICKHOUSE__URL` says otherwise.

## Tests

`tests/config.test.yaml` expects ClickHouse on `localhost:8123` with user
`boom` and password `boomtest`:

```sh
docker run -d --name boom-test-clickhouse -p 8123:8123 \
  -e CLICKHOUSE_USER=boom -e CLICKHOUSE_PASSWORD=boomtest \
  clickhouse/clickhouse-server:25.8
```

Without it, only the tests that read photometry back from ClickHouse fail.
