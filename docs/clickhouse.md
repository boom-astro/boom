# ClickHouse photometry

ClickHouse is being evaluated as the store for alert photometry: the
per-point time series that live as arrays in each survey's Mongo aux
collection. The ZTF alert worker writes each alert's points to both. The
enrichment and filter workers read the light curve from ClickHouse; the
simulator, the API and cross-survey matches still read it from
`ZTF_alerts_aux`.

| Mongo (`ZTF_alerts_aux`) | ClickHouse table        |
| ------------------------ | ----------------------- |
| `prv_candidates`         | `ztf_prv_candidates`    |
| `prv_nondetections`      | `ztf_prv_nondetections` |
| `fp_hists`               | `ztf_fp_hists`          |

## Tables

One row per point, with the point's fields as columns under the names they
have in Mongo, plus `objectId`. The columns are in `src/clickhouse/schema.rs`.

Only the fields the alert carries are stored, at their width in the alert
(`Float32` where it is a float), compressed with ZSTD, after Delta for `pid`,
`candid`, `rfid`, `ra` and `dec`. Rows go through `photometry::write_row`,
which writes each f32 as its f64 and every float without an exponent:
ClickHouse 25.8 parses about 1% of shortest f32 decimals, the form serde_json
writes, to a neighboring `Float32`, and many decimals with an exponent to a
neighboring `Float32` or `Float64`. The fields BOOM derives at
ingest (`psfFlux`, `psfFluxErr`, `snr_psf`, `apFlux`, `apFluxErr`, `snr_ap` and
`band`, and for forced photometry `magpsf`, `sigmapsf` and `isdiffpos` too) are
`ALIAS` columns: computed on read with the same formulas as ingest, to within
f32 rounding. Writers must leave them out, since ClickHouse rejects a value for
one, and `SELECT *` returns them only with `asterisk_include_alias_columns = 1`.
Naming a computed column works in any query.

Tables are created with `IF NOT EXISTS`, so one made with an older schema keeps
it: drop it to pick up changes.

Each table is a `ReplacingMergeTree` ordered by `(objectId, jd)`: rows with the
same object and `jd` collapse to the one with the highest `_version`, at merge
time, so a query that must not double-count reads with `FINAL`:

```sql
SELECT jd, band, magpsf, sigmapsf
FROM boom_sample.ztf_prv_candidates FINAL
WHERE objectId = 'ZTF24aaaaaaa'
ORDER BY jd
```

Every ZTF alert repeats about 30 days of history. The copy of a point from the
earliest alert is the one to keep, because only that one carries `drb`.

The workers read many objects at once, and there `FINAL` is the slow part. The
primary index is sparse, so each object costs a granule of every column read,
in every part, whether or not the part holds the object. `FINAL` reads several
times more than that again. `photometry::objects_points` instead drops repeats
with `ORDER BY objectId, jd, _version DESC LIMIT 1 BY objectId, jd`, which
keeps the same copy, and reads only the columns its caller names. Granules are
1024 rows, with `min_compress_block_size = 8192` so that reading one decompresses
little more than that granule. For 750 objects in tables shaped like
production (500k objects, 10 parts), one enrichment read took 0.33 s, against
6.4 s with `SELECT * ... FINAL`. With 8 readers at once, the smaller granules
alone doubled the reads per second.

Inserts reject unknown keys, so a field in aux without a column fails loudly
(in `loads_a_processed_alerts_points`, for one) rather than being dropped.
Copies from aux leave out the computed fields, and `snr`, the name `snr_psf`
had before #406.

## How filters read it

A filter is a Mongo aggregation, so its light curve has to be in Mongo while
it runs. For each batch, the ZTF filter worker:

1. Runs the stages each filter has ahead of its first read of
   `prv_candidates`, `prv_nondetections` or `fp_hists`, to find the alerts
   that get that far. Filters whose stages there are all `$match` share one
   query.
2. Reads those alerts' objects from ClickHouse, only the series some filter
   reads and only from 365 days before the earliest alert.
3. Writes each alert's points from its 365-day window into
   `ZTF_filter_lightcurves`, keyed by candid.
4. Runs the filters, which `$lookup` that collection instead of aux for
   history, then deletes the batch's documents. A TTL index on `created_at`
   removes any left by a worker that died mid-batch.

Output alerts read their full light curve from ClickHouse directly.

## Comparing it with MongoDB

The `clickhouse_sample` task draws a random sample of `ZTF_alerts_aux`
objects and reports how the two databases compare on exactly those objects:

1. Copies the sample's three arrays into `ZTF_alerts_aux_sample` in MongoDB.
   A rerun reuses it; `resample` draws a new one.
2. Loads the same points into the `<clickhouse.database>_sample` database
   (`boom_sample` by default), replacing whatever was there.
3. Reads `latency_queries` random objects from each, alternating which goes
   first, and times one aggregate (detections with `drb > 0.5` per band).
4. Measures storage after waiting out a MongoDB checkpoint.

Neither side touches live data. The result, stored on the run, has:

| Key | What it says |
| --- | --- |
| `size.mongo_bytes` / `size.clickhouse_bytes` | Disk used by the sample on each side; Mongo includes its `_id` index. |
| `size.tables.*` | Points in Mongo against rows in ClickHouse, per array. They should match. |
| `size.projected_to_all_objects` | Both sizes scaled to every object in `ZTF_alerts_aux`. |
| `latency.all_three_arrays` | One object's full light curve: one Mongo `find_one` against three concurrent ClickHouse queries. |
| `latency.prv_candidates_only` | The same for detections alone. |
| `aggregate` | The aggregate's time on each, and whether their counts agree. |

The sample needs to be large enough to mean something: tens of thousands of
objects. A small collection's storage size is dominated by fixed overhead.

### Running it

ClickHouse is off unless `BOOM_CLICKHOUSE__PASSWORD` is set. With it in `.env`,
start the service and point the task worker at it:

```sh
docker compose --profile clickhouse up -d clickhouse
```

The task worker reaches it at `http://clickhouse:8123` unless
`BOOM_CLICKHOUSE__URL` says otherwise. To run the task from a branch against
production data, follow [the task system's
instructions](task-system.md#adding-a-task-type), then submit:

```sh
curl -s -X POST localhost:4000/tasks -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"task_type": "clickhouse_sample", "params": {"sample_size": 100000}}'
```

To remove the sample afterwards: `db.ZTF_alerts_aux_sample.drop()` in MongoDB
and `DROP DATABASE boom_sample` in ClickHouse.

## Tests

`tests/config.test.yaml` expects ClickHouse on `localhost:8123` with user
`boom` and password `boomtest`:

```sh
docker run -d --name boom-test-clickhouse -p 8123:8123 \
  -e CLICKHOUSE_USER=boom -e CLICKHOUSE_PASSWORD=boomtest \
  clickhouse/clickhouse-server:25.8
```
