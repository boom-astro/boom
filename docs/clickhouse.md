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

Inserts reject unknown keys, so a field in aux without a column fails loudly
(in `loads_a_processed_alerts_points`, for one) rather than being dropped.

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
