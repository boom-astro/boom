# ClickHouse photometry

ClickHouse is to keep a copy of ZTF alert photometry, for reads outside the
alert pipeline. MongoDB stays as it is, the light curve in `ZTF_alerts_aux`
included, and nothing in the pipeline reads ClickHouse.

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
`candid`, `rfid`, `ra` and `dec`. Writers send each f32 as its f64 and every
float without an exponent: ClickHouse 25.8 parses about 1% of shortest f32
decimals, the form serde_json writes, to a neighboring `Float32`, and many
decimals with an exponent to a neighboring `Float32` or `Float64`. The fields
BOOM derives at ingest (`psfFlux`, `psfFluxErr`, `snr_psf`, `apFlux`,
`apFluxErr`, `snr_ap` and `band`, and for forced photometry `magpsf`,
`sigmapsf` and `isdiffpos` too) are `ALIAS` columns: computed on read with the
same formulas as ingest, to within f32 rounding. Writers must leave them out,
since ClickHouse rejects a value for one, and `SELECT *` returns them only with
`asterisk_include_alias_columns = 1`. Naming a computed column works in any
query. Inserts reject unknown keys, so a field without a column fails loudly
rather than being dropped.

`schema::ensure_tables` creates the tables with `IF NOT EXISTS`, so one made
with an older schema keeps it: drop it to pick up changes.

Each table is a `ReplacingMergeTree` ordered by `(objectId, jd)`: rows with the
same object and `jd` collapse to the one with the highest `_version`, at merge
time, so a query that must not double-count reads with `FINAL`:

```sql
SELECT jd, band, magpsf, sigmapsf
FROM boom.ztf_prv_candidates FINAL
WHERE objectId = 'ZTF24aaaaaaa'
ORDER BY jd
```

Every ZTF alert repeats about 30 days of history. The copy of a point from the
earliest alert is the one to keep, because only that one carries `drb`.

## Running it

ClickHouse is off unless `BOOM_CLICKHOUSE__PASSWORD` is set. Set it in `.env`
and start the service:

```sh
docker compose --profile clickhouse up -d clickhouse
```
