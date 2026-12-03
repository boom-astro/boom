# Spectra

FRITZ, DESI, SDSS, LAMOST and FOURMOST (4MOST) are spectroscopic surveys: each
event is one spectrum of one object, in schema 0.1 (`schemas/spectra/0.1`). They run through
the same stages as the photometric surveys, from one shared implementation
(`src/*/spectra.rs`):

| Stage | Queue | Writes |
|---|---|---|
| Kafka consumer | topic `<survey>_spectra` | `<SURVEY>_alerts_packets_queue` |
| alert | `<SURVEY>_alerts_packets_queue` | `<SURVEY>_alerts`, `<SURVEY>_alerts_aux` |
| enrichment | `<SURVEY>_alerts_enrichment_queue` | `properties` on the spectrum |
| filter | `<SURVEY>_alerts_filter_queue` | `<SURVEY>_alerts_results` topic |

```sh
kafka_consumer desi
scheduler desi
```

## Events

The `candidate` record carries the spectrum's metadata and the values its
pipeline measured: `exposure_id`, `release`, `revision`, `pipeline`, `jd`
(mid-exposure, UTC), `ra`, `dec`, `coadd`, `snr`, `rv` and `rv_err` (km/s on the
pipeline's own zero point), `z`, `class`, `good` (the producer's reading of the
native quality flags), `flags`, `gaia_dr3_id`, `fits_url` and `groups`. Follow-up
spectra carry their pixels in `spectrum`; survey spectra carry `fits_url`.

The aux document holds the object's spectra in `spectra`, one entry per
`(exposure_id, pipeline)`, with the matched ZTF and LSST objects in `aliases`
and catalog matches in `cross_matches`. An event with a higher `revision`
replaces the entry, so a reprocessed release updates spectra in place, and a
replay of an older revision changes nothing. `candid` hashes the survey,
exposure, pipeline and revision.

## Properties

Enrichment compares the spectrum with the object's other spectra in the same
survey:

| Property | Meaning |
|---|---|
| `n_spectra` | distinct exposures, this one included |
| `n_epochs` | groups of non-coadd spectra more than 12 hours apart |
| `first_spectrum` | no other spectrum of the object observed earlier |
| `new_epoch` | a non-coadd spectrum more than 12 hours from every other one |
| `rv_delta`, `rv_delta_sig` | the most significant RV change, in km/s, against another epoch from the same pipeline |

RVs are compared only within a pipeline, where the native zero points cancel.
Cross-pipeline comparisons need a calibration and are not computed yet.

## Filters

A filter reads `candidate` and `properties`, the object's `spectra`,
`cross_matches` and `aliases`, and the matched objects' `ZTF.prv_candidates`,
`ZTF.fp_hists`, `LSST.prv_candidates` and `LSST.fp_hists`:

```json
[
  {"$match": {"properties.new_epoch": true, "properties.rv_delta_sig": {"$gt": 5}}},
  {"$match": {"ZTF.prv_candidates.0": {"$exists": true}}},
  {"$project": {"objectId": 1, "annotations.rv_delta": "$properties.rv_delta"}}
]
```

Output packets have empty `photometry` and cutouts, the matched objects'
photometry under `survey_matches`, and the spectrum's `candidate` and
`properties` under `spectrum`.

FRITZ spectra belong to the Fritz groups in `candidate.groups`. A FRITZ filter
must list its groups as `permissions.FRITZ`; it then sees only spectra shared
with one of them, in the events and in `spectra`, and FRITZ properties compare
only spectra visible to every group that can see the current one.

## Producers

`boompy.spectra` publishes the events:

```sh
# Spectra uploaded or edited on Fritz since the last run (FRITZ_TOKEN is a Fritz API token).
uv run python -m boompy.spectra.fritz --state fritz-spectra.json --since 2026-11-01 \
  --bootstrap-servers kafka:9092

# Less often: also follow group shares, unshares and deletions.
uv run python -m boompy.spectra.fritz --state fritz-spectra.json \
  --bootstrap-servers kafka:9092 --reconcile

# A data release imported by boompy.archival_spectra; only new and changed entries.
uv run python -m boompy.spectra.release --manifest archival-spectra/manifest.json \
  --revision 1 --seen release-seen.sqlite --bootstrap-servers kafka:9092

# Public 4MOST visits, from the normalized export the archival RV search reads.
uv run python -m boompy.spectra.fourmost --export visits.csv \
  --revision 1 --seen fourmost-seen.sqlite --bootstrap-servers kafka:9092
```

The Fritz producer publishes spectra that at least one group can see, with
those groups, one day of modifications at a time, and moves its cursor in
`--state` only after Kafka holds every event of the day. A spectrum edited on
Fritz gets a later revision. Sharing a spectrum with a group or removing it
from one leaves its modification time unchanged, so `--reconcile` lists the
spectra of every group the token can read and republishes those whose groups
changed, and those no group can see any more with no groups. The release producer
records what it published in `--seen`; run the next release with a higher
`--revision` so its reprocessed exposures replace the old entries. It sets
`pipeline` to the archive product (`lrs`, `mrs`, `boss`, `apogee`, `exposure`,
...), which fixes the RV method.

The 4MOST producer reads one row per unstacked exposure with its barycentric
RV, and sets `pipeline` to the spectrograph and RV pipeline (`hrs:4GP`). It
refuses an export with any row whose `public` is not 1: ESO serves raw 4MOST
frames, while reduced spectra and RVs reach the public in 4MOST data releases,
and internal releases need Science Team authorization and a permission model
that FOURMOST does not have yet.

Either producer writes `.avro` files with `--output-dir` in place of
`--bootstrap-servers`; `kafka_producer <survey>` replays files from
`data/alerts/<survey>/spectra`.
