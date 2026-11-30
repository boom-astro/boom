# Archival spectroscopy

Run the commands from the `boompy/` directory of the BOOM checkout. The
tools prepare files for the [catalog ingest task](catalogs.md). Keep release
metadata, inventories, generated shards, and FITS outside Git.

Use the bulk importer for a complete release ingestion. It reads catalog
tables and DESI exposure metadata and leaves spectral FITS downloads on demand.

```bash
uv run python -m boompy.archival_spectra.import_archival_spectra --all --plan --output archival-spectra
uv run python -m boompy.archival_spectra.import_archival_spectra --all --output archival-spectra
```

The plan reads the DESI release index and lists the bulk inputs. The import
uses LAMOST general and stellar CSVs, SDSS FITS summary tables (including
BOSSNet visits and both APOGEE eras), and the DESI Iron tile-pixel index and
Redrock tables. Each completed partition is checkpointed. Run the same
command again after an interruption to reuse completed partitions and staged
downloads. The completed `manifest.json` lists the gzip JSONL shards and row
counts. Use a new output directory for a new release. Reserve scratch space
for the downloaded metadata and unpacked FITS under `.downloads/`, in
addition to the output shards. Limit concurrent DESI partitions with
`--workers` and limit the run to specific releases with repeatable
`--survey` options. The SDSS scope is BOSS and APOGEE spectroscopy, including
earlier optical releases. Integral-field products such as MaNGA and LVM are
outside this fiber spectroscopy catalog. The SDSS-V BOSS input is the daily
visit summary. Derived epoch and all-epoch coadds are outside the visit index.

Use the footprint importer to build a gzip JSONL observation catalog from
LAMOST DR12 v2.0 (LRS and MRS), SDSS DR20 (legacy optical, BOSS, and APOGEE
visits carried over from DR19), and DESI DR1 (Redrock and Milky Way Survey).
Choose one or more cone centers in ICRS degrees and a radius up to one
degree. For example, these three cones exercise different survey products:

```bash
uv run python -m boompy.archival_spectra.import_archival_spectra \
  --cone 232.2622 0.5424 0.22 \
  --cone 233.456 37.991 0.22 \
  --cone 132.825 11.8 0.22 \
  --output archival-spectra-footprint.jsonl.gz
```

The output has one record per archive product, with deterministic IDs,
BOOM-style sky coordinates, original quality flags, and FITS locators where
supported. The importer reads metadata only. Use the DESI exposure IDs and
coadd links to avoid counting coadds as additional epochs. LAMOST MRS blue
and red arms share an epoch ID. RV values and uncertainties retain the native
pipeline conventions and need quality and zero-point checks before cross-survey
comparisons. Some SDSS reductions have metadata without a FITS locator.

The cone importer fails when a bounded archive query reaches its row limit.

## Search for repeat radial velocities

Scan a completed release manifest after backfill.

```bash
mkdir -p archival-spectra/scratch
uv run python -m boompy.archival_spectra.search_archival_rv \
  --manifest archival-spectra/manifest.json \
  --scratch-dir archival-spectra/scratch \
  --output candidates-v1.jsonl.gz
```

This scans every shard, groups visits by Gaia DR3 ID where available and by
namespaced survey target ID otherwise, and reports the strongest passing pair
per source and pipeline. It filters archive flags and S/N, merges simultaneous
LAMOST arms and same-exposure DESI rows, and uses an MRS coadd only if no usable
exposures from that visit remain. It keeps the FITS locators in the output;
the search never fetches spectral pixels. The default discovery cuts are
30 km/s, five nominal sigma, and S/N 5. The nominal significance includes
conservative per-pipeline error floors and is a ranking statistic, with no
correction for the number of tested pairs. Confirm candidates on the spectra.
By default, comparisons stay within a release and pipeline. Use the optional
calibration workflow below for cross-survey pairs. Use `--footprint` instead of `--manifest` for a
local test, and inspect `--help` for alternate thresholds or survey selection.

### Calibrate cross-pipeline pairs

Fit a calibration to Gaia DR3-matched stars with at least two independent
visits in each pipeline. Use published RV standards where possible via
`--control-ids` (a whitespace-delimited list of Gaia DR3 source IDs).
The fitter splits on Gaia ID, fits the median B-minus-A offset and robust
scatter, and checks residuals on the held-out stars. By default it requires
30 training and 10 holdout controls. Confirm the frame conventions before
fitting. Selecting `survey_native` explicitly retains the archive-native
conventions for an exploratory comparison.

```bash
uv run python -m boompy.archival_spectra.search_archival_rv --manifest archival-spectra/manifest.json \
  --fit-cross-pipeline lamost:dr12-v2.0:mrs:LAMOST_MRS_BR1 sdss:dr20:boss:BOSSNet \
  --rv-frames survey_native survey_native --output mrs-boss-calibration.json
uv run python -m boompy.archival_spectra.search_archival_rv --manifest archival-spectra/manifest.json \
  --cross-pipeline-calibration mrs-boss-calibration.json --output candidates-v1.jsonl.gz
```

A calibration is specific to its two release and pipeline IDs, frame labels,
and minimum S/N. Raw and corrected signed shifts are retained. The score
includes both per-visit uncertainties, the offset uncertainty, and calibration
scatter. Only Gaia DR3-matched visits from different surveys enter this
comparison. The output ranks `same_pipeline` and `cross_pipeline` separately.
Use the exact visit IDs to check whether a cross-pipeline candidate reuses an
extreme visit from a same-pipeline result.

### Include 4MOST visits

Append `--fourmost-visits fourmost-visits.csv` to include a public 4MOST
metadata export. The flag also works on its own. This is a normalized exchange
format for reduced visit RVs; it does not read ESO raw frames or assume a
particular upstream 4PA table schema.

Required CSV fields are `release`, `pipeline`, `spectrograph` (`lrs-a`,
`lrs-b`, or `hrs`), `target_id`, `exposure_id`, `ra`, `dec`,
`mjd_utc_mid`, `exptime_s`, `snr`, `rv_barycentric_km_s`,
`rv_error_km_s`, `quality_ok`, `public`, and `spectrum_url`. A
`gaia_dr3_source_id` is optional. Coordinates are ICRS degrees and identifiers
are strings. Export independent spectra with a single RV per target and
exposure. Set `quality_ok` to `1` for an accepted pipeline result and
`public` to `1` for each row. Supply a public HTTPS locator for the
extracted visit spectrum. Use distinct pipeline labels when extraction or
RV zero-point calibrations differ. LRS-A, LRS-B, and HRS are ranked separately
with provisional discovery floors of 3, 3, and 1 km/s respectively.
The scan preserves exposure duration for phase-smearing checks.

## Publish archival spectroscopy indices

Publish the local spectroscopy inventory as immutable release revisions. The
exporter reads one SQLite snapshot with `object` and `observation` tables and
writes separate BOOM object and visit shards. Objects awaiting a first spectrum
have zero visit counts. Alternate representations share the physical `visit`
key. Visit rows include archive selectors for on-demand FITS access.

```sh
uv run python -m boompy.archival_spectra.export_archival_indices index.sqlite /data/catalogs \
  --revision 1 --gains watchlist-gains.json
uv run python -m boompy.archival_spectra.export_archival_indices index.sqlite /data/catalogs \
  --revision 2 --changed-visits release-delta.jsonl.gz \
  --changed-objects candidate-delta.jsonl --gains watchlist-gains.json
```

The delta visit file supplies normalized observation `_id` keys and the candidate
file supplies `object_id` keys. Use a new increasing revision for each batch.
The exporter publishes both shard families together under
`staged/archival-spectroscopy/r<revision>/` and fails if a selected ID is absent.
BOOM can ingest the visit shards followed by the object shards using the staged
catalog tasks. Only stage public observing metadata and candidate information
intended for access by BOOM users.

### Join a watchlist and diff public releases

The watchlist job reads the same SQLite inventory as the exporter. It accepts
the BOOM seed CSV or JSONL with a string `gaia_dr3_source_id` or a namespaced
inventory `object_id`. Seed zero-spectrum targets into the inventory to stage
their object rows. The job follows exact inventory object IDs and unambiguous
native aliases. Resolve positional candidates upstream before linking them.

```sh
uv run python -m boompy.archival_spectra.diff_spectrum_watchlist index.sqlite targets.jsonl batches/r1 --revision 1
uv run python -m boompy.archival_spectra.export_archival_indices index.sqlite /data/catalogs \
  --revision 1 --watchlist-batch batches/r1
uv run python -m boompy.archival_spectra.diff_spectrum_watchlist next-index.sqlite targets.jsonl batches/r2 \
  --revision 2 --previous-state batches/r1/state.json
uv run python -m boompy.archival_spectra.export_archival_indices next-index.sqlite /data/catalogs \
  --revision 2 --watchlist-batch batches/r2
```

Use the same completed, immutable inventory snapshot for a batch's diff and
export. Keep the state from the last successfully published batch. The first
run and newly added watchlist objects establish a baseline. Previously
unindexed targets remain in the state so a subsequent match can generate an
event. Replay an existing batch with its original revision and take a new
revision for a later snapshot. Keep snapshots cumulative with consistent
identity mappings. A missing previously indexed observation fails the diff,
leaving the earlier state intact.

The batch contains changed observation IDs, changed object IDs, and gains for
the first linked spectrum, first spectrum from another survey, a new physical
visit, or a new usable RV night. Usable RV nights require an independent visit,
S/N ≥ 10, a valid RV error, and the ranker's instrument-specific quality cuts.
Alternate reductions of a physical visit update the index without generating
another visit alert. Newly released old observations count when their IDs and
visits are new to the inventory. The job stages metadata for review and does
not send notifications.

## White-dwarf radial velocities

Build an optional visit supplement from the
[SDSS-V DA properties VAC](https://www.sdss.org/dr19/data_access/value-added-catalogs/?vac_id=10008)
(`SDSSV_DA_df.fits`) and the
[DESI DR1 white-dwarf catalog and auxiliary tables](https://zenodo.org/records/23453342)
(`catalogue`, `exposures`, and `RVs`). Either catalog is optional.

```sh
uv run python -m boompy.archival_spectra.white_dwarf_rv --sdss SDSSV_DA_df.fits \
  --desi DESI_DR1_catalogue_1.0.csv.gz DESI_DR1_exposures_1.0.csv.gz DESI_DR1_RVs_1.0.csv.gz \
  --output white-dwarf-visits.jsonl.gz
```

SDSS uses CORV's individual daily-spectrum velocities and full errors, with
`p_da >= 0.75`. It preserves daily MJD labels at their published precision.
DESI uses a single consistent blue-arm velocity, matching the catalog's
preferred atmospheric model and the exposure and fibre IDs. It filters low
blue-arm S/N, masks, contamination, and significant red-arm disagreement. The
output carries archive locators, exposure duration and the catalog's original
barycentric midpoint when available. DESI's auxiliary RVs are screening
measurements and should be checked on the spectra.

For sources with inadequate catalog RVs, select independent SDSS DR20 BOSS
daily coadds and download their FITS files. Provide a JSONL manifest with one
row per coadd, using the original `_id`, `gaia_dr3_source_id`, `ra`, `dec`,
`mjd`, `snr`, and `spectrum` fields and adding `path` to the local FITS file
(absolute or relative to the manifest). The command checks the FITS identity,
cross-correlates at least three Balmer absorption lines against the highest-S/N
visit, and uses sky lines to veto wavelength-registration failures. The output
contains same-source relative velocities and identifies the reference spectrum.
The reference has zero shift by definition. The method screens for variability
in spectra with useful Balmer absorption and does not resolve blended
components. Relative velocity zero points are kept out of cross-survey fits.

```sh
uv run python -m boompy.archival_spectra.measure_boss_balmer_rv boss-fits.jsonl \
  --output balmer-visits.jsonl.gz --rejected balmer-rejected.jsonl
uv run python -m boompy.archival_spectra.search_archival_rv --manifest archival-spectra/manifest.json \
  --white-dwarf-visits white-dwarf-visits.jsonl.gz --white-dwarf-visits balmer-visits.jsonl.gz \
  --min-snr 10 --min-baseline-days 0.5 --output wd-candidates.jsonl.gz
```

The supplements can also be ranked without a bulk manifest. Compare detections
by source and observation before reviewing them. Catalog and direct
measurements from the same spectra can validate the measurement method but
share observing epochs. Daily coadds can smear velocity variability within
a night.

### Check individual BOSS exposures for shortlisted sources

Run the exposure check on a curated BOSS manifest or restrict it to Gaia IDs in
a first-stage ranked file. Each manifest entry has the same observation ID,
Gaia ID, spectrum URL and local path as the nightly measurement command.
Download the **full** daily FITS, which contains the individual
`MJD_EXP_*` tables.

```sh
uv run python -m boompy.archival_spectra.check_boss_exposures boss-full-fits.jsonl \
  --candidates wd-candidates.jsonl.gz --output exposure-review.jsonl
```

The check deduplicates physical exposures, keeps the shutter intervals from the
FITS headers and uses the highest-S/N individual exposure as the source's
relative RV reference. It uses the existing Balmer fitting and sky-line
registration check. By default it tests exposure pairs separated by at least
0.5 days with Balmer-window S/N ≥ 10, a shift ≥ 30 km/s and a nominal score
≥ 5 sigma. Use `--min-baseline-days 0` to include within-night pairs. Use
`--blue-only` for a separate sensitivity check excluding H-alpha.

A flagged pair must have at least three Balmer lines in common. Their signed
pairwise shifts must agree in direction and span at most 90 km/s. A source
passes if at least one flagged pair survives this veto. The review report
includes a status, counts and reasons for vetoes, the strongest nominal and
passing pairs, per-exposure line shifts and rejected fits. Scores are nominal
and do not account for the number of pairs tested. Use this stage to prioritize
spectral review, especially for sources with blended, magnetic or emitting
lines.

The exposure check also tries each eligible individual exposure as the
reference. `reference_sensitive` is true when at least one scorable reference
passes and another is vetoed or below threshold. It is null when fewer than
two references can be scored. The report records each reference's status and
passing pair. The main status still uses the highest-S/N exposure. Treat the
sensitivity flag as review information. Reference trials reuse spectra and
their votes are correlated.

### Build the source review queue

Merge ranked visit candidates with the targeted BOSS exposure report. The
exposure step is optional and can run on a shortlist of objects with local
full FITS. It can also run on a separate control or source list to look for
signals that the visit search missed.

```sh
uv run python -m boompy.archival_spectra.review_archival_rv ranked-visits.jsonl.gz \
  --boss-checks exposure-review.jsonl --output rv-review.jsonl
```

The queue keeps one row per source, with the original visit pairs, available
exposure checks and review flags. A reference-sensitive source stays queued
even when its highest-S/N reference was vetoed or it had no visit-level
detection. The line veto is visible in review. It does not discard visit
evidence from other measurements. A BOSS-only source enters the queue if its
primary exposure check passes or its outcome is reference-sensitive.
Candidates are ordered by the number of supporting surveys and then the
strongest visit-pair score. A BOSS exposure pass contributes survey support
when multiple references can be scored and the result is consistent. The queue can be passed directly as the watchlist
input to `diff_spectrum_watchlist`.
