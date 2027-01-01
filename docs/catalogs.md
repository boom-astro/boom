# Archival catalogs

BOOM cross-matches incoming survey alerts with archival catalogs so the
consumers of these new alerts have some context for whether or not they've
been observed by others in the past.

The cross-matching parameters are defined in the app config in the `crossmatch`
section.
These are defined for each catalog and for each survey, so ZTF might
cross-match against NED differently from how LSST cross-matches against NED.

Which catalogs an instance holds is not declared in config at all. The set BOOM
can build lives in the code, the ones the pipeline queries are the collection
names under `crossmatch`, and the ones actually ingested are recorded in
`catalog_state`. A catalog that is missing is shown as such on the admin page,
with a button to kick off and monitor an ingestion job within the
[task system](./task-system.md).

Every name under `crossmatch` must be either a catalog BOOM can build, a
watchlist, or listed in `WITHOUT_DEFINITIONS` in `src/catalogs/mod.rs` with the
reason it cannot be. Anything else fails config load, in the API at startup and
in `make check-configs`.

That strictness earns its keep because the failure it prevents is silent: the
pipeline reads these as collection names and queries them directly, so a
misspelled one does not error — it matches nothing, and every alert comes out
looking confidently unmatched.

A collection that is real but unbuildable still shows in the admin drift table
as an unknown slug, which is the honest answer: BOOM cannot tell whether it is
up to date.

## Ingesting a catalog

Ingestion runs as a task, kicked off from the admin page — there is deliberately
no binary to run by hand. Every catalog this release defines is listed there, so
ingesting one is a button click and needs no config change first. See
[The order of operations](#the-order-of-operations).

That is not just a nicer interface. A catalog ingest takes hours to days, so it
has to survive a deploy, report its logs while it runs, and be cancellable —
none of which a binary started over SSH can do. Running it as a task also
records who started it, with what parameters, under which release. See the
[task system](./task-system.md).

The ingest is **chunked**. A chunk is one independently fetchable,
independently ingestable piece of a catalog — usually one published file, or one
HEALPix partition. Each chunk is downloaded, ingested, deleted, and then
recorded as done in the `catalog_state` collection. Two things follow from that,
and both matter at this size:

- **Peak disk is one chunk, not one catalog.** AllWISE is hundreds of gigabytes
  in total and a few hundred megabytes per partition.
- **An interrupted run resumes.** A re-run skips the chunks already recorded and
  picks up at the first one that did not finish, so a deploy or a reboot costs
  one chunk rather than the whole ingest.
  Since every catalog derives its `_id` from a stable source identifier, a chunk
  that was interrupted mid-write re-ingests without producing duplicates. A test
  reads the record types and fails if one of them stops declaring an `_id`,
  because that is the assumption the whole resume story rests on and nothing
  else would notice it breaking.

**Chunks are fetched and ingested one at a time, on purpose.** Downloading
several at once would be faster against an archive that throttles a single
connection, but it multiplies the first property above: peak disk becomes one
chunk *per* download in flight, and the ingest's reason for chunking is to keep
that bounded on a worker that is also running the alert pipeline. The
parallelism that pays is already there and is below this level — each chunk is
inserted by `num_workers` tasks against Mongo, which is the usual bottleneck
rather than the download. If a specific catalog turns out to be download-bound,
the thing to add is a bounded prefetch of the *next* chunk only, which costs one
extra chunk of disk rather than N.

**A chunk is only recorded by the worker that still owns the run.** The state
document carries a token minted when a worker claims the ingest, and every write
to it is conditional on that token. This matters because the same run can be
claimed twice: if a worker's lease lapses — a long Mongo stall is enough — the
run is requeued and another worker picks it up, and the two share a task id, so
the id cannot tell them apart. The evicted worker finishes the chunk it is on
before it notices. Without the token its `chunks_done` write would land on the
new owner's state, the new owner would skip that chunk as already ingested, and
the catalog would report itself complete while missing those records. With it,
the stale write matches nothing and the evicted run fails loudly instead.

**Rows that are not on the sky are skipped, not stored.** Bulk catalogs do
contain them — an `ra` outside [0, 360] or a `dec` outside [-90, 90], usually a
unit or column mix-up upstream. Stored, one of them either panics an insert
worker or, worse, inserts happily and then fails the 2dsphere index build at the
very end of the run, so a single bad row costs the whole ingest. They are
counted instead: the run logs the first few with their ids, the chunk's log line
says how many were skipped, and the ledger records the total. More than 100 in
one run fails the ingest, because at that point the columns are not what the
record type says they are and the rest of the catalog should not be trusted
either. Skipped rather than wrapped, because a row whose position is out of
range is a row whose position cannot be trusted, and folding `ra=400` to `40`
invents one.

The task takes a `drop_existing` parameter to start over instead of resuming,
and a `max_chunks` one that stops after N chunks, which is how to smoke-test a
new catalog end to end without ingesting all of it. The 2dsphere index is built
only once every chunk is in — an index maintained during the load roughly
doubles the time to ingest a large catalog — so a partially ingested catalog is
not yet queryable by position.

## Re-ingesting a catalog

Three different things get called "re-ingest", and they behave differently.

**Resuming an interrupted ingest.** Submit `catalog_ingest` again with the same
parameters. Chunks already recorded in `catalog_state` are skipped, and the run
reports how many (`92 chunks, 2 already done`). This is the case the chunking
exists for, and it needs nothing special.

**Refreshing a catalog whose upstream data changed** — a new Milliquas release,
corrected rows. **Re-running the task does not do this.** Two things stop it:
completed chunks are skipped outright, and within a chunk that does run, inserts
are `insert_many` with duplicate keys treated as already-written, so the
document already in the collection wins and the incoming one is discarded. A
plain re-run is "fill in what is missing", never "replace what is there".

To actually refresh, submit with **`drop_existing: true`**. That drops the
collection and its ingest state and starts from chunk zero.

Know what that costs before clicking it:

- **The catalog is empty for the duration of the re-ingest** — hours to days.
  Crossmatches against it during that window return zero matches on every alert,
  and nothing distinguishes that from a genuine non-match. Alerts ingested in
  that window are silently under-matched.
- The 2dsphere index is rebuilt at the end, so the catalog is not queryable by
  position until the whole run completes, even for the chunks already in.
- Existing alerts keep the crossmatches they already have. Refreshing catalog
  data does not mark them stale — see
  [What is not invalidated](#what-is-not-invalidated).

If the alert pipeline is live and the catalog is in crossmatch config, the safer
sequence is to ingest the new release under a **new collection name** (give the
`CatalogDef` a versioned `collection`, keeping the old one as an alias), then
switch crossmatch config over once it is complete. That is what the `aliases`
field on `CatalogDef` is for: `milliquas_v8` is the collection, `milliquas_v6`
and `milliquas_v7` are aliases, so a deployment that ingested an earlier release
still resolves to the same catalog definition.

## Available catalogs

| Slug | Collection | Format | Chunks | What it is |
| --- | --- | --- | --- | --- |
| `2mass` | `2MASS_PSC` | pipe-delimited text | ~92 files | Near-infrared JHKs photometry for 471 million point sources. |
| `ned-lvs` | `NED` | parquet, from FITS | 1 | Redshifts, distances, stellar masses and angular diameters for nearby galaxies. Always the current release. |
| `allwise` | `AllWISE` | parquet | ~1000 HEALPix partitions | Mid-infrared W1–W4 photometry and proper motions for 748 million sources, from the LSDB HATS mirror. |
| `milliquas` | `milliquas_v8` | parquet, from FITS | 1 | Quasars and candidates with redshifts and radio/X-ray associations. |
| `desi-dr1` | `DESI_DR1` | parquet, from FITS | 1 | Spectroscopic redshifts from the iron zcatalog, filtered to the primary spectrum per science target. |
| `desi-dr1-dwarfs` | `DESI_DR1_dwarfs` | parquet, from FITS, **staged** | 1 | Dwarf galaxies from DESI DR1 with stellar masses, distances and half-light radii, one row per galaxy. The DESIRT compilation, which is not published: stage `desi_dr1_dwarf_catalog.fits` at `<catalog data path>/staged/desi-dr1-dwarfs/`. Not the public DR1 dwarf value-added catalog. |
| `desi-dr1-cigale` | `DESI_DR1_CIGALE` | parquet, from slices of one FITS table | 35 slices of 500,000 rows | Stellar masses, SFRs and rest-frame colors from CIGALE SED fits to 17.1 million DESI DR1 galaxy and QSO spectra ([Siudek et al. 2024](https://arxiv.org/abs/2409.19066)), keyed by `TARGETID`. See below. |
| `catwise2020` | `CatWISE2020` | parquet, from IPAC tables | ~700 files | Mid-infrared W1/W2 photometry and proper motions. |
| `gaia-dr3` | `Gaia_DR3` | gzipped CSV | ~3400 files | Astrometry, parallaxes, proper motions and G/BP/RP photometry for 1.8 billion sources. |
| `gaia-dr4` | `Gaia_DR4` | parquet | 2,813 files | Astrometry, G/BP/RP photometry, variability flags and DSC quasar/galaxy/star probabilities for 2.0 billion sources, from ESA's bulk download. Each chunk reads only the stored columns, about a quarter of the file, through the bucket's S3 API. Positions are at epoch J2017.5, DR3's at J2016.0. |
| `gaia-dr4-xp-params` | `Gaia_DR4_XP_Params` | parquet, row-group slices | 300 row groups (1M rows each) | Stellar parameters (`teff`, `logg`, `mh`), ASPCAP-scale abundances (`s2_alpha_m`, `s2_c_m`, `s2_n_m`) with calibrated uncertainties and quality tiers, extinction and WD/QSO/YSO classifications for ~298 million Gaia DR4 XP sources with G < 18 (All The Stars v0.7A, [Zenodo 25803138](https://zenodo.org/records/25803138)), keyed by Gaia DR4 `source_id`. Rows with `gs_found == False` are dropped. |
| `galex` | `GALEX` | gzipped CSV | per release | Ultraviolet FUV/NUV photometry from the All-Sky Imaging Survey. |
| `vsx` | `VSX` | fixed-width text | 1 | Variability types, magnitudes, epochs and periods for known and suspected variable stars. |
| `panstarrs` | `PS1_DR2` | parquet | HEALPix partitions | Mean PSF magnitudes in grizy, from the HATS mirror of the DR2 otmo table. Requester-pays S3. Does not include the PS1-STRM `strm_*` columns crossmatch config projects: the production collections got them from `add_ps1_strm` in the archived [boom-catalogs](https://github.com/boom-astro/boom-catalogs) repository, which matches the PS1-STRM files from MAST by `objID` and keeps the highest `uniquePspsOBid` among duplicates. |
| `panstarrs-hosts` | `PS1_DR2_HOSTS` | gzipped JSONL, **staged** | one per staged file | DR2 stack radii joined to PS1-STRM for the opt-in host fallback. |
| `lsdr10` | `LSDR10` | parquet | HEALPix partitions | Fluxes, Tractor shapes and photo-z posteriors for 2.8 billion DR10.1 sources, from the LSDB HATS mirror. |
| `lsdr9` | `LSDR9` | parquet, from FITS pairs | one per `dr9/north` sweep file | Fluxes, Tractor shapes and photo-z posteriors for the BASS+MzLS reduction, which covers the sky DR10's DECam footprint does not reach. Each chunk is one published sweep file merged with its photo-z counterpart. No i-band: DR9 predates it. |
| `lspsc` | `LSPSC` | gzipped JSONL, **staged** | one per exported chunk | Morphological resolved/unresolved scores for 3.1×10⁹ LS DR10 sources ([Liu et al. 2025](https://arxiv.org/abs/2505.17174)). Upstream is a cone-search API, so BOOM ingests an export of its own copy — see below. |
| `erass1-main` | `eRASS1_Main` | parquet, from FITS in a tarball | 1 | eROSITA-DE DR1 Main, 930,203 X-ray sources detected in 0.2-2.3 keV, with fluxes, band rates, extent and detection likelihood. German half of the sky only (Galactic longitude 180° to 360°). |
| `5xmm-dr15` | `5XMM_DR15` | parquet, from FITS | 1 | XMM-Newton serendipitous source table, 818,656 unique sources, with fluxes, hardness ratios, variability and CLASSX classifications. 2 GB decompressed, so it is read memory-mapped. |
| `2sxps` | `2SXPS` | parquet, from FITS | 1 | Swift-XRT point sources, the 146,768 of the clean subset, with count rates, hardness ratios, fluxes and variability probabilities. |
| `4fgl-dr4` | `4FGL_DR4` | parquet, from FITS | 1 | Fermi-LAT 14-year catalog, 7,195 gamma-ray sources with 95% error ellipses, fluxes, variability and associations. |
| `regalade` | `REGALADE_v2` | parquet, from slices of one FITS table | 72 slices of 1M rows | 71.5 million galaxies within 2000 Mpc with distance, redshift, size and stellar mass, compiled for transient host identification ([Tranin et al. 2026](https://arxiv.org/abs/2508.13267)). The mass is copied onto an alert's best host. See below. |
| `euclid-dr1-spe` | `Euclid_DR1_SPE` | parquet, joined from IRSA's HATS tables | 23 classification partitions (13 Wide, 10 Deep) | Euclid NISP grism redshifts for galaxies and QSOs, reliable ones only. See below. |
| `euclid-dr1-phz` | `Euclid_DR1_PHZ` | parquet, from IRSA's HATS mirror | 91 Deep partitions | Euclid photometric redshifts, VIS/NISP fluxes and half-light radii for galaxies, Deep fields only for now. See below. |
| `cosmos2020` | `COSMOS2020_Classic` | CSV from IRSA's TAP table `cosmos2020c`, to parquet | 14 declination strips of 0.1 deg | Clean COSMOS2020 Classic galaxies (Weaver et al. 2022; [IRSA](https://irsa.ipac.caltech.edu/data/COSMOS/tables/cosmos2020/)) with 30-band LePhare photo-z, stellar mass, SFR and half-light radius. See below. |
| `cosmos-web` | `COSMOS_Web_DR1` | FITS, **staged** | 100,000-row slices | Clean COSMOS-Web DR1 (COSMOS2025) galaxies ([Shuntov et al. 2025](https://arxiv.org/abs/2506.03243)) with LePhare photo-z, stellar mass, SFR and Sersic radius. See below. |
| `scope` | `SCoPe` | parquet, in zips | 24 RA-hour archives | ZTF Source Classification Project (SCoPe) DNN and XGBoost classifications across 44 variability classes for ~1.43 billion light curves in 637 ZTF fields ([Zenodo 20057104](https://zenodo.org/records/20057104)). Rows missing a class score are dropped. |
| `ned-objectdir` | `NED_ObjectDir` | parquet, HATS, **staged** | one per HEALPix partition (264 in release 36.1) | Every NED object, 1.1 billion of them, with its preferred name, type, redshift and redshift flag. NED shares it on request rather than publishing it: stage the HATS directory (the one holding `partition_info.csv`) at `<catalog data path>/staged/ned-objectdir/`. Empty types and flags are left out of the documents. |
| `euclid-dr1-lenses` | `Euclid_DR1_Lenses` | parquet, from a zipped CSV | 1 | 24,082 strong lens candidates from the ECLIPSE search of Euclid DR1 ([Zenodo 19654904](https://zenodo.org/records/19654904)). See below. |
| `roman-lenses` | `Roman_Lenses` | parquet, from CSV | 1 | 579 strong lens candidates in Roman commissioning data ([Zenodo 25235257](https://zenodo.org/records/25235257)). See below. |
| `gaia-dr4-lenses` | `Gaia_DR4_Lenses` | parquet, from a table in the module | 1 | 63 new lensed quasar candidates from Gaia DR4 GravLens ([Galluccio et al. 2026](https://arxiv.org/abs/2612.05683)). See below. |

### Pan-STARRS host fallback

Prepare a catalog with one row per Pan-STARRS `objID`. Join
[DR2 stack measurements](https://outerspace.stsci.edu/spaces/PANSTARRS/pages/298812430/PS1%2BStackObjectAttributes%2Btable%2Bfields)
to [PS1-STRM](https://stdatu.stsci.edu/hlsp/ps1-strm) by object ID and resolve
duplicate stack detections when preparing the join. Stage the completed
`.jsonl.gz` parts in `<catalog data path>/staged/panstarrs-hosts/`. Each line
uses an integer `_id` for `objID`, stack `ra` and `dec` in degrees,
`rKronRad` in arcseconds, `rExtNSigma`, `strm_class`, and `strm_prob_galaxy`.
The `strm_z_phot` and `strm_z_phot_err` fields are optional.

Ingest `panstarrs-hosts` from the admin page. Then enable the fallback in a
deployment's host association settings. Omitting `ps1_fallback` disables it.
An empty `ps1_fallback: {}` uses these defaults.

```yaml
host_galaxy:
  enabled: true
  ps1_fallback:
    radius_arcsec: 45.0
    min_galaxy_score: 0.70
    min_extendedness_sigma: 0.0
    max_dlr: 3.0
```

The fallback runs when NED-LVS and Legacy leave no accepted host. It uses
the r-band Kron radius as a circular size proxy in the existing DLR ranker.
The resulting host carries the catalog and `objID`. A valid STRM photo-z
carries the `photometric` redshift type, with the usual DESI preference for
an available spectrum. The score remains the host ranker's uncalibrated
posterior. The normal Pan-STARRS alert crossmatch has its own settings.

### Matching within a positional error

X-ray and gamma-ray positions are much less precise than optical ones, and
their uncertainty varies from row to row, so the four high-energy catalogs
accept each row within its own error rather than within one fixed radius. They
reuse the per-row radius built for galaxy sizes: `angular_size_key` names the
error column, and `angular_size_scale` turns it into a radius (3 sigma for
eRASS1 and 5XMM, 1.5 times the 90% radius for 2SXPS). For 4FGL the radius is
the semi-major axis of the 95% ellipse, a circle that contains the ellipse; the
ellipse itself (`Conf_95_SemiMajor`, `Conf_95_SemiMinor`, `Conf_95_PosAng`, in
degrees) is projected so a filter can test containment. The 90 4FGL sources
without an ellipse, 81 of them extended, are never matched.

### REGALADE

REGALADE v2 is published as a single 11.6 GB FITS table on Google Drive, linked
from [htranin/regalade](https://github.com/htranin/regalade). Drive serves byte
ranges, so a chunk is a slice of a million rows fetched on its own and given a
FITS header of its own; nothing ever holds the whole file. A deployment can
fetch its own copy of the same file instead by setting `BOOM_REGALADE_URL`.

Names are not unique: residual duplicates of one galaxy, with different
distances, are both kept. `_id` is therefore the row's position in the file,
which is only meaningful for that file, so the downloader pins the table's
`DATE-HDU` and fails the ingest if the file has been replaced. A new release
goes in a new collection.

Only what host association needs is stored: `ra`/`dec`, the recommended
distance `D` (Mpc) and redshift `z`, `ref_z_in` (the redshift's input catalog),
`R1` (the ellipse's semi-major axis in arcseconds) and `logM`, log10 of the
stellar mass computed at `D`.

REGALADE is not in the alert crossmatch. When the host's Legacy photometry
gives no mass, host association takes `logM`, moved 0.17 dex down onto
FrankenBlast's scale, as the best host's `log_mstar`, in
`host_galaxy.best_host` and `properties.best_host`, from the rows within 2" of
the host's center
(`host_galaxy.stellar_mass_match_arcsec`). Of those rows it takes the one whose
`z` is closest to the host's redshift, then the nearest, then the first in the
file. In a sample of 20,000 rows, 9 galaxies had two. The lookup is on when
`host_galaxy.stellar_mass_catalog` names the collection; each production
`overrides.yaml` sets it to `null` until the catalog is ingested there.

### DESI DR1 CIGALE

The DESI DR1 [physical properties VAC](https://data.desi.lbl.gov/doc/releases/dr1/vac/cigale/),
v1.2: CIGALE fits with an AGN component to Legacy Survey g, r, z and WISE
W1-W4 photometry at each spectrum's Redrock redshift, on a Chabrier IMF. It is
one 7.3 GB FITS table, fetched in slices of rows the way REGALADE is; the DESI
server refuses concurrent requests, and the ingest makes one at a time.

`_id` is the `TARGETID`, the same id as `DESI_DR1`, so an alert's DESI match
and its fit join on `_id`. Rows whose fit failed (`LOGM` 0 or -99, about 9%
of the file and more above z = 0.5) are dropped. Stored, under the published
names in lower case: `ra`, `dec`, `z`, `spectype`, `chi2`, `logm` and
`logm_err` (log10 solar masses), `logsfr` and `logsfr_err` (log10 solar masses
per year, over 10 Myr), `agnfrac`, the rest-frame colors `uv` and `vj`, and
the quality flags `flag_masspdf`, `flag_sfrpdf` (best fit over
likelihood-weighted value; DESI calls 0.2 to 5 clean), `flagoptical` and
`flaginfrared`.

It is in the alert crossmatch alongside `DESI_DR1`, with the same 30 kpc
projected radius. Host association takes the fit of the best host's DESI
spectrum (the one its redshift came from, or a galaxy spectrum within 1" of
its center) as its `log_mstar` and `log_sfr`, ahead of the Legacy relations
and the catalog masses. Each value is used only when its flag is in the clean
range, and is moved onto FrankenBlast's scale by its median offset on the 147
supernova hosts with a fit: +0.16 dex for mass and -0.38 dex for SFR (the
star-forming hosts' offset). The lookup is on when `host_galaxy.desi_sed_catalog`
names the collection; each production `overrides.yaml` sets it, and the
crossmatch entries, to `null` until the catalog is ingested there.

### Euclid DR1

Both come from IRSA's HATS copy of DR1-Foundation in the public
`nasa-irsa-euclid-dr1` bucket, read with pyarrow rather than `lsdb` because SPE
joins four tables partitioned differently. Positions are IRSA's
`ra_from_object_id`/`dec_from_object_id`, decoded from the MER `object_id`, which
is also `_id`.

**SPE.** Every MER object has an SPE row, so most of the 875 million are noise.
`Euclid_DR1_SPE` keeps objects with a spectrum (a classification row) classed
`galaxy` or `qso` whose rank-0 candidate for that class has `spe_z_prob` of at
least 0.99 (`MIN_Z_PROB` in `euclid_dr1_spe.py`): about 17% of classified Wide
objects, 3.7 million in the largest partition. Classified objects carry
`SPE_ERROR_FLAG` 0, so the quality table is not read. The largest chunk peaks
at about 3 GB of memory. `object_id` encodes the measured position, so a
source observed in both Deep and Wide has two ids; a Wide object within 0.3" of
a kept Deep object is dropped (`TWIN_ARCSEC`), keeping the Deep redshift.
`spe_z_rel` is stored but is not a probability (median 0.03); cut on
`spe_z_prob`.

**PHZ.** Rows with `phz_flags` 0 that PHZ accepts as a galaxy and not a star,
with the median, 70% and 90% intervals, both modes, `phz_weight` and the
unified VIS/Y/J/H fluxes in µJy. The `fluxerr_*_unif` columns are all zero in
DR1 and are left out. Each row also carries `r_half_arcsec`, the MER morphology
`flux_radius` (a half-light radius in 0.1" pixels) in arcseconds, and `mag_vis`,
the VIS flux as an AB magnitude. The morphology table is partitioned more
coarsely than PHZ (14 partitions against 91), so each chunk reads the rows of
the overlapping morphology partitions inside its own HEALPix pixel. On one Deep
partition every galaxy had a radius (median 0.19") and `mag_vis` ran from 24 to
27 between the 10th and 90th percentiles. IRSA has not published the Wide photo-z as HATS yet; once
it has, add it to `SURVEYS` in `euclid_dr1_phz.py` and drop its Deep twins as
SPE does.

Both are crossmatched within a fixed 4", about 30 kpc at z 1-2. `use_distance`
is not used: it converts with 1" = z/0.05 kpc, which holds only at low z and
would give 0.8-1.7" at Euclid's redshifts. Both are off in the production
overrides until ingested.

`data/filters/lsst_euclid_nuclear.json` is a starting point for nuclear
transients with a Euclid redshift: LSST alerts within 0.5" of a reliable SPE
object, annotated with that object.

### COSMOS deep fields

Both keep LePhare galaxies with a clean flag and store what host association
reads: position, photo-z with its 68% bounds, log stellar mass and SFR, one
total magnitude and a half-light radius in arcseconds, `r_half_arcsec`.

**COSMOS2020 Classic.** IRSA serves it as one 4.2 GB gzipped FITS file and as
the TAP table `cosmos2020c`, so each chunk is a TAP query for one 0.1 deg
declination strip, with `lp_type` 0 and `flag_combined` 0 (clean and inside
UltraVISTA, about 712,000 galaxies between dec 1.60 and 2.82). The TAP table
repeats 841 rows of the FITS file, so each strip is deduplicated on `id`.
`r_half_arcsec` is SExtractor's `flux_radius` on the 0.15" PSF-homogenised
detection image, so it includes the seeing.

**COSMOS-Web DR1.** The master catalog, `COSMOSWeb_mastercatalog_v1.1.fits`, is
downloaded through a form at <https://cosmos2025.iap.fr/>, so it is staged:
put it in `<catalog data path>/staged/cosmos-web/`. Extension 1 holds positions,
photometry and Sersic shapes, extension 2 (`LEPHARE`) the photo-z, mass and SFR,
row for row. Kept: `type` 0, `warn_flag` 0, `flag_star_hsc` 0 and a positive
`zpdf_med`, the clean cut of the release tutorial. `r_half_arcsec` is
`radius_sersic` circularised by `sqrt(axratio_sersic)`, because the release
does not state the convention of `angle_sersic`. Missing magnitudes, masses and
SFRs, which the release writes as 998, 999 or -99.9, are left out.

Both are crossmatched within 4", like Euclid.

### Strong lenses

Lists of lens candidates, so a filter can select alerts that fall on one, such
as a lensed supernova. All three are crossmatched within 10", because the images
of a group-scale lens are several arcseconds from its center. Typical Euclid
lenses are much smaller (99% have an Einstein radius below 2.3"), so filters
should cut on `distance_arcsec`. They are off in the production overrides until
ingested.

**Euclid DR1.** `expert_grade` is A (sure lens), B (probable) or C (possible),
from `expert_score`, which runs from 0 to 3. The 2,580 systems graded X, "not a
lens", are dropped. `mer_object_id` is the `_id` of the same object in
`Euclid_DR1_SPE`, which has a redshift for about a fifth of them, but not in
`Euclid_DR1_PHZ`, since the search left out the Deep fields. It is missing where
the position was refined by hand. `desi_deflector_specz` is the lens redshift
when DESI has one, and `large_system_warning` marks groups and clusters.

**Roman.** `grade` is `probable` or `possible`, with the votes behind it in
`n_probable`, `n_possible` and `n_no`.

**Gaia DR4.** Only the new candidates of Table 4 of the paper, with the lens
probability `plens` and the time delay in days when they have one. The table is
printed in the paper and nowhere else, so it is copied into the module; the
paper says it may still change slightly. Lensed quasars that were already known
are not in it.

### Deep-field host galaxies

`host_galaxy.deep_fields` lists deep-field catalogs, best first: COSMOS-Web,
COSMOS2020, then Euclid DR1 PHZ. For each galaxy NED-LVS or Legacy supplies, the
first of them with a row within `deep_field_match_arcsec` (0.5") of its centre
replaces a missing or Legacy/PS1/NED photo-z with its own; a spectroscopic
redshift is kept. Half the 68% interval (70% for Euclid) becomes `z_err`, which
the gravitational-wave credible-level search spans.

Catalogs with an `r_half` column also add the galaxies too faint for Legacy
Survey: a row that no earlier candidate covers (d_DLR <= 1) becomes a circular
candidate with its half-light radius, photo-z and magnitude. All three have
one, so this covers COSMOS and the Euclid Deep Fields, EDF-South among them.
Its spectroscopic redshift, photometry and stellar mass only come from rows
within `deep_field_match_arcsec` of it. Deep-field rows do not enter the
fallback redshift list of the credible-level search, which takes the best
level over every catalogued galaxy near an alert without a reliable host:
COSMOS-Web averages about six galaxies within 4".

COSMOS-Web radii have the PSF removed and are about five times smaller than
COSMOS2020's, so `min_r_half_arcsec` raises them to at least 0.2", or 0.4" for
Roman and JWST (`host_galaxy.surveys`).

### The two Legacy Survey releases

DR9 and DR10 are separate collections, `LSDR9` and `LSDR10`. DR10.1 is read
from its HATS mirror one partition at a time; DR9 has no HATS mirror, so it
comes from the NERSC sweeps as FITS and is merged and converted chunk by chunk.

Both pack `objid`, `brickid` and `release` into one `_id` with the release in the
high bits, so the two releases cannot collide even where their footprints
overlap, and a galaxy that appears in both is two documents in two collections
rather than one overwriting the other.

Two cuts narrow what DR9 contributes, both in
`boompy/src/boompy/catalog/catalogs/lsdr9.py`:

- **Only `dr9/north`.** It is the BASS+MzLS reduction, covering sky DR10 does
  not. `dr9/south` is another terabyte re-reducing sky DR10 already has.
- **Only Dec > 32.375**, the declination at which the survey switches
  reductions. The survey's own rule for counting a source once also requires it
  to be north of the Galactic plane, handing the rest to `dr9/south`. That half
  is deliberately not applied: without `dr9/south` ingested, it would leave the
  Dec > 32.375, b < 0 sky with no coverage at all rather than covering it from
  the other reduction.

A chunk is a sweep file and its photo-z file, which are row-matched rather than
joined on an id. The ingest checks that before merging them, because a truncated
download would otherwise attach each source to a different source's redshift and
nothing downstream could tell.

### Archival repeat radial velocities

The `archival-repeat-rv` staged catalog ingests the ranked output from the
[archival spectroscopy tools](archival-spectroscopy.md) in boompy. Stage
`candidates-v1.jsonl.gz` at
`<catalog data path>/staged/archival-repeat-rv/` and run the catalog ingest
task. To replace a previous scan, submit it with `drop_existing: true`: the
staged file keeps the same chunk ID, so a plain re-run skips it as already
ingested. The archive-wide scan reads the completed LAMOST, SDSS, and DESI
metadata manifest and optionally a normalized public 4MOST visit export. It
keeps archive FITS locators, RV frame and exposure duration where available
for the best pair in each candidate.

Authenticated BOOM users can query `Archival_Repeat_RV_v1` with
`POST /queries/find` or `POST /queries/cone_search`. For example:

```json
{
  "catalog_name": "Archival_Repeat_RV_v1",
  "filter": {"comparison": "same_pipeline", "survey": "lamost", "n_visits": {"$gte": 3}},
  "sort": {"pair_sigma": -1, "delta_km_s": -1, "_id": 1},
  "limit": 100
}
```

`pair_sigma` is a ranking statistic based on the visit uncertainties and
instrument-specific error floors. A cross-survey pair has
`comparison: "cross_pipeline"` and keeps the signed raw and corrected RV
difference, calibration ID, and uncertainty components under `cross_pipeline`.
Use the comparison filter to rank one category at a time.

The catalog is available for direct
queries and stays outside alert crossmatching.

### Staged catalogs

A staged catalog is one BOOM ingests but does not fetch: the files are put in
place beforehand — by hand, or by BOOM itself — and the ingest reads them where
they are. `lspsc` is one, see
[When BOOM is the provenance](#when-boom-is-the-provenance); `desi-dr1-dwarfs`,
which has no public copy, is the other.

A definition declares `source: Source::Staged`, and **BOOM never deletes a
staged file** — for a fetched catalog the chunk is a cache and deleting it is
what keeps peak disk at one chunk; for a staged one the files *are* the artifact,
and rebuilding one is hours of work over hundreds of gigabytes.

One crossmatch target has no definition, and is listed in
`WITHOUT_DEFINITIONS` in `src/catalogs/mod.rs`. Config load rejects any name
that is neither defined nor listed there:

- **`TNS`**: a live, credentialed feed rather than an archival download, kept
  current by the `tns_sync` task. See [TNS](#tns).

The admin page lists it, with the reason from `WITHOUT_DEFINITIONS` in place
of a title and a state of **Built elsewhere** rather than **Unknown slug**, and
the drift badge does not count it. The distinction is the point: a name with
no definition is otherwise reported as a probable typo, and a row of permanent
false alarm is how a real typo stops being noticed.

## TNS

`TNS` holds the Transient Name Server's public objects, one document per object,
keyed by its TNS `objid`:

| Field | From the TNS objects CSV |
| --- | --- |
| `_id` | `objid` |
| `name_prefix`, `name` | `name_prefix`, `name`, e.g. `AT` and `2026bna` |
| `ra`, `dec` | `ra`, `declination`, in degrees |
| `type`, `redshift` | `type`, `redshift`, null when TNS has none |
| `discovery_date`, `discovery_jd` | `discoverydate` as TNS writes it, and as a Julian date |
| `discovery_mag`, `discovery_mag_filter` | `discoverymag`, `filter` |
| `reporters` | `reporters` |
| `internal_names` | `internal_names`, split on commas |
| `coordinates` | `radec_geojson` at `[ra - 180, dec]`, with `l`, `b` and `hpx` as for every catalog |

It is indexed on `coordinates.radec_geojson` (2dsphere) and `discovery_jd`.

### Keeping it current

`tns_sync` downloads the
[public objects files](https://www.wis-tns.org/content/tns-getting-started) by
`POST`ing the bot's `api_key` to
`https://www.wis-tns.org/system/files/tns_public_objects/<file>`, with the bot's
`tns_marker` as User-Agent, and upserts every row by `objid`:

- `tns_public_objects.csv.zip`, the full file TNS cuts after UT midnight, on the
  first run, once `tns.full_sync_every_hours` have passed since the last one
  applied, or when the hourly files no longer cover the gap.
- Otherwise `tns_public_objects_HH.csv.zip`, one per hour since the last one
  applied. TNS overwrites each on a 24-hour cycle, so a file whose first line
  does not start at the expected hour is not cut yet, and the run stops there.

Progress is kept in `catalog_state` under `_id: "TNS"` (`synced_through`,
`full_at`), so each run continues where the last one stopped.

The live pipeline crossmatches an object only when it first sees it, which is
usually before it is reported to TNS. So for every object in an hourly file, and
every object of a full file modified since the last sync, `tns_sync` recomputes
`cross_matches.TNS` on the `alerts_aux` records within the TNS crossmatch radius,
in each survey that crossmatches against TNS. The backlog is not covered: after
the first sync on a deployment, run `reprocess_crossmatch` with
`catalogs: [TNS]` for each survey.

### Photometry

`tns_photometry` fetches the photometry reported to TNS, non-detections
included, from `https://www.wis-tns.org/api/get/object` with
`"photometry": "1"`, for the TNS objects that:

- were discovered in the last `tns.photometry.max_age_days` (60),
- are in `cross_matches.TNS` of a BOOM object whose
  `host_galaxy.best_host.dist_mpc` is at most `tns.photometry.max_distance_mpc`
  (200),
- were not fetched in the last `tns.photometry.refresh_hours` (24).

Objects never fetched go first, and a run fetches at most
`tns.photometry.max_objects` (250). Its `names` parameter fetches a list of TNS
names instead.

After every request it reads `x-rate-limit-remaining` and `x-rate-limit-reset`:
with none remaining it waits out the reset before the next request, and on a 429
it waits the reset, or 60 s without one, and retries, five attempts in all. A
401 or 403 fails the run; any other error skips the object.

Each object is one document in `TNS_photometry`, replaced on every fetch:

```json
{
  "_id": 182301,
  "name": "2026bna",
  "fetched_at": 1769330000.0,
  "photometry": [
    {
      "jd": 2461065.24862,
      "mag": 19.41, "mag_err": 0.08, "lim_mag": null,
      "flux": null, "flux_err": null, "lim_flux": null,
      "unit": "ABMag", "filter": "r",
      "instrument": "ZTF-Cam", "telescope": "P48",
      "reporting_group": null, "survey": "ZTF"
    }
  ]
}
```

`mag`, `mag_err` and `lim_mag` are AB magnitudes. A point reported in another
unit keeps its values in `flux`, `flux_err` and `lim_flux`, with `unit` naming
it. A point with a `lim_mag` and no `mag` is a non-detection. Points TNS marks
as not public are dropped. The Babamul object route returns the document of the
nearest `cross_matches.TNS` match as `tns_photometry`, and the object page plots
it.

### Turning it on

Set `BOOM_TNS__BOT_ID`, `BOOM_TNS__BOT_NAME` and `BOOM_TNS__API_KEY` on the
`task-worker` service. With all three, the worker schedules `tns_sync` every
`tns.sync_every_minutes` (60) and `tns_photometry` every
`tns.photometry.every_minutes` (360); 0 turns either off. Without them nothing
is scheduled. See [Scheduled runs](./task-system.md#scheduled-runs).

## When BOOM is the provenance

Some catalogs cannot be fetched again. `LSPSC` is the worked example: Liu et al.
2025 publish the scores as a cone-search service
([ls-xgboost.lbl.gov](https://ls-xgboost.lbl.gov/), `/getsources/{ra}/{dec}/{radius}`,
radius capped at 300″) rather than as files. Reconstructing 3.1×10⁹ rows through
that endpoint would be on the order of a million requests and hundreds of
gigabytes against someone else's research server, to rebuild something we
already hold.

So BOOM exports its own copy and ingests that:

1. **`export_catalog`** writes the collection to gzipped JSONL chunks and a
   `manifest.json` naming the format, the row count, the source database and the
   release that wrote it. It is read-only — it writes files, never documents, so
   there is no ledger entry.
2. **Stage the directory** where the ingest expects it: `$BOOM_LSPSC_DIR`, or
   where the export already put it, `<catalog data path>/export/LSPSC`.
3. **Ingest it** like any staged catalog: BOOM never deletes a staged file,
   because the files are the artifact rather than a cache of one.

That is enough for one deployment. To stop every deployment needing the same
hand-staging, publish the export and point the code at it:

4. **Download the chunks.** The admin page lists every export with its size and
   an authenticated `curl` line per file (`GET /catalogs/exports` lists them,
   `GET /catalogs/exports/{collection}/{file}` streams one). They are streamed
   rather than offered as a browser download because a chunk is hundreds of
   megabytes.
5. **Put them somewhere durable** with stable URLs — a Zenodo record, an S3
   bucket, a GitHub release.
6. **Put the URLs in the boompy module** and change the `CatalogDef` from
   `Source::Staged` to `Source::Fetched`. From then on it is an ordinary
   download: chunked, resumable, deleted after ingest, and every deployment gets
   it without anyone copying files by hand.

Publishing also makes the provenance legible to people outside this repo: the
manifest travels with the data and names the database and the release that
produced it.

**JSONL rather than CSV**, one document per line, because these are documents. A
CSV cell cannot tell an integer from a float from a string, cannot hold a nested
value, and cannot distinguish a field that was absent from one that was empty —
and a column list read off whichever document happened to be first silently
drops a field only some rows carry. JSONL needs no column list, so the default
export is the whole document, and the lines are written as relaxed extended
JSON: the same shape `mongoexport` writes, so the artifact loads with
`mongoimport` too.

```sh
gunzip -kc part-0000.jsonl.gz | mongoimport --db boom --collection LSPSC
```

That is the same form as `BOOM.NED.json.gz`, the dump the throughput tests
already download from a GitHub release and load this way.

The `fields` parameter is an optional projection, for dropping what BOOM
regenerates on ingest — the GeoJSON `coordinates` derived from `ra`/`dec`, say.
Field names on the record type are still load-bearing: for `LSPSC` they are
`_id`, `ra`, `dec`, `score` and `mag_white`, the names crossmatch config already
projects, which are not the upstream service's names (`lsid`, `xgboost`,
`white_mag`).

Only catalogs can be exported. Alert and user collections are refused: a task
that writes any collection to a file on disk is an exfiltration primitive rather
than a feature.

## The order of operations

Adding a catalog to a deployment goes in this order, and the order matters:

1. **Add the definition to the code** — a boompy module and a `CatalogDef` in
   `CATALOGS`. See [Adding a catalog](#adding-a-catalog) below.
2. **Ingest it from the admin page.** Every catalog in `CATALOGS` is listed
   there as soon as the release ships it, whether or not anything crossmatches
   against it. No config change is needed to make it appear or to ingest it.
3. **Add it to `crossmatch` config** once the ingest reports complete.

When the base `config.yaml` crossmatches a catalog that a deployment has not
ingested yet, that deployment's `overrides.yaml` keeps it off with
`<collection>: null` under each survey. Step 3 is then deleting those lines and
running `make configs`.

Step 2 does not depend on step 3 on purpose. The catalogs table is built from
`CATALOGS` in the code, not from crossmatch config, so you never have to
configure the pipeline to use a catalog in order to be allowed to ingest it.

### What happens if you configure a catalog that is not there

This is worth being precise about, because the failure is quiet rather than
loud.

**The alert worker does not die.** A missing collection is not an error in
MongoDB: the `$geoWithin` match and the `$unionWith` legs both return zero rows,
the aggregation succeeds, and the worker carries on. The same is true of a
collection that exists but is empty, or one that is only partly ingested.

That is worse than dying, not better. The alert is written with an empty match
list for that catalog, which is exactly what a genuine non-match looks like.
Nothing on the document, then or later, says the catalog was not there.

Three things push back on it, none of which is a hard stop:

- **Config load fails** if crossmatch names a catalog this release has no
  definition for — a typo, most often. That is `validate_crossmatch`, and it is
  fatal, because a name that can never resolve is never going to start working.
- **The alert worker warns at startup** for each configured crossmatch
  collection that holds no documents, naming it and saying every alert will be
  written with zero matches for it. A warning rather than a failure: an ingest
  takes days, and refusing to process alerts until it finishes is a worse outage
  than degraded crossmatches.
- **The admin page** marks the catalog `missing` or `partial` with an `in use`
  badge, and counts it on the badge over the admin link. Only catalogs crossmatch
  config actually references are counted — one nobody queries is simply
  available.

`partial` deserves its own mention: the collection exists and is queryable, so
the crossmatch succeeds and returns whatever fraction of the catalog made it in.
Absent is at least uniformly absent; partial is wrong in a way that varies by
position on the sky.

## What is not invalidated

Crossmatches are computed **once**, when an alert is first ingested. Nothing
revisits them. So a change on the catalog side leaves existing alerts holding
matches computed against something that no longer exists — with no equivalent of
the [enrichment set](./alert-processing.md#the-enrichment-set), which records what
produced an alert's models and derivations and so makes that drift detectable.

**What is handled: adding a new catalog.** `xmatch` writes a key for every
configured catalog, including an empty array when nothing matched, so an alert
whose `cross_matches` has no key for a catalog provably predates that catalog
being configured. `reprocess_crossmatch` with `skip_existing: true` selects
exactly those (`cross_matches.<catalog>: { $exists: false }`), so filling in a
newly added catalog is already selective and already cheap.

**What is not handled:**

| Change | Why nothing catches it |
| --- | --- |
| Radius, `use_distance`, `max_results`, or the projection changes for a catalog already in use | The key exists, so `skip_existing` skips it. Nothing records which radius produced the stored matches. |
| The catalog is re-ingested with new data | Same: the key exists. Nothing records which version of the catalog contents the matches came from. |
| A catalog is removed from config and later re-added with different settings | The stale key from the first configuration survives. |

For those, the only correct move today is `reprocess_crossmatch` **without**
`skip_existing`, which recomputes every record for the selected catalogs. It is
correct and it is expensive — a full pass over `alerts_aux`.

### What fixing it would take

The instinct to hash the crossmatch config into the ledger is right, but a
single hash over the whole `crossmatch` block is too coarse: adding NED would
invalidate every Gaia match too, and the reprocessing run is exactly the thing
worth keeping small.

The shape that fits is per-component interning with a diff to see what moved,
applied per catalog rather than per survey:

- Version each catalog's crossmatch settings (`radius`, `use_distance`,
  `max_results`, `projection`) *together with* an identity for the catalog
  contents. The ingest already writes a `catalog_state` document per collection;
  a content marker on it, bumped by every completed ingest, is the missing half.
- Store that version next to the matches — `cross_matches_meta.<catalog>` as an
  integer beside `cross_matches.<catalog>` — so "stale for NED" is
  `cross_matches_meta.NED: { $ne: <current> }`: one indexed, exact query, the
  same shape as `enrichment_set`.
- `reprocess_crossmatch` then gains a `stale` selection alongside
  `skip_existing`, and the admin page can report crossmatch drift per catalog
  the way it reports enrichment drift per survey.

The cost is a small integer per catalog per **object** — `alerts_aux` is
per-object, not per-alert — which is a much cheaper place to put it than the
alert stream. None of this is built.

## Adding a catalog

A catalog is declared in two halves, and both are in this repo:

| Where | What it declares |
| --- | --- |
| `boompy/src/boompy/catalog/catalogs/<id>.py` | where the data lives and how to fetch a chunk of it |
| `src/catalogs/` — a record type plus a `CatalogDef` | what the columns mean and how they are stored |

The Python side is a module defining `ID`, `list_chunks()` and `fetch_chunk()`
(see [`boompy/README.md`](https://github.com/boom-astro/boom/blob/main/boompy/README.md)). Nothing registers it: that
directory holds one module per catalog and nothing else, and boompy builds its
index by listing it, so a new file is a new catalog. It is Python because the
archives are: LSDB reads HATS partitioning, `astroquery` speaks to the archives
directly, and reimplementing either in Rust to avoid a subprocess would be a bad
trade. Everything after the file lands on disk is Rust.

The Rust side needs a record type implementing the trait for its format —
`FromRecordBatch` for parquet, `FromAsciiRow` for delimited text, or serde's
`Deserialize` for CSV and JSONL — plus `HasCoordinates`, and an entry in `CATALOGS` in
`src/catalogs/mod.rs`. Field names on the record type are load-bearing: the
`crossmatch` projections in `config.yaml` are written against them.

**BOOM reads three formats: delimited text, JSONL and parquet.** Anything else is
converted to parquet by boompy, where the library that reads it already lives —
`astropy` for FITS, `lsdb` for HATS. That is why there is no FITS reader in the
Rust tree: adding one meant linking cfitsio into every BOOM binary to answer
"give me this column as f64". Column reads coerce across widths (f32/f64,
integer types, `Utf8`/`Utf8View`), so ingest does not depend on which tool wrote
the file, and a column the projection stopped emitting fails with its own name
rather than ingesting nulls.

Give the record a **deterministic `_id`** derived from a stable source
identifier. This is what stops a re-ingest producing a second copy of every
row, and it cannot be retrofitted — once a collection exists with generated ids
there is no way to match new source records to the documents already there.

Note what it is *not*: inserts are `insert_many` with duplicate-key errors
treated as "already written", so a record whose `_id` is already present is
**kept as it is** and the incoming version discarded. Deterministic ids make a
re-ingest safe to repeat; they do not make it a way to refresh data. See
[Re-ingesting a catalog](#re-ingesting-a-catalog).


### Archival spectroscopy updates

The [archival spectroscopy exporter](archival-spectroscopy.md#publish-archival-spectroscopy-indices)
produces the `archival-spectrum-visits` and `archival-spectrum-objects` staged
catalogs. It publishes both shard families under the same immutable revision directory in
`staged/archival-spectroscopy/`. Run `catalog_ingest` for visits, then objects
after the visits finish. New chunks resume alongside the prior collection
contents. Rows use stable IDs and only a higher revision can replace an
existing row, so a replay cannot roll back newer metadata.

Query `Archival_Spectrum_Objects` for watchlist candidates, including candidates
with zero spectra. Look up `Archival_Spectrum_Visits` by `object_id` for visit
and coadd metadata, phase or RV gains when supplied, and FITS locators.
Multiple rows can share a physical visit. Spectral pixels are fetched from the
archival locators by clients as needed.
