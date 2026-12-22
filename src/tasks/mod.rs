//! The async (typically long-running) task system used to do things like
//! reprocess alerts, download and insert new archival catalogs, etc.
//!
//! See [`docs/task-system.md`](../../docs/task-system.md).
//!
//! Anything that mutates BOOM's data outside the live alert pipeline runs here
//! rather than as a binary someone starts over SSH. That is not only about
//! access: these jobs run for hours to days, so they have to survive a deploy,
//! report their logs while running, and be cancellable, and they have to leave
//! a record of who ran what, when, and with which parameters.
//!
//! A run is submitted through the API, written to `tasks` with
//! `status: queued`, and claimed by the task worker, which holds a lease on it
//! and renews it with a heartbeat. A run whose lease lapses -- because the
//! worker was deployed over or killed -- is requeued and picked up again. Task
//! bodies are therefore written to be **resumable**: re-running one continues
//! rather than repeating.

// The system: everything that runs a task, rather than being one.
//
// This directory is destined to become `src/task/`, with the modules below it
// moving to `src/task/tasks/`: singular for the subsystem, as `alert`, `filter`
// and `enrichment` already are, and plural only for the collection of runnable
// things. A `tasks` module whose contents are mostly not tasks is the wrong
// promise. The move waits until this work has landed --
// these modules are spread across four layers of the stack it arrived in, and
// renaming a path is the one edit that layering cannot absorb.
pub mod batch;
pub mod context;
pub mod ledger;
pub mod logs;
pub mod models;
pub mod queue;
pub mod redact;
pub mod schedule;

// The tasks: one module per entry in `TASKS` below, each with its own
// `TASK_TYPE`, params type and `run`. These are what moves to `task/tasks/`.
pub mod backfill_detection_span;
pub mod backfill_host_galaxy;
pub mod backfill_hpx;
pub mod backfill_track_elements;
pub mod catalog_ingest;
pub mod copy_cutouts;
pub mod enrich_reprocess;
pub mod export_catalog;
pub mod hold_tracks_to_precision;
pub mod link_tracks;
pub mod migrate_fp_flux;
pub mod migrate_snr;
pub mod migrate_ztf_flux;
pub mod move_ztf_bogus;
pub mod mpcorb_ingest;
pub mod prepare_catalog;
pub mod propagate_orbits;
pub mod publish_tracks;
pub mod rematch_aliases;
pub mod rematch_track_designations;
pub mod repair_photometry;
pub mod reprocess_crossmatch;
pub mod sso_baselines;
pub mod stream_kowalski_alerts;
pub mod tns_photometry;
pub mod tns_sync;

pub use context::TaskContext;
pub use models::{Actor, Task, TaskStatus, Trigger};

use mongodb::bson::doc;
use serde::{Deserialize, Serialize};

#[derive(thiserror::Error, Debug)]
pub enum TaskError {
    #[error("{0}")]
    Failed(String),
    #[error("canceled")]
    Canceled,
    #[error("unknown task type {id:?}; known types are {known}")]
    UnknownType { id: String, known: String },
    #[error("invalid parameters: {0}")]
    InvalidParams(String),
}

/// A task type a client may ask for.
///
/// An enum at the API boundary, so the schema carries the values a client may
/// send and an unknown one is refused by deserialization rather than several
/// layers in. [`Task::task_type`] stays a string: a run outlives the
/// release that defined its type, and a record of one has to read back and say
/// what it was even after the type is gone.
///
/// Each variant resolves to its module's `TASK_TYPE` rather than repeating the
/// string, so the two cannot disagree about spelling.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum TaskType {
    CatalogIngest,
    StreamKowalskiAlerts,
    CopyCutouts,
    SsoBaselines,
    MpcorbIngest,
    PropagateOrbits,
    EnrichReprocess,
    PrepareCatalog,
    ExportCatalog,
    LinkTracks,
    BackfillDetectionSpan,
    BackfillHostGalaxy,
    BackfillHpx,
    BackfillTrackElements,
    HoldTracksToPrecision,
    PublishTracks,
    RepairPhotometry,
    ReprocessCrossmatch,
    RematchAliases,
    RematchTrackDesignations,
    MigrateSnr,
    MigrateFpFlux,
    MigrateZtfFlux,
    MoveZtfBogus,
    TnsSync,
    TnsPhotometry,
}

impl TaskType {
    pub const ALL: [TaskType; 26] = [
        Self::CatalogIngest,
        Self::StreamKowalskiAlerts,
        Self::CopyCutouts,
        Self::SsoBaselines,
        Self::MpcorbIngest,
        Self::PropagateOrbits,
        Self::EnrichReprocess,
        Self::PrepareCatalog,
        Self::ExportCatalog,
        Self::LinkTracks,
        Self::BackfillDetectionSpan,
        Self::BackfillHostGalaxy,
        Self::BackfillHpx,
        Self::BackfillTrackElements,
        Self::HoldTracksToPrecision,
        Self::PublishTracks,
        Self::RepairPhotometry,
        Self::ReprocessCrossmatch,
        Self::RematchAliases,
        Self::RematchTrackDesignations,
        Self::MigrateSnr,
        Self::MigrateFpFlux,
        Self::MigrateZtfFlux,
        Self::MoveZtfBogus,
        Self::TnsSync,
        Self::TnsPhotometry,
    ];

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::CatalogIngest => catalog_ingest::TASK_TYPE,
            Self::StreamKowalskiAlerts => stream_kowalski_alerts::TASK_TYPE,
            Self::CopyCutouts => copy_cutouts::TASK_TYPE,
            Self::SsoBaselines => sso_baselines::TASK_TYPE,
            Self::MpcorbIngest => mpcorb_ingest::TASK_TYPE,
            Self::PropagateOrbits => propagate_orbits::TASK_TYPE,
            Self::EnrichReprocess => enrich_reprocess::TASK_TYPE,
            Self::PrepareCatalog => prepare_catalog::TASK_TYPE,
            Self::ExportCatalog => export_catalog::TASK_TYPE,
            Self::LinkTracks => link_tracks::TASK_TYPE,
            Self::BackfillDetectionSpan => backfill_detection_span::TASK_TYPE,
            Self::BackfillHostGalaxy => backfill_host_galaxy::TASK_TYPE,
            Self::BackfillHpx => backfill_hpx::TASK_TYPE,
            Self::BackfillTrackElements => backfill_track_elements::TASK_TYPE,
            Self::HoldTracksToPrecision => hold_tracks_to_precision::TASK_TYPE,
            Self::PublishTracks => publish_tracks::TASK_TYPE,
            Self::RepairPhotometry => repair_photometry::TASK_TYPE,
            Self::ReprocessCrossmatch => reprocess_crossmatch::TASK_TYPE,
            Self::RematchAliases => rematch_aliases::TASK_TYPE,
            Self::RematchTrackDesignations => rematch_track_designations::TASK_TYPE,
            Self::MigrateSnr => migrate_snr::TASK_TYPE,
            Self::MigrateFpFlux => migrate_fp_flux::TASK_TYPE,
            Self::MigrateZtfFlux => migrate_ztf_flux::TASK_TYPE,
            Self::MoveZtfBogus => move_ztf_bogus::TASK_TYPE,
            Self::TnsSync => tns_sync::TASK_TYPE,
            Self::TnsPhotometry => tns_photometry::TASK_TYPE,
        }
    }
}

impl std::fmt::Display for TaskType {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A declared kind of work.
///
/// In code rather than in the database: a task type is a piece of the release,
/// and pinning the code version pins what the task does. See the "Concepts"
/// section of the design doc.
#[derive(Debug, Clone, Copy)]
pub struct TaskSpec {
    /// Stable identifier. Never changes -- historical runs are read back by it.
    pub id: &'static str,
    pub title: &'static str,
    pub description: &'static str,
    /// Whether running it twice with the same parameters leaves the same state.
    /// Only an idempotent task can be safely requeued after a lost lease.
    pub idempotent: bool,
    /// Whether it can destroy data, and so needs the client to confirm.
    pub destructive: bool,
    /// JSON Schema for this task's parameters, for a client to render a form
    /// from.
    ///
    /// Derived from the params struct's `ToSchema`, so it cannot drift from
    /// what the API will actually accept, and the field descriptions are the
    /// doc comments already written on each field.
    pub params_schema: fn() -> serde_json::Value,
}

/// The schema of a params type, as JSON, with each `$ref` replaced by the
/// definition it names, so a client can build a form from it alone.
fn schema_of<T: utoipa::ToSchema>() -> serde_json::Value {
    let mut named = Vec::new();
    T::schemas(&mut named);
    let definitions: std::collections::HashMap<String, serde_json::Value> = named
        .into_iter()
        .filter_map(|(name, schema)| Some((name, serde_json::to_value(schema).ok()?)))
        .collect();
    let mut schema = serde_json::to_value(T::schema()).unwrap_or_else(|_| serde_json::json!({}));
    inline_refs(&mut schema, &definitions, 0);
    schema
}

/// Bounded, because a recursive type would otherwise inline forever; past the
/// limit the `$ref` is left for the client to treat as opaque.
const MAX_INLINE_DEPTH: usize = 8;

fn inline_refs(
    value: &mut serde_json::Value,
    definitions: &std::collections::HashMap<String, serde_json::Value>,
    depth: usize,
) {
    match value {
        serde_json::Value::Object(map) => {
            let target = map
                .get("$ref")
                .and_then(|r| r.as_str())
                .and_then(|r| r.strip_prefix("#/components/schemas/"))
                .and_then(|name| definitions.get(name));
            if let (Some(definition), true) = (target, depth < MAX_INLINE_DEPTH) {
                let mut definition = definition.clone();
                inline_refs(&mut definition, definitions, depth + 1);
                map.remove("$ref");
                // Keys already on the field win: its doc comment describes this
                // use of the type better than the type's own does.
                if let serde_json::Value::Object(fields) = definition {
                    for (key, field) in fields {
                        map.entry(key).or_insert(field);
                    }
                }
                return;
            }
            for field in map.values_mut() {
                inline_refs(field, definitions, depth);
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                inline_refs(item, definitions, depth);
            }
        }
        _ => {}
    }
}

// TODO: the LSST cutout retention policy (#518) as a scheduled S3 offload.

/// Every task type this release knows how to run.
pub const TASKS: &[TaskSpec] = &[
    TaskSpec {
        id: catalog_ingest::TASK_TYPE,
        title: "Ingest an archival catalog",
        description: "Download an archival catalog and insert it into MongoDB, one chunk at a \
                      time. Resumable: re-running continues from the last completed chunk.",
        idempotent: true,
        // Only with drop_existing, which the client has to ask for explicitly.
        destructive: true,
        params_schema: || schema_of::<catalog_ingest::CatalogIngestParams>(),
    },
    TaskSpec {
        id: backfill_track_elements::TASK_TYPE,
        title: "Backfill track orbital elements",
        description: "Write the eccentricity and perihelion distance next to the orbit, \
                      the residual over the rms expected from the members' sites, and the \
                      flags, of tracks stored before they were. Resumable: re-running picks \
                      up the tracks still missing them.",
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<backfill_track_elements::BackfillTrackElementsParams>(),
    },
    TaskSpec {
        id: hold_tracks_to_precision::TASK_TYPE,
        title: "Hold stored tracks to their survey's astrometric precision",
        description: "Refit every stored track the way the linker refits a new or extended \
                      one: detections beyond 5 sigma of their survey's precision are dropped \
                      one at a time or a night at a time, and a track that would lose more \
                      than a quarter of its detections, or keep fewer than 4, is deleted. \
                      Unidentified tracks over two nights are left to the two-night rule. \
                      A first or last night a week or more past the others is dropped when \
                      the linker would not attach it now. Holds the tracks lock one batch \
                      at a time. Run with dry_run first.",
        idempotent: true,
        destructive: true,
        params_schema: || schema_of::<hold_tracks_to_precision::HoldTracksToPrecisionParams>(),
    },
    TaskSpec {
        id: publish_tracks::TASK_TYPE,
        title: "Publish tracks to the track filters",
        description: "Run the active filters reading `track` over the alerts of the given \
                      tracks, whatever their age, and publish what passes on each \
                      survey's results topic. The linker does this on its own for the tracks \
                      of the last nights.",
        // A client receiving an alert again updates the candidate it already has.
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<publish_tracks::PublishTracksParams>(),
    },
    TaskSpec {
        id: stream_kowalski_alerts::TASK_TYPE,
        title: "Back-fill BOOM from a Kowalski deployment",
        description: "Stream Kowalski's ZTF_alerts into BOOM, importing alerts for objects \
                      BOOM already knows and fetching cutouts only for what was new.",
        // Unordered inserts skipping duplicates, so re-running resumes.
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<stream_kowalski_alerts::StreamKowalskiParams>(),
    },
    TaskSpec {
        id: copy_cutouts::TASK_TYPE,
        title: "Copy alert cutouts between deployments",
        description: "Copy a survey's cutout collection from one MongoDB to another, \
                      typically before repointing BOOM at new storage. Re-run with \
                      min_candid to catch up on what arrived during the first pass.",
        // Keyed on candid; duplicates are counted rather than fatal.
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<copy_cutouts::CopyCutoutsParams>(),
    },
    TaskSpec {
        id: sso_baselines::TASK_TYPE,
        title: "Fit solar system phase-curve baselines",
        description: "Fit a phase curve per object per band from ZTF detections, giving \
                      the baseline brightness that outburst detection is judged against.",
        // Upserts keyed on designation, refit from the same detections.
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<sso_baselines::SsoBaselinesParams>(),
    },
    TaskSpec {
        id: mpcorb_ingest::TASK_TYPE,
        title: "Refresh MPC orbital elements",
        description: "Rebuild MPC_orbits from the replicated MPC orbit table, or from MPCORB \
                      where there is none. The scheduler does this on its own; use this to \
                      force a refresh or validate a parse.",
        // Staged and swapped atomically, so a rerun replaces wholesale.
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<mpcorb_ingest::MpcorbIngestParams>(),
    },
    TaskSpec {
        id: propagate_orbits::TASK_TYPE,
        title: "Propagate MPC orbits to past epochs",
        description: "N-body propagation of MPC_orbits to a grid of epochs, so known \
                      objects are matched on older data. Run it before reprocessing a \
                      period; drop removes the epochs once done.",
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<propagate_orbits::PropagateOrbitsParams>(),
    },
    TaskSpec {
        id: enrich_reprocess::TASK_TYPE,
        title: "Re-run enrichment over a selection of alerts",
        description: "Select alerts, queue them, and run enrichment workers over them. \
                      Babamul is disabled and nothing is forwarded to the filter queue, \
                      so reprocessing does not re-alert anyone.",
        // Scores are recomputed from the stored alert, so re-running converges.
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<enrich_reprocess::EnrichReprocessParams>(),
    },
    TaskSpec {
        id: prepare_catalog::TASK_TYPE,
        title: "Prepare an imported collection for crossmatching",
        description: "Add ra/dec, the GeoJSON point, galactic coordinates and a 2dsphere \
                      index to a collection imported from a file, so it can be used as a \
                      crossmatch catalog.",
        // Documents that already carry coordinates are skipped unless forced,
        // and index creation is a no-op when it already exists.
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<prepare_catalog::PrepareCatalogParams>(),
    },
    TaskSpec {
        id: export_catalog::TASK_TYPE,
        title: "Export a catalog collection to files",
        description: "Write a catalog collection to gzipped CSV chunks plus a manifest, so \
                      a catalog BOOM cannot fetch again can be staged and ingested \
                      elsewhere. Reads only; writes no documents.",
        // Re-running overwrites the same files from the same collection.
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<export_catalog::ExportCatalogParams>(),
    },
    TaskSpec {
        id: link_tracks::TASK_TYPE,
        title: "Link moving-object tracks",
        description: "Find intra-night tracklets in a window of alerts and link them into \
                      tracks. With `persist` it stores each track and stamps its member \
                      alerts; with `dry_run` it reports what it would have written, which \
                      is how the thresholds get calibrated without leaving a mark.",
        // A track is identified by its members, so a repeated run extends or
        // merges what is stored rather than duplicating it.
        idempotent: true,
        // It can merge two stored tracks into one, which cannot be undone by
        // running it again.
        destructive: true,
        params_schema: || schema_of::<link_tracks::LinkTracksParams>(),
    },
    TaskSpec {
        id: backfill_detection_span::TASK_TYPE,
        title: "Backfill the activity span on existing alerts",
        description: "Write first_activity_jd, last_detection_jd and n_forced_detections \
                      onto alerts written before those fields existed. Until this has \
                      covered a collection, a counterpart search reaching into the archive \
                      reads the missing fields as null. ZTF and LSST only. Bounded by \
                      days, so run it at 31 first, which is what those searches reach \
                      back by default.",
        // The span is recomputed from the arrays stored on the aux record, so a
        // second pass writes the same values.
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<backfill_detection_span::BackfillDetectionSpanParams>(),
    },
    TaskSpec {
        id: backfill_host_galaxy::TASK_TYPE,
        title: "Backfill host galaxy associations",
        description: "Score each alerts_aux record's galaxy cross-matches and write \
                      host_galaxy. Reads the matches already stored, so run \
                      reprocess_crossmatch over the galaxy catalogs first if they were \
                      added recently.",
        // Association is a pure function of the stored cross-matches, so a
        // resumed run rewrites the same values.
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<backfill_host_galaxy::BackfillHostGalaxyParams>(),
    },
    TaskSpec {
        id: backfill_hpx::TASK_TYPE,
        title: "Backfill HEALPix indexes on existing alerts",
        description: "Write coordinates.hpx onto alerts and alerts_aux documents written \
                      before the field existed. Until this has covered a collection, MOC \
                      region queries silently miss everything in it.",
        // Only documents still missing the field are selected, and the index is
        // a pure function of the stored position.
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<backfill_hpx::BackfillHpxParams>(),
    },
    TaskSpec {
        id: repair_photometry::TASK_TYPE,
        title: "Repair out-of-order photometry timeseries",
        description: "Rewrite alerts_aux timeseries arrays that are out of order by jd, hold \
                      duplicate jds, or carry entries with a non-finite or non-numeric jd. \
                      Run with dry_run first: the repair deletes the offending points.",
        // A repaired array no longer looks broken, so a second run finds
        // nothing to do.
        idempotent: true,
        // It deletes photometry points, and does not keep a copy.
        destructive: true,
        params_schema: || schema_of::<repair_photometry::RepairPhotometryParams>(),
    },
    TaskSpec {
        id: reprocess_crossmatch::TASK_TYPE,
        title: "Reprocess crossmatches against archival catalogs",
        description: "Fill in or refresh crossmatches on a survey's alerts_aux records. \
                      Needed after adding a catalog to crossmatch config, since the \
                      scheduler only crossmatches at first insert.",
        // Each write recomputes a record's matches from the catalog as it
        // stands; watchlists use $addToSet, which is idempotent by construction.
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<reprocess_crossmatch::ReprocessCrossmatchParams>(),
    },
    TaskSpec {
        id: rematch_aliases::TASK_TYPE,
        title: "Rebuild cross-survey aliases",
        description: "Recompute the aliases linking objects across surveys from their \
                      positions with the current matching radii, and replace the stored \
                      ones. The alert workers only ever add aliases, so links made under \
                      earlier radii stay until this runs. Objects of every survey but ZTF \
                      are matched against the others, then objects left without a \
                      counterpart are emptied, which reads all of ZTF_alerts_aux. Run with \
                      dry_run first.",
        idempotent: true,
        destructive: true,
        params_schema: || schema_of::<rematch_aliases::RematchAliasesParams>(),
    },
    TaskSpec {
        id: rematch_track_designations::TASK_TYPE,
        title: "Match stored tracks to the catalog again",
        description: "Match every stored track to the current catalog the way the linker \
                      matches a new one, and update its designation: name the tracks the \
                      catalog now matches, rename those it matches to another object, and \
                      clear a name the offset limit on well-known orbits now rejects, unless \
                      some detection lies on that orbit. A name the catalog no longer finds \
                      at all is kept. names gives back names to unnamed tracks, under the \
                      same test. Writes hold the tracks lock. Run with dry_run first. \
                      The scheduler queues a run after each refresh of MPC_orbits, for the \
                      unnamed tracks near a changed orbit.",
        idempotent: true,
        destructive: true,
        params_schema: || schema_of::<rematch_track_designations::RematchTrackDesignationsParams>(),
    },
    TaskSpec {
        id: migrate_snr::TASK_TYPE,
        title: "Recompute signal-to-noise for ZTF and LSST",
        description: "Recompute snr_psf, snr_ap and (for ZTF) apFlux/apFluxErr on alerts \
                      and their lightcurves, from the stored photometry.",
        // Derived from stored photometry, never from a previous run's output.
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<migrate_snr::MigrateSnrParams>(),
    },
    TaskSpec {
        id: migrate_fp_flux::TASK_TYPE,
        title: "Migrate ZTF forced photometry to a fixed zeropoint",
        description: "Recompute psfFlux and psfFluxErr in ZTF_alerts_aux from the raw IPAC \
                      flux fields, at the fixed ZTF_ZP zeropoint.",
        // Always recomputed from the raw fields, never from the previous
        // result, so re-running converges on the same values.
        idempotent: true,
        // It overwrites derived values, but the inputs it derives from are
        // untouched, so nothing is lost that cannot be recomputed.
        destructive: false,
        params_schema: || schema_of::<migrate_fp_flux::MigrateFpFluxParams>(),
    },
    TaskSpec {
        id: migrate_ztf_flux::TASK_TYPE,
        title: "Recompute ZTF fluxes in nJy",
        description: "Recompute psfFlux, psfFluxErr, apFlux and apFluxErr of ZTF alerts, \
                      detections, non-detections and forced photometry from their \
                      magnitudes and raw fluxes, in nJy.",
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<migrate_ztf_flux::MigrateZtfFluxParams>(),
    },
    TaskSpec {
        id: move_ztf_bogus::TASK_TYPE,
        title: "Move clearly bogus ZTF objects out of the main collections",
        description: "Move ZTF objects whose every detection has a drb below max_drb and is \
                      older than min_age_days, with no known solar system object nearby, no \
                      TNS match and no counterpart in another survey, together with their \
                      alerts, to ZTF_alerts_aux_bogus and ZTF_alerts_bogus. Backfills and the \
                      API no longer see them; cutouts stay where they are. An object that is \
                      detected again later starts a new record from its alert history. Run \
                      with dry_run first.",
        idempotent: true,
        destructive: true,
        params_schema: || schema_of::<move_ztf_bogus::MoveZtfBogusParams>(),
    },
    TaskSpec {
        id: tns_sync::TASK_TYPE,
        title: "Sync the TNS collection",
        description: "Upsert TNS from the public objects files: the full file once it is \
                      due, then each hourly delta since the last one applied, refreshing \
                      cross_matches.TNS on alerts_aux records near objects that changed. \
                      Scheduled when TNS bot credentials are set.",
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<tns_sync::TnsSyncParams>(),
    },
    TaskSpec {
        id: tns_photometry::TASK_TYPE,
        title: "Fetch TNS photometry",
        description: "Fetch photometry and non-detections reported to TNS for young TNS \
                      objects matched by BOOM objects with a nearby host, into \
                      TNS_photometry. Scheduled when TNS bot credentials are set.",
        idempotent: true,
        destructive: false,
        params_schema: || schema_of::<tns_photometry::TnsPhotometryParams>(),
    },
];

pub fn find(id: &str) -> Option<&'static TaskSpec> {
    TASKS.iter().find(|t| t.id == id)
}

/// Whether a run of this type may be retried automatically.
///
/// An unknown type is treated as **not** idempotent. A run can outlive the
/// release that created it -- a task type removed or renamed in a later version
/// still has rows in `tasks` -- and re-running something this build cannot
/// even describe is exactly the case to be conservative about.
pub fn is_retryable(task_type: &str) -> bool {
    find(task_type).is_some_and(|spec| spec.idempotent)
}

/// Task types safe to requeue after a lost lease.
pub fn retryable_task_types() -> Vec<&'static str> {
    TASKS
        .iter()
        .filter(|spec| spec.idempotent)
        .map(|spec| spec.id)
        .collect()
}

fn known_types() -> String {
    TASKS.iter().map(|t| t.id).collect::<Vec<_>>().join(", ")
}

/// Check parameters against the task type, without running anything.
///
/// Called by the API at submit time so a malformed request is a 400 rather than
/// a run that fails minutes later on a worker.
pub fn validate_params(task_type: &str, params: &serde_json::Value) -> Result<(), TaskError> {
    match task_type {
        catalog_ingest::TASK_TYPE => {
            let parsed: catalog_ingest::CatalogIngestParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed
                .validate()
                .map(|_| ())
                .map_err(|e| TaskError::InvalidParams(e.to_string()))
        }
        backfill_track_elements::TASK_TYPE => {
            let parsed: backfill_track_elements::BackfillTrackElementsParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate().map_err(TaskError::InvalidParams)
        }
        hold_tracks_to_precision::TASK_TYPE => {
            let parsed: hold_tracks_to_precision::HoldTracksToPrecisionParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate().map_err(TaskError::InvalidParams)
        }
        publish_tracks::TASK_TYPE => {
            let parsed: publish_tracks::PublishTracksParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate().map_err(TaskError::InvalidParams)
        }
        stream_kowalski_alerts::TASK_TYPE => {
            let parsed: stream_kowalski_alerts::StreamKowalskiParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        copy_cutouts::TASK_TYPE => {
            let parsed: copy_cutouts::CopyCutoutsParams = serde_json::from_value(params.clone())
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        sso_baselines::TASK_TYPE => {
            let parsed: sso_baselines::SsoBaselinesParams = serde_json::from_value(params.clone())
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        mpcorb_ingest::TASK_TYPE => {
            let parsed: mpcorb_ingest::MpcorbIngestParams = serde_json::from_value(params.clone())
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        propagate_orbits::TASK_TYPE => {
            let parsed: propagate_orbits::PropagateOrbitsParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        enrich_reprocess::TASK_TYPE => {
            let parsed: enrich_reprocess::EnrichReprocessParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        prepare_catalog::TASK_TYPE => {
            let parsed: prepare_catalog::PrepareCatalogParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        reprocess_crossmatch::TASK_TYPE => {
            let parsed: reprocess_crossmatch::ReprocessCrossmatchParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        rematch_aliases::TASK_TYPE => {
            let parsed: rematch_aliases::RematchAliasesParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        rematch_track_designations::TASK_TYPE => serde_json::from_value::<
            rematch_track_designations::RematchTrackDesignationsParams,
        >(params.clone())
        .map(|_| ())
        .map_err(|e| TaskError::InvalidParams(e.to_string())),
        migrate_snr::TASK_TYPE => {
            let parsed: migrate_snr::MigrateSnrParams = serde_json::from_value(params.clone())
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        migrate_fp_flux::TASK_TYPE => {
            let parsed: migrate_fp_flux::MigrateFpFluxParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        migrate_ztf_flux::TASK_TYPE => {
            let parsed: migrate_ztf_flux::MigrateZtfFluxParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        move_ztf_bogus::TASK_TYPE => {
            let parsed: move_ztf_bogus::MoveZtfBogusParams = serde_json::from_value(params.clone())
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        export_catalog::TASK_TYPE => {
            let parsed: export_catalog::ExportCatalogParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        link_tracks::TASK_TYPE => {
            let parsed: link_tracks::LinkTracksParams = serde_json::from_value(params.clone())
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        backfill_detection_span::TASK_TYPE => {
            let parsed: backfill_detection_span::BackfillDetectionSpanParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        backfill_host_galaxy::TASK_TYPE => {
            let parsed: backfill_host_galaxy::BackfillHostGalaxyParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        backfill_hpx::TASK_TYPE => {
            let parsed: backfill_hpx::BackfillHpxParams = serde_json::from_value(params.clone())
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        repair_photometry::TASK_TYPE => {
            let parsed: repair_photometry::RepairPhotometryParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        tns_sync::TASK_TYPE => {
            let parsed: tns_sync::TnsSyncParams = serde_json::from_value(params.clone())
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        tns_photometry::TASK_TYPE => {
            let parsed: tns_photometry::TnsPhotometryParams =
                serde_json::from_value(params.clone())
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            parsed.validate_params().map_err(TaskError::InvalidParams)
        }
        other => Err(TaskError::UnknownType {
            id: other.to_string(),
            known: known_types(),
        }),
    }
}

/// Params that must not be concurrently active for a new run of this type.
///
/// Two ingests of the same catalog would race on the same collection and the
/// same chunk state, so submission is single-flight per catalog rather than per
/// task type -- ingesting 2MASS should not block ingesting NED.
pub fn single_flight_key(
    task_type: &str,
    params: &serde_json::Value,
) -> Option<mongodb::bson::Document> {
    match task_type {
        catalog_ingest::TASK_TYPE => params
            .get("catalog")
            .and_then(|c| c.as_str())
            .map(|catalog| doc! { "catalog": catalog }),
        backfill_track_elements::TASK_TYPE => Some(doc! {}),
        hold_tracks_to_precision::TASK_TYPE => Some(doc! {}),
        rematch_track_designations::TASK_TYPE => Some(doc! {}),
        publish_tracks::TASK_TYPE => Some(doc! {}),
        // One migration of a collection at a time: two concurrent runs would
        // rewrite the same documents with the same pipeline, wasting a large
        // amount of write throughput for no benefit.
        migrate_fp_flux::TASK_TYPE | migrate_ztf_flux::TASK_TYPE => Some(doc! {}),
        move_ztf_bogus::TASK_TYPE => Some(doc! {}),
        // Two imports into one BOOM would duplicate the whole stream's work,
        // and the destination is always the deployment this runs in, so there
        // is nothing to key on: one import at a time.
        stream_kowalski_alerts::TASK_TYPE => Some(doc! {}),
        // Keyed by destination and survey: two copies into one collection would
        // race, but different surveys or deployments are independent.
        copy_cutouts::TASK_TYPE => {
            let dst = params.get("dst_uri").and_then(|v| v.as_str());
            let survey = params.get("survey").and_then(|v| v.as_str());
            match (dst, survey) {
                (Some(dst), Some(survey)) => Some(doc! { "dst_uri": dst, "survey": survey }),
                _ => Some(doc! {}),
            }
        }
        // Two would upsert the same baselines from the same detections.
        sso_baselines::TASK_TYPE => Some(doc! {}),
        // One refresh at a time: two would download the same file and race on
        // the staging collection.
        mpcorb_ingest::TASK_TYPE => Some(doc! {}),
        propagate_orbits::TASK_TYPE => Some(doc! {}),
        // Keyed by survey: two reprocesses of one survey would contend for the
        // same enrichment workers and GPU, but ZTF and LSST are independent.
        enrich_reprocess::TASK_TYPE => Some(
            params
                .get("survey")
                .and_then(|s| s.as_str())
                .map(|survey| {
                    // `Survey` accepts "ZTF", "ztf" and per-survey aliases, and
                    // params are stored as sent, so the same survey reaches this
                    // key spelled several ways -- the admin page's button sends
                    // what `drift_status` returned, the task form sends the
                    // schema's value. Canonicalize, and match either spelling,
                    // or two archive-wide reprocesses run without seeing each
                    // other.
                    let canonical = serde_json::from_value::<crate::utils::enums::Survey>(
                        serde_json::Value::String(survey.to_string()),
                    )
                    .ok()
                    .map(|s| s.to_string())
                    .unwrap_or_else(|| survey.to_string());
                    doc! { "survey": { "$in": [
                        canonical.to_uppercase(),
                        canonical.to_lowercase(),
                    ] } }
                })
                .unwrap_or_default(),
        ),
        // One preparation of a collection at a time; two would rewrite the same
        // documents and race on creating the index.
        prepare_catalog::TASK_TYPE => params
            .get("catalog")
            .and_then(|c| c.as_str())
            .map(|catalog| doc! { "catalog": catalog }),
        // Keyed by survey: two runs over the same alerts_aux would fight over
        // the same records, but reprocessing ZTF and LSST at once is fine.
        reprocess_crossmatch::TASK_TYPE => Some(
            params
                .get("survey")
                .and_then(|s| s.as_str())
                .map(|survey| doc! { "survey": survey })
                .unwrap_or_default(),
        ),
        rematch_aliases::TASK_TYPE => Some(doc! {}),
        // Not keyed by survey, even though it takes one: `all` is the default
        // and rewrites the ZTF and LSST collections both, so a key on the survey
        // string would let an `all` run and a `ztf` run race over the same
        // documents. An exact-match key cannot express that overlap, so every
        // SNR migration waits for the one ahead of it.
        migrate_snr::TASK_TYPE => Some(doc! {}),
        // Not keyed on anything: persisting merges tracks by shared members
        // across the whole collection, so two runs at once could each decide a
        // different survivor for the same merge. Keyed this way the second run
        // waits in the queue rather than starting and failing on a lock.
        link_tracks::TASK_TYPE => Some(doc! {}),
        // Keyed by collection: two exports of the same one would write the same
        // files over each other.
        export_catalog::TASK_TYPE => Some(
            params
                .get("collection")
                .and_then(|v| v.as_str())
                .map(|collection| doc! { "collection": collection })
                .unwrap_or_default(),
        ),
        // Keyed by survey: two runs over one alerts collection would recompute
        // and rewrite the same spans.
        backfill_detection_span::TASK_TYPE => Some(
            params
                .get("survey")
                .and_then(|v| v.as_str())
                .map(|survey| doc! { "survey": survey })
                .unwrap_or_default(),
        ),
        // Keyed by survey: two runs over the same aux collection would rescore
        // and rewrite the same records.
        backfill_host_galaxy::TASK_TYPE => Some(
            params
                .get("survey")
                .and_then(|v| v.as_str())
                .map(|survey| doc! { "survey": survey })
                .unwrap_or_default(),
        ),
        // One per deployment: an all-surveys run and a single-survey run would
        // walk the same collections, and params cannot express that overlap.
        backfill_hpx::TASK_TYPE => Some(doc! {}),
        // Keyed by survey: two runs over the same aux collection would scan
        // and rewrite the same documents.
        repair_photometry::TASK_TYPE => Some(
            params
                .get("survey")
                .and_then(|v| v.as_str())
                .map(|survey| doc! { "survey": survey })
                .unwrap_or_default(),
        ),
        tns_sync::TASK_TYPE => Some(doc! {}),
        tns_photometry::TASK_TYPE => Some(doc! {}),
        _ => None,
    }
}

/// Run a task body by type.
///
/// The one place a task type turns into work. Adding a task means a body, an
/// arm here, an arm in [`validate_params`], and an entry in [`TASKS`].
pub async fn dispatch(
    ctx: &TaskContext,
    task_type: &str,
    params: serde_json::Value,
) -> Result<serde_json::Value, TaskError> {
    match task_type {
        catalog_ingest::TASK_TYPE => {
            let params = catalog_ingest::CatalogIngestParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            catalog_ingest::run(ctx, params).await
        }
        backfill_track_elements::TASK_TYPE => {
            let params = backfill_track_elements::BackfillTrackElementsParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            backfill_track_elements::run(ctx, params).await
        }
        hold_tracks_to_precision::TASK_TYPE => {
            let params = hold_tracks_to_precision::HoldTracksToPrecisionParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            hold_tracks_to_precision::run(ctx, params).await
        }
        publish_tracks::TASK_TYPE => {
            let params = publish_tracks::PublishTracksParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            publish_tracks::run(ctx, params).await
        }
        stream_kowalski_alerts::TASK_TYPE => {
            let params = stream_kowalski_alerts::StreamKowalskiParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            stream_kowalski_alerts::run(ctx, params).await
        }
        copy_cutouts::TASK_TYPE => {
            let params = copy_cutouts::CopyCutoutsParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            copy_cutouts::run(ctx, params).await
        }
        export_catalog::TASK_TYPE => {
            let params = export_catalog::ExportCatalogParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            export_catalog::run(ctx, params).await
        }
        link_tracks::TASK_TYPE => {
            let params = link_tracks::LinkTracksParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            link_tracks::run(ctx, params).await
        }
        backfill_detection_span::TASK_TYPE => {
            let params = backfill_detection_span::BackfillDetectionSpanParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            backfill_detection_span::run(ctx, params).await
        }
        backfill_host_galaxy::TASK_TYPE => {
            let params = backfill_host_galaxy::BackfillHostGalaxyParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            backfill_host_galaxy::run(ctx, params).await
        }
        backfill_hpx::TASK_TYPE => {
            let params = backfill_hpx::BackfillHpxParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            backfill_hpx::run(ctx, params).await
        }
        repair_photometry::TASK_TYPE => {
            let params = repair_photometry::RepairPhotometryParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            repair_photometry::run(ctx, params).await
        }
        sso_baselines::TASK_TYPE => {
            let params = sso_baselines::SsoBaselinesParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            sso_baselines::run(ctx, params).await
        }
        mpcorb_ingest::TASK_TYPE => {
            let params = mpcorb_ingest::MpcorbIngestParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            mpcorb_ingest::run(ctx, params).await
        }
        propagate_orbits::TASK_TYPE => {
            let params = propagate_orbits::PropagateOrbitsParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            propagate_orbits::run(ctx, params).await
        }
        enrich_reprocess::TASK_TYPE => {
            let params = enrich_reprocess::EnrichReprocessParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            enrich_reprocess::run(ctx, params).await
        }
        prepare_catalog::TASK_TYPE => {
            let params = prepare_catalog::PrepareCatalogParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            prepare_catalog::run(ctx, params).await
        }
        reprocess_crossmatch::TASK_TYPE => {
            let params = reprocess_crossmatch::ReprocessCrossmatchParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            reprocess_crossmatch::run(ctx, params).await
        }
        rematch_aliases::TASK_TYPE => {
            let params = rematch_aliases::RematchAliasesParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            rematch_aliases::run(ctx, params).await
        }
        rematch_track_designations::TASK_TYPE => {
            let params =
                rematch_track_designations::RematchTrackDesignationsParams::deserialize(params)
                    .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            rematch_track_designations::run(ctx, params).await
        }
        migrate_snr::TASK_TYPE => {
            let params = migrate_snr::MigrateSnrParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            migrate_snr::run(ctx, params).await
        }
        migrate_fp_flux::TASK_TYPE => {
            let params = migrate_fp_flux::MigrateFpFluxParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            migrate_fp_flux::run(ctx, params).await
        }
        migrate_ztf_flux::TASK_TYPE => {
            let params = migrate_ztf_flux::MigrateZtfFluxParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            migrate_ztf_flux::run(ctx, params).await
        }
        move_ztf_bogus::TASK_TYPE => {
            let params = move_ztf_bogus::MoveZtfBogusParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            move_ztf_bogus::run(ctx, params).await
        }
        tns_sync::TASK_TYPE => {
            let params = tns_sync::TnsSyncParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            tns_sync::run(ctx, params).await
        }
        tns_photometry::TASK_TYPE => {
            let params = tns_photometry::TnsPhotometryParams::deserialize(params)
                .map_err(|e| TaskError::InvalidParams(e.to_string()))?;
            tns_photometry::run(ctx, params).await
        }
        other => Err(TaskError::UnknownType {
            id: other.to_string(),
            known: known_types(),
        }),
    }
}

#[cfg(test)]
mod task_type_tests {
    use super::*;

    #[test]
    fn the_enum_and_the_registry_name_the_same_tasks() {
        // Two lists of task types is one too many, so this is what keeps them
        // from drifting: a type registered but missing from the enum could not
        // be submitted, and a variant with no registration would be accepted
        // at the boundary and then fail as unknown.
        let mut from_enum: Vec<&str> = TaskType::ALL.iter().map(TaskType::as_str).collect();
        let mut from_registry: Vec<&str> = TASKS.iter().map(|spec| spec.id).collect();
        from_enum.sort_unstable();
        from_registry.sort_unstable();
        assert_eq!(from_enum, from_registry);
    }

    #[test]
    fn the_wire_form_is_the_registered_id() {
        // What a client sends has to be what the registry is keyed by. The
        // variants resolve to the modules' constants, but serde derives the
        // wire form from the variant name, so the two could still disagree --
        // `MpcorbIngest` serializes as `mpcorb_ingest`, and would not if the
        // variant were spelled `MPCORBIngest`.
        for task_type in TaskType::ALL {
            let wire = serde_json::to_value(task_type).expect("serializes");
            assert_eq!(
                wire.as_str(),
                Some(task_type.as_str()),
                "{task_type:?} serializes as {wire} but is registered as {}",
                task_type.as_str()
            );
            let back: TaskType = serde_json::from_value(wire).expect("round trips");
            assert_eq!(back, task_type);
        }
    }

    #[test]
    fn an_unknown_type_is_refused_by_deserialization() {
        // The point of the enum: refused at the boundary rather than after a
        // run has been written.
        let err = serde_json::from_value::<TaskType>(serde_json::json!("drop_everything"))
            .expect_err("must not deserialize");
        assert!(
            err.to_string().contains("drop_everything"),
            "the error should name what was sent: {err}"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_task_publishes_a_schema_a_form_can_be_built_from() {
        // The admin page renders its submission form from this. A task whose
        // schema has no properties would appear in the list and then offer no
        // way to fill it in.
        for spec in TASKS {
            let schema = (spec.params_schema)();
            let properties = schema
                .get("properties")
                .and_then(|p| p.as_object())
                .unwrap_or_else(|| panic!("{} has no properties", spec.id));
            assert!(!properties.is_empty(), "{} has an empty schema", spec.id);
        }
    }

    #[test]
    fn no_schema_refers_to_a_definition_it_does_not_carry() {
        // The client has no registry to resolve a `$ref` against, so one left
        // in place turns that field into raw JSON.
        for spec in TASKS {
            let schema = (spec.params_schema)().to_string();
            assert!(!schema.contains("$ref"), "{}: {schema}", spec.id);
        }
        let schema = (find(repair_photometry::TASK_TYPE).unwrap().params_schema)();
        assert!(
            schema["properties"]["survey"]["enum"].is_array(),
            "an enum parameter arrives as its values: {schema}"
        );
    }

    #[test]
    fn a_schema_marks_the_fields_the_api_will_insist_on() {
        // `required` is what stops the form submitting something validate_params
        // would reject; catalog_ingest cannot run without a catalog.
        let schema = (find(catalog_ingest::TASK_TYPE).unwrap().params_schema)();
        let required: Vec<&str> = schema["required"]
            .as_array()
            .expect("required")
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        assert!(required.contains(&"catalog"), "{required:?}");
    }

    #[test]
    fn field_descriptions_come_from_the_doc_comments() {
        // Which is why they are worth writing: they are the form's help text.
        let schema = (find(catalog_ingest::TASK_TYPE).unwrap().params_schema)();
        let description = schema["properties"]["drop_existing"]["description"]
            .as_str()
            .expect("described");
        assert!(description.contains("start over"), "{description}");
    }

    #[test]
    fn every_registered_task_is_idempotent() {
        // Not a rule of the system -- the queue handles a non-idempotent task
        // by failing it rather than retrying -- but it is the property that
        // makes a task survive a deploy, which is most of the point. Adding one
        // without it is a deliberate choice, so make it a deliberate edit here.
        let not: Vec<&str> = TASKS
            .iter()
            .filter(|spec| !spec.idempotent)
            .map(|spec| spec.id)
            .collect();
        assert!(
            not.is_empty(),
            "these task types would be failed rather than resumed when a worker \
             goes away: {not:?}. If that is intended, update this test and say why."
        );
    }

    /// The admin page's Reprocess stale button sends what `drift_status`
    /// returned ("ztf"); the task form sends the schema's value ("ZTF"). Both
    /// deserialize, so the only symptom of them keying differently is two
    /// archive-wide reprocesses contending for one GPU.
    #[test]
    fn one_survey_is_one_key_however_it_is_spelled() {
        let key = |survey: &str| {
            single_flight_key(
                enrich_reprocess::TASK_TYPE,
                &serde_json::json!({ "survey": survey }),
            )
        };
        assert_eq!(key("ztf"), key("ZTF"));
        assert_eq!(key("ztf"), key("Ztf"));
        assert_ne!(key("ztf"), key("lsst"));
        // An alias reaches the same key as the canonical spelling.
        assert_eq!(key("wntr"), key("WINTER"));
    }

    #[test]
    fn an_unknown_task_type_is_not_retryable() {
        // A run can outlive the release that registered its type.
        assert!(!is_retryable("a_type_from_some_future_release"));
    }

    #[test]
    fn task_ids_are_unique_and_stable_looking() {
        let mut ids: Vec<&str> = TASKS.iter().map(|t| t.id).collect();
        let count = ids.len();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), count, "duplicate task id");
        for id in &ids {
            // Historical runs are read back by this string, so it wants to look
            // like an identifier rather than a sentence.
            assert!(
                id.chars().all(|c| c.is_ascii_lowercase() || c == '_'),
                "{id} is not a snake_case identifier"
            );
        }
    }

    #[test]
    fn every_registered_task_validates_and_dispatches() {
        // A type in TASKS with no arm in validate_params is a task the admin
        // page offers and the API rejects.
        for spec in TASKS {
            let err = validate_params(spec.id, &serde_json::json!({})).err();
            assert!(
                !matches!(err, Some(TaskError::UnknownType { .. })),
                "{} is registered but validate_params does not know it",
                spec.id
            );
        }
    }
}
