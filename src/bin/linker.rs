#![recursion_limit = "512"] // for large bson docs and CutoutStorage's s3 client
//! Run moving-object discovery once each ZTF night is over.
//!
//! For the night just finished, the linker reads the last
//! `linker.window_nights` nights of unassociated detections, links tracklets
//! across nights, recovers objects seen once a night with THOR over the most
//! recent `linker.thor_window_nights`, matches what it finds to the MPC
//! catalog so a known object is stored as a recovery, and stores the tracks.
//! Each run then runs the filters that read `track` over the alerts of the
//! tracks it changed, and publishes what passes on each survey's results topic.
//!
//! After publishing, on one night in `linker.recall_every_nights`, it links the
//! detections IPAC already identified over the most recent
//! `linker.recall_window_nights`, stores nothing, and logs how many of those
//! objects the search recovered. That recall says whether a change to the
//! search misses things.
//!
//! The last night it finished is recorded in the database, so a restart does
//! not search it again, and a night it could not finish is retried.
//!
//! With `linker.fast_live_every_minutes`, the fast pass alone also reruns on
//! the night in progress, when it has new detections, while the linker waits
//! for it to end.

use boom::conf::{load_dotenv, AppConfig, LinkerConfig};
use boom::utils::css::load_unreported;
use boom::utils::discovery::{
    associates_known, attach_pass, designations, held_by_tracks, known_comets, known_movers,
    load_itf, load_unknown, load_window, persist_clusters, persist_comets, persist_fast,
    persist_fast_tracklets, persist_tracks, recall, reference_epoch, satellites, thor_clusters,
    track_detections, tracklets_per_night, AttachReport, Stop, ThorSearch,
};
use boom::utils::fast::{fast_tracks, lsst_trails, FastSearch};
use boom::utils::heliolinc::{link_tracklets, Conics, LinkConfig, Track, KM_S_PER_AU_DAY};
use boom::utils::identify::{IdentifyConfig, KnownRule, MotionRule, OrbitEntry};
use boom::utils::linking::{night_of, Detection, Tracklet, TrackletConfig};
use boom::utils::mpcorb::load_catalogue;
use boom::utils::nbody::load_planets;
use boom::utils::o11y::logging::build_subscriber;
use boom::utils::sso_geometry::ZTF;
use boom::utils::track_results::TrackPublisher;
use boom::utils::tracks::{lock_is_held, site_survey, COUNTERS_COLLECTION};
use clap::Parser;
use mongodb::bson::{doc, Document};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tracing::{error, info, warn};

/// Where the last finished night is kept, in `COUNTERS_COLLECTION`.
const LAST_NIGHT_ID: &str = "linker_last_night";

/// How long to wait before trying an unfinished night again.
const RETRY_AFTER: Duration = Duration::from_secs(30 * 60);

#[derive(Parser)]
#[command(about = "Run moving-object discovery once each ZTF night is over")]
struct Cli {
    /// Path to the configuration file.
    #[arg(long, value_name = "FILE")]
    config: Option<String>,

    /// Search the most recently finished night, then exit.
    #[arg(long, default_value_t = false)]
    once: bool,

    /// Search the window ending with this night, then exit. A night is
    /// numbered as `night_of` numbers it: the integer JD at noon UTC before
    /// the UTC day it covers.
    #[arg(long)]
    night: Option<i64>,
}

/// The current Julian date.
fn now_jd() -> f64 {
    flare::Time::now().to_jd()
}

/// The last night that is over at `jd`: the latest UTC day whose
/// `run_after_utc_hour` has passed.
fn last_finished_night(jd: f64, run_after_utc_hour: u32) -> i64 {
    night_of(jd - run_after_utc_hour as f64 / 24.0)
}

/// When `night` counts as over, JD.
fn finished_at(night: i64, run_after_utc_hour: u32) -> f64 {
    night as f64 + 0.5 + run_after_utc_hour as f64 / 24.0
}

fn live(cfg: &LinkerConfig) -> LinkerConfig {
    LinkerConfig {
        window_nights: cfg.fast_window_nights,
        link: false,
        thor: false,
        attach: false,
        itf: false,
        css: false,
        ..cfg.clone()
    }
}

async fn detections_so_far(
    db: &mongodb::Database,
    cfg: &LinkerConfig,
    night: i64,
) -> Option<usize> {
    let mut count = 0;
    for survey in &cfg.surveys {
        match load_unknown(db, survey, night, night, cfg.drb, cfg.lsst_min_reliability).await {
            Ok(found) => count += found.len(),
            Err(error) => {
                error!(%error, night, %survey, "could not count the night in progress");
                return None;
            }
        }
    }
    Some(count)
}

/// The `nights` nights ending with `night`: the window's first JD and its
/// length in days.
fn window(night: i64, nights: u32) -> (f64, f64) {
    let nights = nights.max(1);
    ((night - nights as i64 + 1) as f64 + 0.5, nights as f64)
}

/// Most of CSS's rejected tracklets are noise, so a track drawn on them needs a third night.
const CSS_MIN_NIGHTS: usize = 3;

/// Tracklets linked across nights with the default search.
fn link(
    tracklets: Vec<Tracklet>,
    detections: &[Detection],
    conics: Conics,
) -> (Vec<Tracklet>, Vec<Track>, f64) {
    if tracklets.is_empty() {
        return (tracklets, Vec::new(), 0.0);
    }
    let cfg = LinkConfig {
        reference_jd: reference_epoch(&tracklets),
        ..LinkConfig::default()
    }
    .with_conics(conics);
    let tracks = link_tracklets(&tracklets, detections, &cfg);
    (tracklets, tracks, cfg.reference_jd)
}

/// The designation of each group, or none at all without a catalog.
fn known_objects(
    groups: &[Vec<i64>],
    detections: &[Detection],
    catalog: Option<&[OrbitEntry]>,
) -> Vec<Option<String>> {
    match catalog {
        Some(orbits) => designations(
            groups,
            detections,
            orbits,
            &IdentifyConfig::default(),
            &KnownRule::default(),
        ),
        None => Vec::new(),
    }
}

fn planets(
    groups: &[Vec<i64>],
    detections: &[Detection],
    cfg: &LinkerConfig,
) -> Vec<Option<&'static str>> {
    if cfg.flag_satellites {
        satellites(groups, detections)
    } else {
        Vec::new()
    }
}

/// The last night a run finished, if any.
async fn last_recorded_night(db: &mongodb::Database) -> Option<i64> {
    match db
        .collection::<Document>(COUNTERS_COLLECTION)
        .find_one(doc! { "_id": LAST_NIGHT_ID })
        .await
    {
        Ok(found) => found.and_then(|d| d.get_i64("night").ok()),
        Err(error) => {
            error!(%error, "could not read the last finished night");
            None
        }
    }
}

async fn record_night(db: &mongodb::Database, night: i64) {
    if let Err(error) = db
        .collection::<Document>(COUNTERS_COLLECTION)
        .replace_one(
            doc! { "_id": LAST_NIGHT_ID },
            doc! { "_id": LAST_NIGHT_ID, "night": night },
        )
        .upsert(true)
        .await
    {
        error!(%error, night, "could not record the finished night");
    }
}

/// Search the window ending with `night` and store what it finds.
///
/// True when the night is done: its window loaded, and every pass that stores
/// tracks stored them. A night that is not done is worth trying again.
async fn run_night(db: &mongodb::Database, cfg: &LinkerConfig, night: i64, stop: &Stop) -> bool {
    let started = Instant::now();
    // Loading and linking take minutes, all wasted if the results cannot be
    // stored, so a night waits for another run's lock before starting.
    if cfg.persist && (cfg.link || cfg.thor || cfg.fast) {
        match lock_is_held(db).await {
            Ok(false) => {}
            Ok(true) => {
                info!(night, "another run is persisting tracks, waiting for it");
                return false;
            }
            Err(error) => {
                error!(%error, "could not check the tracks lock");
                return false;
            }
        }
    }
    // One read of the catalog serves both passes. Without it every known
    // object IPAC missed would be stored as a discovery candidate, so a run
    // that should match and cannot does not store anything. Read before the
    // window, so a night waiting on a missing catalog costs one quick read.
    let (jd_start, span) = window(night, cfg.window_nights);
    let catalog = if cfg.match_known && (cfg.link || cfg.thor || cfg.fast) {
        match load_catalogue(db, jd_start + span / 2.0).await {
            Ok(orbits) if orbits.is_empty() => {
                error!("MPC_orbits is empty, so tracks cannot be matched; run mpcorb_ingest");
                return false;
            }
            Ok(orbits) => Some(orbits),
            Err(error) => {
                error!(%error, "could not read MPC_orbits, so tracks cannot be matched");
                return false;
            }
        }
    } else {
        None
    };

    info!(
        night,
        jd_start, span, "searching the window ending with this night"
    );

    let first = night - cfg.window_nights as i64 + 1;
    let mut detections = Vec::new();
    for survey in &cfg.surveys {
        match load_unknown(db, survey, first, night, cfg.drb, cfg.lsst_min_reliability).await {
            Ok(mut found) => {
                let loaded = found.len();
                if let Some(orbits) = catalog
                    .as_deref()
                    .filter(|_| cfg.reject_known && !associates_known(survey))
                {
                    let known = known_movers(&found, orbits, &MotionRule::default());
                    found.retain(|d| !known.contains(&d.id));
                }
                info!(
                    %survey,
                    detections = found.len(),
                    known = loaded - found.len(),
                    "loaded a survey's window"
                );
                detections.extend(found);
            }
            Err(error) => {
                error!(%error, night, %survey, "could not load the window");
                return false;
            }
        }
    }
    let mut submitted = Vec::new();
    if cfg.itf {
        match load_itf(db, first, night).await {
            Ok((found, tracklets)) => {
                info!(
                    detections = found.len(),
                    tracklets = tracklets.len(),
                    "loaded the ITF's window"
                );
                detections.extend(found);
                submitted.extend(tracklets);
            }
            Err(error) => {
                error!(%error, night, "could not load the ITF's window");
                return false;
            }
        }
    }
    let (mut css_detections, mut css_tracklets) = (Vec::new(), Vec::new());
    if cfg.css {
        match load_unreported(first, night, cfg.css_server.as_deref()).await {
            Ok((found, tracklets)) => {
                info!(
                    detections = found.len(),
                    tracklets = tracklets.len(),
                    "loaded the tracklets CSS never reported"
                );
                (css_detections, css_tracklets) = (found, tracklets);
            }
            Err(error) => {
                error!(%error, night, "could not load the tracklets CSS never reported");
                return false;
            }
        }
    }
    let labels = HashMap::new();
    info!(
        detections = detections.len(),
        seconds = started.elapsed().as_secs_f64(),
        "loaded the unassociated detections"
    );

    let dry_run = !cfg.persist;
    let conics = Conics::up_to(
        cfg.max_vinf_km_s / KM_S_PER_AU_DAY,
        cfg.max_unbound_rms_arcsec,
    );
    let mut done = true;
    let mut found: Vec<Vec<i64>> = Vec::new();

    // Rubin does not associate comets, so they would otherwise reach the search as unknowns.
    if let Some(orbits) = catalog.as_deref().filter(|_| !detections.is_empty()) {
        if stop.requested() {
            done = false;
        } else {
            let pass = Instant::now();
            let comets = known_comets(&detections, orbits);
            let report = persist_comets(db, &comets, &detections, dry_run, stop).await;
            done &= report.complete();
            let matched: HashSet<i64> = comets.iter().flat_map(|(_, ids)| ids).copied().collect();
            detections.retain(|d| !matched.contains(&d.id));
            submitted.retain(|t| t.ids.iter().all(|id| !matched.contains(id)));
            info!(
                comets = comets.len(),
                detections = matched.len(),
                stored = report.stored,
                unchanged = report.unchanged,
                wrote = report.ran && !dry_run,
                seconds = pass.elapsed().as_secs_f64(),
                "known comets pass done"
            );
        }
    }

    let mut linked = Vec::new();
    if cfg.link && !detections.is_empty() && stop.requested() {
        done = false;
    } else if cfg.link && !detections.is_empty() {
        let pass = Instant::now();
        let alerts: Vec<Detection> = detections
            .iter()
            .filter(|d| site_survey(d.site.as_ref()).is_some())
            .copied()
            .collect();
        let mut tracklets = tracklets_per_night(&alerts, &TrackletConfig::default());
        tracklets.extend(submitted);
        let (tracklets, tracks, reference_jd) = link(tracklets, &detections, conics);
        let groups: Vec<Vec<i64>> = tracks
            .iter()
            .map(|t| track_detections(t, &tracklets))
            .collect();
        let known = known_objects(&groups, &detections, catalog.as_deref());
        let near = planets(&groups, &detections, cfg);
        let report = persist_tracks(
            db,
            &tracks,
            &tracklets,
            reference_jd,
            &detections,
            &labels,
            &known,
            &near,
            dry_run,
            TrackletConfig::default().min_detections,
            LinkConfig::default().min_nights,
            stop,
        )
        .await;
        done &= report.complete();
        found.extend(groups);
        info!(
            tracklets = tracklets.len(),
            tracks = tracks.len(),
            known = known.iter().filter(|k| k.is_some()).count(),
            satellites = near.iter().filter(|p| p.is_some()).count(),
            stored = report.stored,
            unchanged = report.unchanged,
            wrote = report.ran && !dry_run,
            seconds = pass.elapsed().as_secs_f64(),
            "linking pass done"
        );
        linked = tracklets;
    }

    if cfg.thor && !detections.is_empty() && stop.requested() {
        done = false;
    } else if cfg.thor && !detections.is_empty() {
        let pass = Instant::now();
        let thor_first = night - cfg.thor_window_nights as i64 + 1;
        let recent: Vec<Detection> = detections
            .iter()
            .filter(|d| d.night() >= thor_first)
            .copied()
            .collect();
        let search = ThorSearch {
            conics,
            ..ThorSearch::default()
        };
        let clusters = thor_clusters(&recent, &search);
        let groups: Vec<Vec<i64>> = clusters.iter().map(|(c, _)| c.ids.clone()).collect();
        let known = known_objects(&groups, &recent, catalog.as_deref());
        let near = planets(&groups, &recent, cfg);
        let report = persist_clusters(
            db,
            &clusters,
            &recent,
            &labels,
            &known,
            &near,
            dry_run,
            search.config.min_detections,
            search.config.min_nights,
            stop,
        )
        .await;
        done &= report.complete();
        found.extend(groups);
        info!(
            detections = recent.len(),
            clusters = clusters.len(),
            known = known.iter().filter(|k| k.is_some()).count(),
            satellites = near.iter().filter(|p| p.is_some()).count(),
            stored = report.stored,
            unchanged = report.unchanged,
            wrote = report.ran && !dry_run,
            seconds = pass.elapsed().as_secs_f64(),
            "THOR pass done"
        );
    }

    if cfg.fast && !detections.is_empty() && stop.requested() {
        done = false;
    } else if cfg.fast && !detections.is_empty() {
        let pass = Instant::now();
        let fast_first = night - cfg.fast_window_nights as i64 + 1;
        let recent: Vec<Detection> = detections
            .iter()
            .filter(|d| d.night() >= fast_first)
            .copied()
            .collect();
        match lsst_trails(db, &recent).await {
            Ok(trails) => {
                let search = FastSearch {
                    min_rate_deg_per_day: cfg.fast_min_rate_deg_per_day,
                    max_rate_deg_per_day: cfg.fast_max_rate_deg_per_day,
                    dense_detections: cfg.fast_dense_detections,
                    dense_max_rate_deg_per_day: cfg.fast_dense_max_rate_deg_per_day,
                    conics,
                    lone_night: cfg.fast_single_night.then_some(night),
                    min_neo_score: cfg.fast_min_neo_score,
                    ..FastSearch::default()
                };
                let (tracks, lone) = fast_tracks(&recent, &trails, &search);
                let groups: Vec<Vec<i64>> = tracks.iter().map(|t| t.members.clone()).collect();
                let known = known_objects(&groups, &recent, catalog.as_deref());
                let near = planets(&groups, &recent, cfg);
                let report = persist_fast(
                    db,
                    &tracks,
                    &recent,
                    &labels,
                    &known,
                    &near,
                    dry_run,
                    search.min_detections,
                    search.min_nights,
                    stop,
                )
                .await;
                done &= report.complete();
                found.extend(groups);
                let lone_groups: Vec<Vec<i64>> = lone.iter().map(|t| t.ids.clone()).collect();
                let lone_known = known_objects(&lone_groups, &recent, catalog.as_deref());
                let lone_near = planets(&lone_groups, &recent, cfg);
                let lone_report = persist_fast_tracklets(
                    db,
                    &lone,
                    &recent,
                    &labels,
                    &lone_known,
                    &lone_near,
                    dry_run,
                    stop,
                )
                .await;
                done &= lone_report.complete();
                info!(
                    detections = recent.len(),
                    trailed = trails.len(),
                    tracks = tracks.len(),
                    known = known.iter().filter(|k| k.is_some()).count(),
                    stored = report.stored,
                    unchanged = report.unchanged,
                    single_night = lone.len(),
                    single_night_known = lone_known.iter().filter(|k| k.is_some()).count(),
                    single_night_stored = lone_report.stored,
                    wrote = report.ran && !dry_run,
                    seconds = pass.elapsed().as_secs_f64(),
                    "fast pass done"
                );
            }
            Err(error) => {
                error!(%error, "could not read Rubin's trail lengths for the fast pass");
                done = false;
            }
        }
    }

    if cfg.attach && !detections.is_empty() && stop.requested() {
        done = false;
    } else if cfg.attach && !detections.is_empty() {
        let pass = Instant::now();
        let since = jd_start - cfg.attach_lookback_nights as f64;
        match attach_pass(
            db,
            &found,
            &detections,
            since,
            LinkConfig::default().max_residual_arcsec,
            &ZTF,
            conics,
            dry_run,
            stop,
        )
        .await
        {
            Ok(report) => {
                done &= report.persist.complete();
                info!(
                    joined = report.joined,
                    attached = report.attached,
                    stored = report.persist.stored,
                    wrote = report.persist.ran && !dry_run,
                    seconds = pass.elapsed().as_secs_f64(),
                    "attach pass done"
                );
            }
            Err(error) => {
                error!(%error, "could not load the stored tracks to attach to");
                done = false;
            }
        }
    }

    if cfg.link && !css_tracklets.is_empty() && stop.requested() {
        done = false;
    } else if cfg.link && !css_tracklets.is_empty() {
        let pass = Instant::now();
        let since = jd_start - cfg.attach_lookback_nights as f64;
        match held_by_tracks(db, since, CSS_MIN_NIGHTS).await {
            Ok(held) => {
                let with_css: Vec<Detection> =
                    detections.iter().chain(&css_detections).copied().collect();
                let left: Vec<Tracklet> = linked
                    .into_iter()
                    .chain(css_tracklets)
                    .filter(|t| t.ids.iter().all(|id| !held.contains(id)))
                    .collect();
                let (tracklets, tracks, reference_jd) = link(left, &with_css, conics);
                let groups: Vec<Vec<i64>> = tracks
                    .iter()
                    .map(|t| track_detections(t, &tracklets))
                    .collect();
                let known = known_objects(&groups, &with_css, catalog.as_deref());
                let near = planets(&groups, &with_css, cfg);
                let report = persist_tracks(
                    db,
                    &tracks,
                    &tracklets,
                    reference_jd,
                    &with_css,
                    &labels,
                    &known,
                    &near,
                    dry_run,
                    TrackletConfig::default().min_detections,
                    CSS_MIN_NIGHTS,
                    stop,
                )
                .await;
                done &= report.complete();
                let found: Vec<Vec<i64>> = tracks
                    .iter()
                    .zip(groups)
                    .filter(|(t, _)| t.nights >= CSS_MIN_NIGHTS)
                    .map(|(_, g)| g)
                    .collect();
                let attached = if cfg.attach {
                    match attach_pass(
                        db,
                        &found,
                        &with_css,
                        since,
                        LinkConfig::default().max_residual_arcsec,
                        &ZTF,
                        conics,
                        dry_run,
                        stop,
                    )
                    .await
                    {
                        Ok(attached) => {
                            done &= attached.persist.complete();
                            attached
                        }
                        Err(error) => {
                            error!(%error, "could not load the stored tracks to attach CSS to");
                            done = false;
                            AttachReport::default()
                        }
                    }
                } else {
                    AttachReport::default()
                };
                info!(
                    tracklets = tracklets.len(),
                    tracks = tracks.len(),
                    known = known.iter().filter(|k| k.is_some()).count(),
                    satellites = near.iter().filter(|p| p.is_some()).count(),
                    stored = report.stored,
                    unchanged = report.unchanged,
                    joined = attached.joined,
                    attached = attached.attached,
                    attachments_stored = attached.persist.stored,
                    wrote = report.ran && !dry_run,
                    seconds = pass.elapsed().as_secs_f64(),
                    "CSS pass done"
                );
            }
            Err(error) => {
                error!(%error, "could not load the stored tracks CSS must leave alone");
                done = false;
            }
        }
    }

    if detections.is_empty() {
        warn!(night, "no unassociated detections in the window");
    }
    info!(
        night,
        done,
        seconds = started.elapsed().as_secs_f64(),
        "night over"
    );
    done
}

async fn report_recall(db: &mongodb::Database, cfg: &LinkerConfig, night: i64, stop: &Stop) {
    if !cfg.recall || night % cfg.recall_every_nights as i64 != 0 {
        return;
    }
    if stop.requested() {
        info!(night, "asked to stop, skipping the recall");
        return;
    }
    let pass = Instant::now();
    let (start, span) = window(night, cfg.recall_window_nights);
    match load_window(db, start, span, cfg.drb, true, None).await {
        Ok((identified, names)) => {
            let tracklets = tracklets_per_night(&identified, &TrackletConfig::default());
            let (tracklets, tracks, _) = link(tracklets, &identified, Conics::Bound);
            let r = recall(&tracks, &tracklets, &names);
            info!(
                night,
                detections = identified.len(),
                linkable = r.linkable,
                recovered = r.recovered,
                recall = r.fraction(),
                mixed_tracks = r.mixed_tracks,
                seconds = pass.elapsed().as_secs_f64(),
                "recall on objects IPAC identified"
            );
        }
        Err(error) => error!(%error, "could not load identified detections for recall"),
    }
}

/// Only tracks seen in the live window, so relinking past nights sends nothing.
async fn publish(db: &mongodb::Database, publisher: Option<&TrackPublisher>, cfg: &LinkerConfig) {
    let Some(publisher) = publisher else {
        return;
    };
    let night = match last_recorded_night(db).await {
        Some(night) => night,
        None => last_finished_night(now_jd(), cfg.run_after_utc_hour),
    };
    let (min_last_jd, _) = window(night, cfg.window_nights);
    match publisher.publish(db, min_last_jd).await {
        Ok(published) => info!(published, "ran the track filters"),
        Err(error) => error!(%error, "could not run the track filters"),
    }
}

/// Request `stop` and wake `wake` on SIGTERM or Ctrl-C.
///
/// Listening from the start, not only while waiting, so a shutdown mid-run is
/// seen between tracks and the tracks lock is released rather than left held
/// for its lease when Docker gives up and kills the process.
fn listen_for_stop(stop: Arc<Stop>, wake: Arc<Notify>) {
    use tokio::signal::unix::{signal, SignalKind};
    tokio::spawn(async move {
        match signal(SignalKind::terminate()) {
            Ok(mut terminate) => {
                tokio::select! {
                    _ = tokio::signal::ctrl_c() => {}
                    _ = terminate.recv() => {}
                }
            }
            Err(error) => {
                warn!(%error, "cannot listen for SIGTERM, so only Ctrl-C stops the linker");
                let _ = tokio::signal::ctrl_c().await;
            }
        }
        info!("asked to stop");
        stop.request();
        // A permit, so a wait that starts after this still returns at once.
        wake.notify_one();
    });
}

/// Sleep for `duration`, or until asked to stop. True when asked to stop.
async fn sleep_or_stop(duration: Duration, stop: &Stop, wake: &Notify) -> bool {
    if stop.requested() {
        return true;
    }
    tokio::select! {
        _ = tokio::time::sleep(duration) => stop.requested(),
        _ = wake.notified() => true,
    }
}

#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[tokio::main]
async fn main() {
    let (subscriber, _guard) = build_subscriber().expect("failed to build subscriber");
    tracing::subscriber::set_global_default(subscriber).expect("failed to set subscriber");
    load_dotenv();

    let stop = Arc::new(Stop::default());
    let wake = Arc::new(Notify::new());
    listen_for_stop(stop.clone(), wake.clone());

    let cli = Cli::parse();
    let config_path = cli.config.unwrap_or_else(|| "config.yaml".to_string());
    let config = AppConfig::from_path(&config_path).expect("failed to load config");
    let db = config.build_db().await.expect("failed to connect to mongo");
    let publisher = match TrackPublisher::new(&config).await {
        Ok(publisher) if config.linker.persist => Some(publisher),
        Ok(_) => None,
        Err(error) => {
            error!(%error, "could not set up the track filters");
            None
        }
    };
    let publisher = publisher.as_ref();
    let cfg = config.linker;
    if let Err(problem) = cfg.validate() {
        error!(problem, "the linker section of the config is invalid");
        std::process::exit(1);
    }
    info!(?cfg, "linker starting");
    if cfg.match_known {
        if let Err(error) = load_planets().await {
            warn!(%error, "no planetary ephemeris, so catalog matches are not checked by N-body");
        }
    }

    if let Some(night) = cli.night {
        run_night(&db, &cfg, night, &stop).await;
        publish(&db, publisher, &cfg).await;
        report_recall(&db, &cfg, night, &stop).await;
        return;
    }
    if cli.once {
        let night = last_finished_night(now_jd(), cfg.run_after_utc_hour);
        let finished = run_night(&db, &cfg, night, &stop).await;
        publish(&db, publisher, &cfg).await;
        if finished {
            record_night(&db, night).await;
        }
        report_recall(&db, &cfg, night, &stop).await;
        return;
    }

    let mut done = last_recorded_night(&db).await;
    if let Some(night) = done {
        info!(night, "resuming after the last finished night");
    }
    let live_cfg = live(&cfg);
    let live_every = (cfg.fast && cfg.fast_live_every_minutes > 0)
        .then(|| Duration::from_secs(cfg.fast_live_every_minutes as u64 * 60));
    let mut live_seen = None;
    loop {
        let night = last_finished_night(now_jd(), cfg.run_after_utc_hour);
        let wait = if done.is_some_and(|d| d >= night) {
            if live_every.is_some() {
                let seen = detections_so_far(&db, &cfg, night + 1)
                    .await
                    .map(|count| (night + 1, count));
                if seen.is_some_and(|(_, count)| count > 0) && seen != live_seen {
                    info!(night = night + 1, "fast pass over the night in progress");
                    let finished = run_night(&db, &live_cfg, night + 1, &stop).await;
                    publish(&db, publisher, &cfg).await;
                    if finished {
                        live_seen = seen;
                    }
                }
            }
            let days = (finished_at(night + 1, cfg.run_after_utc_hour) - now_jd()).max(0.0);
            info!(
                next_night = night + 1,
                wait_hours = days * 24.0,
                "waiting for the next night to end"
            );
            // A minute late, so the night is over by any clock's reckoning.
            let left = Duration::from_secs_f64(days * 86_400.0 + 60.0);
            live_every.map_or(left, |every| every.min(left))
        } else {
            let finished = run_night(&db, &cfg, night, &stop).await;
            publish(&db, publisher, &cfg).await;
            if finished {
                record_night(&db, night).await;
                done = Some(night);
                report_recall(&db, &cfg, night, &stop).await;
                continue;
            }
            info!(
                night,
                retry_minutes = RETRY_AFTER.as_secs() / 60,
                "night not finished, will try again"
            );
            RETRY_AFTER
        };
        if sleep_or_stop(wait, &stop, &wake).await {
            info!("stopping");
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// JD of 2026-09-29 00:00 UTC; night 2461312 is that UTC day.
    const SEPT_29: f64 = 2461312.5;

    #[test]
    fn test_a_night_is_over_once_its_hour_has_passed() {
        // 13:59 UTC on the 29th: Palomar's night on the 29th is not yet done.
        assert_eq!(last_finished_night(SEPT_29 + 13.99 / 24.0, 14), 2461311);
        // 14:01 UTC: it is.
        assert_eq!(last_finished_night(SEPT_29 + 14.01 / 24.0, 14), 2461312);
        // Just before midnight, the next night has not started.
        assert_eq!(last_finished_night(SEPT_29 + 23.9 / 24.0, 14), 2461312);
    }

    #[test]
    fn test_the_next_run_is_when_the_next_night_is_over() {
        let at = finished_at(2461312, 14);
        assert!((at - (SEPT_29 + 14.0 / 24.0)).abs() < 1e-9);
        assert_eq!(last_finished_night(at + 1e-6, 14), 2461312);
        assert_eq!(last_finished_night(at - 1e-6, 14), 2461311);
    }

    #[test]
    fn test_the_window_ends_with_the_night() {
        let (start, span) = window(2461312, 14);
        assert_eq!(span, 14.0);
        assert_eq!(night_of(start), 2461312 - 13);
        assert_eq!(night_of(start + span - 1e-6), 2461312);
        assert_eq!(
            night_of(start + span),
            2461313,
            "the window stops at the night"
        );
    }

    /// A database of the test's own, emptied first: the linker reads and
    /// writes shared documents (the tracks lock, the last night) that tests
    /// running in parallel would otherwise trip over.
    async fn private_db(test: &str) -> mongodb::Database {
        let db = boom::conf::get_test_db()
            .await
            .client()
            .database(&format!("boom_test_linker_{test}"));
        db.drop().await.unwrap();
        db
    }

    fn no_matching() -> LinkerConfig {
        LinkerConfig {
            match_known: false,
            ..LinkerConfig::default()
        }
    }

    #[test]
    fn test_settings_no_night_could_use_are_refused() {
        assert!(LinkerConfig::default().validate().is_ok());
        for bad in [
            LinkerConfig {
                run_after_utc_hour: 24,
                ..LinkerConfig::default()
            },
            LinkerConfig {
                window_nights: 0,
                ..LinkerConfig::default()
            },
            LinkerConfig {
                thor_window_nights: 15,
                ..LinkerConfig::default()
            },
            LinkerConfig {
                drb: 1.5,
                ..LinkerConfig::default()
            },
            LinkerConfig {
                max_vinf_km_s: -1.0,
                ..LinkerConfig::default()
            },
            LinkerConfig {
                max_unbound_rms_arcsec: 0.0,
                ..LinkerConfig::default()
            },
        ] {
            assert!(bad.validate().is_err(), "{bad:?}");
        }
    }

    /// With another run storing tracks, a night waits rather than loading and
    /// linking work it could not store, and is left unfinished to retry.
    #[tokio::test]
    async fn test_a_night_waits_for_another_runs_lock() {
        let db = private_db("busy").await;
        let other = boom::utils::tracks::acquire_lock(&db)
            .await
            .unwrap()
            .unwrap();
        assert!(!run_night(&db, &no_matching(), 2461312, &Stop::new()).await);
        boom::utils::tracks::release_lock(&db, &other)
            .await
            .unwrap();
        assert!(run_night(&db, &no_matching(), 2461312, &Stop::new()).await);
        db.drop().await.unwrap();
    }

    /// Without the catalog every known object would be stored as a discovery
    /// candidate, so the night is left unfinished instead.
    #[tokio::test]
    async fn test_a_night_without_the_catalog_is_not_finished() {
        let db = private_db("catalog").await;
        assert!(!run_night(&db, &LinkerConfig::default(), 2461312, &Stop::new()).await);
        db.drop().await.unwrap();
    }

    /// Asked to stop before storing, a night is unfinished and takes no lock.
    #[tokio::test]
    async fn test_a_stopped_night_is_not_finished() {
        let db = private_db("stop").await;
        let alerts = db.collection::<Document>("ZTF_alerts");
        for k in 0..3 {
            alerts
                .insert_one(doc! {
                    "_id": 1_000_000_i64 + k,
                    "candidate": {
                        "jd": 2461312.8 + k as f64 * 0.01, "ra": 10.0, "dec": 10.0,
                        "drb": 0.99, "isdiffpos": true,
                    },
                    "properties": { "stationary": false, "rock": false },
                })
                .await
                .unwrap();
        }
        let stop = Stop::new();
        stop.request();
        assert!(!run_night(&db, &no_matching(), 2461312, &stop).await);
        assert!(!lock_is_held(&db).await.unwrap());
        db.drop().await.unwrap();
    }
}
