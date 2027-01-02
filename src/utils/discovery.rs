//! The moving-object discovery pipeline, shared by `find_tracklets`, which runs
//! it once by hand, and `linker`, which runs it every night unattended.
//!
//! A run loads a window of ZTF detections, finds tracklets and links them
//! across nights or recovers objects tracklet-lessly with THOR, matches what it
//! finds to the MPC catalog, and stores the result as tracks.

use crate::utils::attach::{match_track, reproduced, Pool, Target};
use crate::utils::bson_number;
use crate::utils::digest2::neo_score_of;
use crate::utils::enums::Survey;
use crate::utils::fast::{lsst_trail_angles, trail_angle_offset_sigma, FastTrack, FAST_KIND};
use crate::utils::heliolinc::{
    magnitude_term, night_magnitude_spread, sky_track, test_orbits, unbound_test_orbits, v_offset,
    Conics, SkyResolution, State, Track, KM_S_PER_AU_DAY,
};
use crate::utils::identify::{
    designation_on_nbody_orbit, identify, known_tracklets, leading_designation, median,
    predict_radec, track_designation, IdentifyConfig, KnownRule, Match, MotionRule, OrbitEntry,
};
use crate::utils::linking::{
    angular_separation_deg, circular_mean_deg, find_tracklets, night_of, night_start, predict,
    Detection, Rate, Tracklet, TrackletConfig,
};
use crate::utils::mpcorb::is_comet_designation;
use crate::utils::orbit_fit::{
    fit_within, observed_minus_computed, within_precision, Observation, OrbitFit,
};
use crate::utils::spacecraft;
use crate::utils::sso_geometry::{
    OrbitalElements, Planet, Site, JUPITER, NEPTUNE, ROMAN, SATURN, URANUS, ZTF,
};
use crate::utils::stacks::{self, StackConfig, Stacked};
use crate::utils::thor;
use crate::utils::tracks::{
    acquire_lock, alerts_by_survey, commit_upsert, detection_id, itf_row, member_of, observed,
    plan_upsert, release_lock, renew_lock, site_survey, stamp_members, stamp_missing, summarise,
    survey_site, BoundFit, ItfObservation, Member, StoredOrbit, StoredTrack, UpsertPlan,
    LOCK_LEASE, LOCK_RENEW_EVERY, MAX_TWO_NIGHT_MAG_SPREAD, MAX_TWO_NIGHT_RMS_RATIO,
    MIN_ALERTS_WITH_ITF, SHARED_FOR_IDENTITY, TRACKS_COLLECTION,
};
use crate::utils::ztf_images::ztf_images;
use futures::StreamExt;
use mongodb::bson::{doc, Bson, Document};
use rayon::prelude::*;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use tracing::{error, info};

pub(crate) const ALERTS_COLLECTION: &str = "ZTF_alerts";

const TAI_MINUS_UTC_DAYS: f64 = 37.0 / 86_400.0;

const SATELLITE_RADII_DEG: [(Planet, f64); 4] =
    [(JUPITER, 2.0), (SATURN, 1.5), (URANUS, 0.5), (NEPTUNE, 0.5)];

#[derive(Debug, thiserror::Error)]
pub enum DiscoveryError {
    #[error("could not read alerts")]
    Database(#[from] mongodb::error::Error),
    #[error("an alert document is missing a field")]
    Document(#[from] mongodb::bson::document::ValueAccessError),
    #[error("could not build the search region: {0}")]
    Region(String),
    #[error("there are no alerts to search")]
    NoAlerts,
}

/// ZTF filter id as the single letter ADES wants.
pub fn ztf_band(fid: Option<i32>) -> Option<char> {
    match fid {
        Some(1) => Some('g'),
        Some(2) => Some('r'),
        Some(3) => Some('i'),
        _ => None,
    }
}

pub fn ztf_mid_exposure(jd: f64, exptime: Option<f64>) -> f64 {
    jd + exptime.unwrap_or(30.0) / 2.0 / 86_400.0
}

const KNOWN_ASSOCIATION_ARCSEC: f64 = 15.0;

/// Detections for the window, with the `ssnamenr` label when there is one.
///
/// `known` selects the detections IPAC already matched to a solar system
/// object, which is how a search is scored; otherwise the unassociated ones,
/// where anything new would be. `region` restricts to a cone of (RA, Dec,
/// radius), degrees.
pub async fn load_window(
    db: &mongodb::Database,
    jd_start: f64,
    span: f64,
    drb: f64,
    known: bool,
    region: Option<(f64, f64, f64)>,
) -> Result<(Vec<Detection>, HashMap<i64, String>), DiscoveryError> {
    let within = doc! { "$gte": 0.0, "$lt": KNOWN_ASSOCIATION_ARCSEC };
    let mut filter = doc! {
        "candidate.jd": { "$gte": jd_start, "$lt": jd_start + span },
        "candidate.drb": { "$gt": drb },
        "candidate.isdiffpos": true,
    };
    if known {
        filter.insert("candidate.ssnamenr", doc! { "$type": "string" });
        filter.insert("candidate.ssdistnr", within);
    } else {
        filter.insert("candidate.ssdistnr", doc! { "$not": within });
        // A mover lands on fresh sky each exposure, so nothing persistent sits there.
        filter.insert("properties.stationary", false);
        filter.insert("properties.rock", false);
    }
    // By HEALPix range rather than 2dsphere: that index carries no time, so it
    // scans the whole baseline in the region before the date is applied.
    if let Some((ra, dec, radius)) = region {
        let moc =
            crate::utils::moc::moc_from_cone(ra, dec, radius).map_err(DiscoveryError::Region)?;
        let region_filter =
            crate::utils::moc::moc_hpx_filter(&moc).map_err(DiscoveryError::Region)?;
        for (k, v) in region_filter {
            filter.insert(k, v);
        }
        info!(ra, dec, radius, "restricting to a cone");
    }

    let projection = doc! {
        "_id": 1,
        "candidate.jd": 1,
        "candidate.ra": 1,
        "candidate.dec": 1,
        "candidate.ssnamenr": 1,
        "candidate.magpsf": 1,
        "candidate.sigmapsf": 1,
        "candidate.fid": 1,
        "candidate.exptime": 1,
    };

    let mut cursor = db
        .collection::<Document>(ALERTS_COLLECTION)
        .find(filter)
        .projection(projection)
        .await?;

    let mut detections = Vec::new();
    let mut labels = HashMap::new();
    while let Some(doc) = cursor.next().await {
        let doc = doc?;
        let Some(detection) = detection_of(&doc) else {
            continue;
        };
        if known {
            if let Ok(name) = doc
                .get_document("candidate")
                .and_then(|c| c.get_str("ssnamenr"))
            {
                labels.insert(detection.id, name.to_string());
            }
        }
        detections.push(detection);
    }
    Ok((detections, labels))
}

/// Unassociated, fresh detections from `survey` over nights `first..=last` of its site.
pub async fn load_unknown(
    db: &mongodb::Database,
    survey: &Survey,
    first: i64,
    last: i64,
    drb: f64,
    lsst_min_reliability: f64,
) -> Result<Vec<Detection>, DiscoveryError> {
    let site = survey_site(survey);
    let start = night_start(first, site.as_ref());
    let end = night_start(last + 1, site.as_ref());
    let jd = doc! { "$gte": start, "$lt": end };
    let filter = match survey {
        Survey::Ztf => {
            let (detections, _) = load_window(db, start, end - start, drb, false, None).await?;
            return Ok(drop_repeats(detections));
        }
        Survey::Lsst => doc! {
            "candidate.jd": jd,
            "ssObjectId": null,
            "properties.rock": false,
            "properties.stationary": false,
            "candidate.reliability": { "$gte": lsst_min_reliability },
            "candidate.isDipole": { "$ne": true },
            "candidate.psfFlux": { "$gt": 0.0 },
            "candidate.pixelFlags_saturatedCenter": { "$ne": true },
            "candidate.pixelFlags_crCenter": { "$ne": true },
            "candidate.pixelFlags_bad": { "$ne": true },
            "candidate.pixelFlags_streakCenter": { "$ne": true },
            "candidate.glint_trail": { "$ne": true },
            "$or": [
                { "candidate.ndethist": { "$lte": 1 } },
                {
                    "candidate.jdstarthist": { "$type": "double" },
                    "$expr": {
                        "$lt": [{ "$subtract": ["$candidate.jd", "$candidate.jdstarthist"] }, 0.5]
                    },
                },
            ],
        },
        Survey::Decam => doc! {
            "candidate.jd": jd,
            "candidate.reliability": { "$gte": 0.5 },
            "candidate.snr": { "$gte": 5.0 },
            "candidate.stack": null,
            "properties.stationary": false,
            "properties.detection_history.n_det": { "$lte": 1 },
            "properties.sso.is_sso": { "$ne": true },
        },
        Survey::Winter => doc! {
            "candidate.jd": jd,
            "candidate.isdiffpos": true,
            "candidate.rb": { "$gte": 0.5 },
            "$expr": { "$lt": [{ "$subtract": ["$candidate.jd", "$candidate.jdstarthist"] }, 0.5] },
        },
        Survey::Roman => doc! {
            "candidate.jd": jd,
            "candidate.isdiffpos": true,
            "candidate.snr": { "$gte": 5.0 },
            "candidate.stack": null,
            "properties.stationary": false,
            "$expr": { "$and": [
                { "$gte": ["$candidate.reliability", "$candidate.reliabilityThreshold"] },
                { "$lt": [{ "$subtract": ["$candidate.jd", "$candidate.jdstarthist"] }, 0.5] },
            ] },
        },
        Survey::Askap
        | Survey::Argus
        | Survey::Jwst
        | Survey::ZtfSkydiff
        | Survey::Fritz
        | Survey::Desi
        | Survey::Sdss
        | Survey::Lamost
        | Survey::Fourmost => return Ok(Vec::new()),
    };
    let mut cursor = db
        .collection::<Document>(&format!("{survey}_alerts"))
        .find(filter)
        .projection(projection(survey))
        .await?;
    let mut detections = Vec::new();
    while let Some(doc) = cursor.next().await {
        if let Some(d) = detection_from(survey, &doc?) {
            detections.push(d);
        }
    }
    Ok(drop_repeats(detections))
}

/// The MPC's observations replicated from SBN; its ITF is the rows with status `I`.
pub const ITF_COLLECTION: &str = "mpc_obs_sbn";

const UNIX_EPOCH_JD: f64 = 2_440_587.5;
const MS_PER_DAY: f64 = 86_400_000.0;

fn itf_projection() -> Document {
    doc! { "trksub": 1, "stn": 1, "obstime": 1, "ra": 1, "dec": 1, "mag": 1, "band": 1 }
}

fn itf_observation(doc: &Document) -> Option<ItfObservation> {
    let number = |key: &str| doc.get(key).and_then(bson_number);
    let text = |key: &str| doc.get_str(key).ok().map(str::to_string);
    Some(ItfObservation {
        id: number("_id")? as i64,
        trksub: text("trksub"),
        stn: text("stn")?,
        jd: doc.get_datetime("obstime").ok()?.timestamp_millis() as f64 / MS_PER_DAY
            + UNIX_EPOCH_JD,
        ra: number("ra")?,
        dec: number("dec")?,
        mag: number("mag"),
        band: text("band"),
    })
}

/// Leaves out the sites whose own alerts are loaded already.
pub async fn load_itf(
    db: &mongodb::Database,
    first: i64,
    last: i64,
) -> Result<(Vec<Detection>, Vec<Tracklet>), DiscoveryError> {
    let at = |jd: f64| {
        Bson::DateTime(mongodb::bson::DateTime::from_millis(
            ((jd - UNIX_EPOCH_JD) * MS_PER_DAY) as i64,
        ))
    };
    // A day either side covers every longitude's night.
    let filter = doc! {
        "obstime": { "$gte": at(night_start(first, None) - 1.0), "$lt": at(night_start(last + 1, None) + 1.0) },
        "status": "I",
    };
    let mut cursor = db
        .collection::<Document>(ITF_COLLECTION)
        .find(filter)
        .projection(itf_projection())
        .await?;
    let mut detections = Vec::new();
    let mut submitted: BTreeMap<(i64, String, String), Vec<Detection>> = BTreeMap::new();
    while let Some(doc) = cursor.next().await {
        let Some(o) = itf_observation(&doc?) else {
            continue;
        };
        let d = o.detection();
        if site_survey(d.site.as_ref()).is_some() || !(first..=last).contains(&d.night()) {
            continue;
        }
        detections.push(d);
        if let Some(trksub) = o.trksub {
            submitted
                .entry((d.night(), o.stn, trksub))
                .or_default()
                .push(d);
        }
    }
    let cfg = TrackletConfig::default();
    let tracklets = submitted
        .values()
        .flat_map(|dets| find_tracklets(dets, &at_site_precision(&cfg, dets[0].site.as_ref())))
        .collect();
    Ok((detections, tracklets))
}

async fn itf_observations(
    db: &mongodb::Database,
    rows: &[i64],
) -> Result<HashMap<i64, ItfObservation>, mongodb::error::Error> {
    let mut found = HashMap::new();
    if rows.is_empty() {
        return Ok(found);
    }
    let mut cursor = db
        .collection::<Document>(ITF_COLLECTION)
        .find(doc! { "_id": { "$in": rows } })
        .projection(itf_projection())
        .await?;
    while let Some(doc) = cursor.next().await {
        if let Some(o) = itf_observation(&doc?) {
            found.insert(o.id, o);
        }
    }
    Ok(found)
}

const REPEAT_ARCSEC: f64 = 2.0;

/// DECam can send two alerts an arcsecond apart for one source in one exposure.
fn drop_repeats(mut detections: Vec<Detection>) -> Vec<Detection> {
    let second = |d: &Detection| (d.jd * 86_400.0).round() as i64;
    let tol_deg = REPEAT_ARCSEC / 3600.0;
    let mut order: Vec<usize> = (0..detections.len()).collect();
    order.sort_by(|&a, &b| {
        let (a, b) = (&detections[a], &detections[b]);
        second(a).cmp(&second(b)).then(a.dec.total_cmp(&b.dec))
    });
    let mut kept: Vec<usize> = Vec::with_capacity(order.len());
    let mut repeats = HashSet::new();
    for k in order {
        let d = &detections[k];
        let repeat = kept
            .iter()
            .rev()
            .map(|&j| &detections[j])
            .take_while(|o| second(o) == second(d) && d.dec - o.dec <= tol_deg)
            .any(|o| angular_separation_deg(d.ra, d.dec, o.ra, o.dec) <= tol_deg);
        if repeat {
            repeats.insert(d.id);
        } else {
            kept.push(k);
        }
    }
    detections.retain(|d| !repeats.contains(&d.id));
    detections
}

pub fn associates_known(survey: &Survey) -> bool {
    matches!(survey, Survey::Ztf | Survey::Lsst)
}

pub fn known_movers(
    detections: &[Detection],
    orbits: &[OrbitEntry],
    rule: &MotionRule,
) -> HashSet<i64> {
    let tracklets = tracklets_per_night(detections, &TrackletConfig::default());
    let known = known_tracklets(
        &tracklets,
        detections,
        orbits,
        &IdentifyConfig::default(),
        rule,
    );
    tracklets
        .iter()
        .zip(known)
        .filter(|(_, k)| k.is_some())
        .flat_map(|(t, _)| t.ids.iter().copied())
        .collect()
}

fn projection(survey: &Survey) -> Document {
    let (jd, mag, mag_err, band) = match survey {
        Survey::Ztf => ("jd", "magpsf", "sigmapsf", "fid"),
        Survey::Lsst => ("midpointMjdTai", "magpsf", "sigmapsf", "band"),
        Survey::Decam => ("jd", "magap", "sigmagap", "band"),
        Survey::Winter | Survey::Roman => ("jd", "magpsf", "sigmapsf", "band"),
        Survey::Askap
        | Survey::Argus
        | Survey::Jwst
        | Survey::ZtfSkydiff
        | Survey::Fritz
        | Survey::Desi
        | Survey::Sdss
        | Survey::Lamost
        | Survey::Fourmost => return doc! { "_id": 1 },
    };
    let mut projection = doc! { "_id": 1, "candidate.ra": 1, "candidate.dec": 1 };
    for field in [jd, mag, mag_err, band] {
        projection.insert(format!("candidate.{field}"), 1);
    }
    if matches!(survey, Survey::Ztf | Survey::Winter) {
        projection.insert("candidate.exptime", 1);
    }
    projection
}

fn detection_from(survey: &Survey, doc: &Document) -> Option<Detection> {
    let candidate = doc.get_document("candidate").ok()?;
    let (jd, mag, mag_err) = match survey {
        Survey::Ztf => return detection_of(doc),
        Survey::Lsst => (
            candidate.get_f64("midpointMjdTai").ok()? + 2_400_000.5 - TAI_MINUS_UTC_DAYS,
            "magpsf",
            "sigmapsf",
        ),
        Survey::Decam => (candidate.get_f64("jd").ok()?, "magap", "sigmagap"),
        Survey::Roman => {
            let jd = candidate.get_f64("jd").ok()?;
            // Its position is needed to a few hundred km, and L2 is only a guess at it.
            spacecraft::geocentric(ROMAN.mpc_code, jd)?;
            (jd, "magpsf", "sigmapsf")
        }
        Survey::Winter => (
            candidate.get_f64("jd").ok()? + candidate.get_f64("exptime").ok()? / 2.0 / 86_400.0,
            "magpsf",
            "sigmapsf",
        ),
        Survey::Askap
        | Survey::Argus
        | Survey::Jwst
        | Survey::ZtfSkydiff
        | Survey::Fritz
        | Survey::Desi
        | Survey::Sdss
        | Survey::Lamost
        | Survey::Fourmost => return None,
    };
    Some(Detection {
        id: detection_id(survey, doc.get_i64("_id").ok()?),
        jd,
        ra: candidate.get_f64("ra").ok()?,
        dec: candidate.get_f64("dec").ok()?,
        mag: candidate.get_f64(mag).ok(),
        mag_err: candidate.get_f64(mag_err).ok(),
        band: candidate
            .get_str("band")
            .ok()
            .and_then(|b| b.chars().next()),
        site: survey_site(survey),
    })
}

fn detection_of(doc: &Document) -> Option<Detection> {
    let candidate = doc.get_document("candidate").ok()?;
    Some(Detection {
        id: doc.get_i64("_id").ok()?,
        jd: ztf_mid_exposure(
            candidate.get_f64("jd").ok()?,
            candidate.get_f64("exptime").ok(),
        ),
        ra: candidate.get_f64("ra").ok()?,
        dec: candidate.get_f64("dec").ok()?,
        mag: candidate.get_f64("magpsf").ok(),
        mag_err: candidate.get_f64("sigmapsf").ok(),
        band: ztf_band(candidate.get_i32("fid").ok()),
        site: None,
    })
}

/// The most recent JD with alerts, floored to the start of that night.
pub async fn latest_night(db: &mongodb::Database) -> Result<f64, DiscoveryError> {
    let doc = db
        .collection::<Document>(ALERTS_COLLECTION)
        .find_one(doc! {})
        .sort(doc! { "candidate.jd": -1 })
        .projection(doc! { "candidate.jd": 1 })
        .await?
        .ok_or(DiscoveryError::NoAlerts)?;
    let jd = doc.get_document("candidate")?.get_f64("jd")?;
    // Nights run across a JD boundary, so step back to the preceding noon.
    Ok(night_of(jd) as f64 + 0.5)
}

fn at_site_precision(cfg: &TrackletConfig, site: Option<&Site>) -> TrackletConfig {
    let sigma = site.map_or(ZTF.astrometric_sigma_arcsec, |s| s.astrometric_sigma_arcsec);
    TrackletConfig {
        min_arc_arcsec: cfg.min_arc_arcsec * (sigma / ZTF.astrometric_sigma_arcsec).min(1.0),
        max_rms_arcsec: cfg.max_rms_arcsec.max(3.0 * sigma),
        ..cfg.clone()
    }
}

const MAX_PAIR_PARTNERS: usize = 3;
const MIN_COVERAGE: f64 = 0.2;
// An exposure with nothing this close to the path is taken not to have covered it.
const PATH_RADIUS_DEG: f64 = 0.25;

fn by_exposure(detections: &[Detection]) -> Vec<(f64, Vec<(f64, f64)>)> {
    let mut by_jd: HashMap<u64, Vec<(f64, f64)>> = HashMap::new();
    for d in detections {
        by_jd.entry(d.jd.to_bits()).or_default().push((d.dec, d.ra));
    }
    let mut exposures: Vec<_> = by_jd
        .into_iter()
        .map(|(bits, mut sky)| {
            sky.sort_by(|a, b| a.0.total_cmp(&b.0));
            (f64::from_bits(bits), sky)
        })
        .collect();
    exposures.sort_by(|a, b| a.0.total_cmp(&b.0));
    exposures
}

fn exposures_on_path(
    tracklet: &Tracklet,
    (first, last): (f64, f64),
    exposures: &[(f64, Vec<(f64, f64)>)],
) -> usize {
    let lo = exposures.partition_point(|e| e.0 < first);
    let hi = exposures.partition_point(|e| e.0 <= last);
    exposures[lo..hi]
        .iter()
        .filter(|(jd, sky)| {
            let (ra, dec) = predict(tracklet, *jd);
            let from = sky.partition_point(|p| p.0 < dec - PATH_RADIUS_DEG);
            sky[from..]
                .iter()
                .take_while(|p| p.0 <= dec + PATH_RADIUS_DEG)
                .any(|&(d, r)| angular_separation_deg(r, d, ra, dec) <= PATH_RADIUS_DEG)
        })
        .count()
}

fn without_fragments(mut tracklets: Vec<Tracklet>) -> Vec<Tracklet> {
    let mut order: Vec<usize> = (0..tracklets.len()).collect();
    order.sort_by(|&a, &b| {
        let (a, b) = (&tracklets[a], &tracklets[b]);
        b.ids
            .len()
            .cmp(&a.ids.len())
            .then(a.rms_arcsec.total_cmp(&b.rms_arcsec))
    });
    let mut claimed: HashSet<i64> = HashSet::new();
    let mut keep = vec![true; tracklets.len()];
    for k in order {
        let ids = &tracklets[k].ids;
        if ids.len() < 3 {
            continue;
        }
        if 2 * ids.iter().filter(|id| claimed.contains(id)).count() > ids.len() {
            keep[k] = false;
        } else {
            claimed.extend(ids.iter().copied());
        }
    }
    let mut keep = keep.into_iter();
    tracklets.retain(|_| keep.next().unwrap_or(true));
    tracklets
}

/// Tracklets found independently in each night the detections span.
pub fn tracklets_per_night(detections: &[Detection], cfg: &TrackletConfig) -> Vec<Tracklet> {
    let mut by_night: HashMap<(i64, Option<&str>), Vec<Detection>> = HashMap::new();
    for d in detections {
        by_night
            .entry((d.night(), d.site.map(|s| s.mpc_code)))
            .or_default()
            .push(*d);
    }
    let mut nights: Vec<_> = by_night.into_iter().collect();
    nights.sort_by_key(|(n, _)| *n);
    // Nights share nothing, and collecting in order keeps the result independent
    // of which finishes first.
    nights
        .par_iter()
        .flat_map(|((night, site), dets)| {
            let found = find_tracklets(dets, &at_site_precision(cfg, dets[0].site.as_ref()));
            let mut partners: HashMap<i64, usize> = HashMap::new();
            for id in found
                .iter()
                .filter(|t| t.ids.len() == 2)
                .flat_map(|t| &t.ids)
            {
                *partners.entry(*id).or_default() += 1;
            }
            let jd_of: HashMap<i64, f64> = dets.iter().map(|d| (d.id, d.jd)).collect();
            let exposures = by_exposure(dets);
            let found: Vec<Tracklet> = found
                .into_par_iter()
                .filter(|t| {
                    if t.ids.len() == 2 && t.ids.iter().any(|id| partners[id] > MAX_PAIR_PARTNERS) {
                        return false;
                    }
                    let span = t
                        .ids
                        .iter()
                        .map(|id| jd_of[id])
                        .fold((f64::MAX, f64::MIN), |(lo, hi), jd| {
                            (lo.min(jd), hi.max(jd))
                        });
                    t.ids.len() as f64
                        >= MIN_COVERAGE * exposures_on_path(t, span, &exposures) as f64
                })
                .collect();
            let found = without_fragments(found);
            info!(
                "night {}{}: {} detections -> {} tracklets",
                night,
                site.map(|code| format!(" at {code}")).unwrap_or_default(),
                dets.len(),
                found.len()
            );
            found
        })
        .collect()
}

/// The middle of the span `tracklets` cover, where their states are compared.
pub fn reference_epoch(tracklets: &[Tracklet]) -> f64 {
    let (lo, hi) = tracklets.iter().fold((f64::MAX, f64::MIN), |(lo, hi), t| {
        (lo.min(t.jd_ref), hi.max(t.jd_ref))
    });
    (lo + hi) / 2.0
}

/// A bound-orbit verdict with the residual that produced it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Verdict(pub BoundFit, pub Option<f64>, pub Option<StoredOrbit>);

impl Verdict {
    pub fn residual(&self) -> Option<f64> {
        self.1
    }

    /// Sort key: a confident bound orbit first, then the ones worth a look.
    pub fn rank(&self) -> (u8, f64) {
        (self.0.rank(), self.1.unwrap_or(0.0))
    }

    pub fn label(&self) -> String {
        match (self.0, self.1) {
            (BoundFit::Good, Some(r)) => format!("{r:.2}\""),
            (BoundFit::Poor, Some(r)) => format!("{r:.2}\" poor"),
            (BoundFit::None, _) => "no bound orbit".to_string(),
            _ => "ungated".to_string(),
        }
    }
}

/// How a THOR search sweeps trial orbits and grades what it finds.
#[derive(Debug, Clone)]
pub struct ThorSearch {
    pub config: thor::Config,
    /// Heliocentric distances to place trial orbits at, au.
    pub distances_au: Vec<f64>,
    /// Largest sky residual a good bound orbit may leave, arcseconds.
    pub max_residual_arcsec: f64,
    /// Largest residual a cluster may leave and still be kept as a poor fit,
    /// where one no orbit fits within `max_residual_arcsec` lands.
    pub max_poor_residual_arcsec: f64,
    /// Where the astrometry was taken from.
    pub site: Site,
    pub conics: Conics,
    /// Of the detections that measured their own, by id.
    pub rates: HashMap<i64, Rate>,
}

impl Default for ThorSearch {
    /// The search `find_tracklets --thor` runs with its default flags.
    fn default() -> Self {
        ThorSearch {
            config: thor::Config {
                min_detections: 2,
                // Two nights drop purity from 100% to 80%.
                min_nights: 3,
                ..thor::Config::default()
            },
            distances_au: vec![1.8, 2.2, 2.6, 3.0, 3.4, 4.2, 5.2, 6.5, 8.5, 11.0, 15.0],
            max_residual_arcsec: 2.0,
            max_poor_residual_arcsec: 10.0,
            site: crate::utils::sso_geometry::ZTF,
            conics: Conics::Bound,
            rates: HashMap::new(),
        }
    }
}

// Three positions fix an unbound orbit exactly, so its fit could not reject them.
const UNBOUND_MIN_NIGHTS: usize = 4;

fn resolution(cfg: &thor::Config, span_days: f64) -> SkyResolution {
    SkyResolution {
        rate_step_deg_per_day: 2.0 * cfg.max_residual_rate_deg_per_day,
        max_rate_deg_per_day: cfg.max_offset_deg / (2.0 * span_days),
        // A drift a t^2 scatters by a L^2 / (6 sqrt 5) about its best line over L days.
        curvature_deg_per_day2: cfg.max_rms_arcsec / 3600.0 * 6.0 * 5f64.sqrt()
            / (span_days * span_days),
    }
}

/// How well one orbit explains positions that come with rates, and which of
/// them it is through. A passer-by that joined the cluster is left out, where
/// enough remain without it.
fn grade_moving(
    cluster: thor::Cluster,
    moving: &[Stacked],
    search: &ThorSearch,
) -> Option<(thor::Cluster, Verdict)> {
    let (near, far) = search
        .distances_au
        .iter()
        .fold((f64::INFINITY, 0.0), |(a, b), &r| (r.min(a), r.max(b)));
    let cfg = StackConfig {
        distances_au: (near, far),
        ..Default::default()
    };
    let nights = |set: &[Stacked]| {
        let seen: HashSet<i64> = set.iter().map(|s| s.detection.night()).collect();
        seen.len()
    };
    let least = search.config.min_detections.max(3);
    let mut set = moving.to_vec();
    let mut track = stacks::fit(&set, &cfg);
    while set.len() > least && track.as_ref().is_none_or(|t| t.excess() > cfg.max_excess) {
        let without = |k: usize| {
            let mut fewer = set.clone();
            fewer.remove(k);
            let track = (nights(&fewer) >= search.config.min_nights)
                .then(|| stacks::fit(&fewer, &cfg))??;
            Some((fewer, track))
        };
        let Some((fewer, better)) = (0..set.len())
            .filter_map(without)
            .min_by(|a, b| a.1.excess().total_cmp(&b.1.excess()))
        else {
            break;
        };
        (set, track) = (fewer, Some(better));
    }
    let track = track?;
    let orbit = track.orbit.as_ref()?;
    let rms = orbit.rms_arcsec;
    let verdict = if track.excess() <= cfg.max_excess && rms <= search.max_residual_arcsec {
        Verdict(BoundFit::Good, Some(rms), Some(orbit_of(orbit)))
    } else if rms <= search.max_poor_residual_arcsec {
        Verdict(BoundFit::Poor, Some(rms), None)
    } else {
        return None;
    };
    let cluster = thor::Cluster {
        ids: set.iter().map(|s| s.detection.id).collect(),
        nights: nights(&set),
        ..cluster
    };
    Some((cluster, verdict))
}

/// Recover objects without tracklets, sweeping trial orbits over sky patches,
/// and keep the clusters one orbit reproduces.
///
/// A trial orbit only governs the detections near where it sits -- beyond a
/// couple of degrees the co-moving frame no longer applies -- so the sky is
/// divided into patches and each is searched with its own orbits. One orbit at
/// the center of a whole night's coverage governs almost nothing.
pub fn thor_clusters(
    detections: &[Detection],
    search: &ThorSearch,
) -> Vec<(thor::Cluster, Verdict)> {
    let cfg = &search.config;
    if detections.is_empty() {
        return Vec::new();
    }
    let (lo, hi) = detections
        .iter()
        .fold((f64::MAX, f64::MIN), |(a, b), d| (a.min(d.jd), b.max(d.jd)));
    let epoch = 0.5 * (lo + hi);
    let steps = (((hi - lo) / 0.5).ceil() as usize).max(2);
    let sample: Vec<f64> = (0..=steps)
        .map(|k| lo + (hi - lo) * k as f64 / steps as f64)
        .collect();
    let unbound = match search.conics {
        Conics::Unbound {
            vinf_au_per_day, ..
        } if hi > lo => Some((
            vinf_au_per_day,
            resolution(cfg, hi - lo),
            thor::Config {
                min_nights: cfg.min_nights.max(UNBOUND_MIN_NIGHTS),
                ..cfg.clone()
            },
        )),
        _ => None,
    };
    let unbound_orbits = AtomicUsize::new(0);

    // Four grids, each shifted half a patch in RA, Dec or both. A single grid
    // cuts objects on its boundaries in half, leaving each part below
    // `min_detections`; with the shifts, any object spanning less than half a
    // patch lies wholly inside one patch of at least one grid. The copies this
    // makes are dropped by the deduplication after the orbit-fit gate.
    let patch_deg = cfg.max_offset_deg;
    let mut patches: HashMap<(u8, i64, i64), Vec<Detection>> = HashMap::new();
    for d in detections {
        for (grid, (ox, oy)) in [(0.0, 0.0), (0.5, 0.0), (0.0, 0.5), (0.5, 0.5)]
            .into_iter()
            .enumerate()
        {
            let dy = (d.dec / patch_deg + oy).floor() as i64;
            // One RA cut per band, off the band center rather than each
            // detection's own dec, or the same RA lands in different patches at
            // either edge of the band. Equal-area, so bands narrow to the poles.
            let band_dec = ((dy as f64 - oy + 0.5) * patch_deg).clamp(-89.9, 89.9);
            let scale = band_dec.to_radians().cos().max(0.05);
            let bins = ((360.0 * scale / patch_deg).round() as i64).max(1);
            // rem_euclid closes the band into a ring, so RA 0/360 is not a seam.
            let dx = ((d.ra * bins as f64 / 360.0 + ox).floor() as i64).rem_euclid(bins);
            patches.entry((grid as u8, dx, dy)).or_default().push(*d);
        }
    }
    let patches: Vec<Vec<Detection>> = patches
        .into_values()
        .filter(|v| v.len() >= cfg.min_detections)
        .collect();
    info!(
        "{} sky patches of {:.1} deg over 4 offset grids, {} trial distances each",
        patches.len(),
        patch_deg,
        search.distances_au.len()
    );

    let started = std::time::Instant::now();
    let clusters: Vec<(thor::Cluster, State)> = patches
        .par_iter()
        .flat_map(|patch| {
            // On the circle: a patch straddling RA 0 would otherwise center on
            // 180 and put every trial orbit on the far side of the sky.
            let Some(ra0) = circular_mean_deg(patch.iter().map(|d| d.ra)) else {
                return Vec::new();
            };
            // Declination does not wrap, so its mean is the ordinary one.
            let dec0 = patch.iter().map(|d| d.dec).sum::<f64>() / patch.len() as f64;
            let mut seeds: Vec<(State, &thor::Config)> =
                test_orbits(ra0, dec0, epoch, &search.distances_au)
                    .into_iter()
                    .map(|(state, _r)| (state, cfg))
                    .collect();
            if let Some((vinf, res, unbound_cfg)) = &unbound {
                let nights: HashSet<i64> = patch.iter().map(|d| d.night()).collect();
                if nights.len() >= unbound_cfg.min_nights {
                    let extra = unbound_test_orbits(ra0, dec0, epoch, *vinf, res);
                    unbound_orbits.fetch_add(extra.len(), Ordering::Relaxed);
                    seeds.extend(extra.into_iter().map(|state| (state, unbound_cfg)));
                }
            }
            // A telescope at L2 sees a trial orbit arcminutes from where the Earth does.
            let mut views: BTreeMap<Option<&str>, (Option<Site>, Vec<Detection>)> = BTreeMap::new();
            for d in patch {
                let code = spacecraft::code(d.site.as_ref());
                let site = d.site.filter(|_| code.is_some());
                let view = views.entry(code).or_insert((site, Vec::new()));
                view.1.push(*d);
            }
            let mut found = Vec::new();
            for (state, cfg) in seeds {
                let mut projected = Vec::new();
                for (site, seen) in views.values() {
                    let Some((ra, dec)) = sky_track(&state, epoch, &sample, site.as_ref()) else {
                        continue;
                    };
                    let jd = sample.clone();
                    let track = thor::TestOrbitTrack { jd, ra, dec };
                    projected.extend(thor::project(seen, &search.rates, &track, cfg));
                }
                // The trial orbit seeds the fit: it is near the truth by
                // construction, which is why the cluster formed around it.
                found.extend(
                    thor::cluster(&projected, cfg)
                        .into_iter()
                        .map(|c| (c, state)),
                );
            }
            found
        })
        .collect();

    info!(
        "{} clusters from {} detections over {} patches in {:.1}s",
        clusters.len(),
        detections.len(),
        patches.len(),
        started.elapsed().as_secs_f64()
    );
    if let Some((vinf, _, _)) = unbound {
        info!(
            "{} unbound trial orbits up to {:.0} km/s",
            unbound_orbits.into_inner(),
            vinf * KM_S_PER_AU_DAY
        );
    }

    // Gate on how well one orbit reproduces the cluster's own positions, as the
    // tracklet path does. Two points cannot constrain six parameters, so those
    // pass through ungated and are reported separately rather than counted as
    // though the astrometry had vouched for them.
    let by_id: HashMap<i64, &Detection> = detections.iter().map(|d| (d.id, d)).collect();
    let gate_start = std::time::Instant::now();
    let mut scored: Vec<(thor::Cluster, Verdict)> = clusters
        .into_par_iter()
        .filter_map(|(c, seed)| {
            let seen = || c.ids.iter().filter_map(|id| by_id.get(id).copied());
            let moving: Option<Vec<Stacked>> = seen()
                .map(|d| {
                    let site = Some(d.site.unwrap_or(search.site));
                    let detection = Detection { site, ..*d };
                    let rate = *search.rates.get(&d.id)?;
                    Some(Stacked { detection, rate })
                })
                .collect();
            if let Some(moving) = moving {
                return grade_moving(c, &moving, search);
            }
            let obs: Vec<Observation> = seen()
                .map(|d| Observation {
                    jd: d.jd,
                    ra: d.ra,
                    dec: d.dec,
                    site: d.site.unwrap_or(search.site),
                })
                .collect();
            if obs.len() < 3 {
                return Some((c, Verdict(BoundFit::Ungated, None, None)));
            }
            // Screened against the looser gate, since a poor fit is still kept,
            // and converged if it passes it, so the residual it is ranked and
            // persisted on is the orbit's rather than where the fit stopped.
            let conics = match search.conics {
                Conics::Unbound { .. } if c.nights >= UNBOUND_MIN_NIGHTS => search.conics,
                _ => Conics::Bound,
            };
            match fit_within(&obs, &seed, epoch, search.max_poor_residual_arcsec, conics) {
                None => Some((c, Verdict(BoundFit::None, None, None))),
                Some(fit) if fit.rms_arcsec <= search.max_residual_arcsec => Some((
                    c,
                    Verdict(BoundFit::Good, Some(fit.rms_arcsec), Some(orbit_of(&fit))),
                )),
                Some(fit) if fit.rms_arcsec <= search.max_poor_residual_arcsec => {
                    Some((c, Verdict(BoundFit::Poor, Some(fit.rms_arcsec), None)))
                }
                Some(_) => None,
            }
        })
        .collect();

    // Best-fitting first, so an overlapping cluster keeps the detections the
    // astrometry supports. Ungated pairs rank last.
    scored.sort_by(|a, b| {
        let (ka, kb) = (a.1.rank(), b.1.rank());
        ka.0.cmp(&kb.0)
            .then(ka.1.partial_cmp(&kb.1).unwrap_or(std::cmp::Ordering::Equal))
            .then(b.0.ids.len().cmp(&a.0.ids.len()))
    });
    let mut claimed: HashSet<i64> = HashSet::new();
    let mut kept: Vec<(thor::Cluster, Verdict)> = Vec::new();
    for (c, r) in scored {
        // Sharing this many detections with something already kept makes the two
        // one track downstream, where the later one would extend the earlier and
        // overwrite its verdict. Best-ranked first, so the one dropped is worse.
        let shared = c.ids.iter().filter(|id| claimed.contains(id)).count();
        if shared >= SHARED_FOR_IDENTITY {
            continue;
        }
        claimed.extend(c.ids.iter().copied());
        kept.push((c, r));
    }
    info!(
        "{} clusters survive the orbit fit and deduplication in {:.1}s",
        kept.len(),
        gate_start.elapsed().as_secs_f64()
    );
    kept
}

pub const WELL_KNOWN_UNCERTAINTY: u8 = 2;

/// The cataloged object each group of detections is, if any, in the order of
/// `groups`.
///
/// Every detection in a group is matched against the catalog, and the group
/// takes a designation only under `rule`: a single detection near some
/// cataloged orbit is too often chance.
pub fn designations(
    groups: &[Vec<i64>],
    detections: &[Detection],
    orbits: &[OrbitEntry],
    identify_cfg: &IdentifyConfig,
    rule: &KnownRule,
) -> Vec<Option<String>> {
    let wanted: HashSet<i64> = groups.iter().flatten().copied().collect();
    let mut members: Vec<Detection> = detections
        .iter()
        .filter(|d| wanted.contains(&d.id))
        .copied()
        .collect();
    members.sort_by_key(|d| d.id);
    let matches = identify(&members, orbits, identify_cfg);
    let by_detection: HashMap<i64, &Match> = matches.iter().map(|m| (m.detection_id, m)).collect();
    let found: Vec<Vec<&Match>> = groups
        .iter()
        .map(|group| {
            group
                .iter()
                .filter_map(|id| by_detection.get(id).copied())
                .collect()
        })
        .collect();
    let mut known: Vec<Option<String>> = groups
        .iter()
        .zip(&found)
        .map(|(group, found)| track_designation(found, group.len(), rule))
        .collect();
    let named: HashSet<&str> = known.iter().flatten().map(String::as_str).collect();
    let well_known: HashSet<String> = orbits
        .iter()
        .filter(|o| o.uncertainty.is_some_and(|u| u <= WELL_KNOWN_UNCERTAINTY))
        .filter(|o| named.contains(o.designation.as_str()))
        .map(|o| o.designation.clone())
        .collect();
    for (k, found) in known.iter_mut().zip(&found) {
        let too_far = k
            .as_ref()
            .filter(|d| well_known.contains(*d))
            .is_some_and(|d| {
                let offsets: Vec<f64> = found
                    .iter()
                    .filter(|m| &m.designation == d)
                    .map(|m| m.separation_arcsec)
                    .collect();
                median(&offsets).is_some_and(|o| o > rule.max_offset_arcsec)
            });
        if too_far {
            *k = None;
        }
    }
    let leaders: Vec<Option<&str>> = known
        .iter()
        .zip(&found)
        .map(|(k, found)| {
            k.is_none()
                .then(|| leading_designation(found).map(|(designation, _)| designation))
                .flatten()
        })
        .collect();
    let by_id: HashMap<i64, &Detection> = members.iter().map(|d| (d.id, d)).collect();
    let refined = confirm_on_nbody(groups, &leaders, orbits, &by_id, identify_cfg, rule);
    for (k, r) in known.iter_mut().zip(refined) {
        if k.is_none() {
            *k = r;
        }
    }

    let unnamed: HashSet<i64> = groups
        .iter()
        .zip(&known)
        .filter(|(_, k)| k.is_none())
        .flat_map(|(group, _)| group.iter().copied())
        .collect();
    let near_earth: Vec<OrbitEntry> = orbits
        .iter()
        .filter(|o| o.elements.q < NEAR_EARTH_Q_AU && !is_comet_designation(&o.designation))
        .cloned()
        .collect();
    if unnamed.is_empty() || near_earth.is_empty() {
        return known;
    }
    let unnamed_members: Vec<Detection> = members
        .iter()
        .filter(|d| unnamed.contains(&d.id))
        .copied()
        .collect();
    let wide = IdentifyConfig {
        match_radius_arcsec: NEAR_EARTH_MATCH_ARCSEC,
        comet_match_radius_arcsec: None,
        ..identify_cfg.clone()
    };
    let near = identify(&unnamed_members, &near_earth, &wide);
    let by_detection: HashMap<i64, &Match> = near.iter().map(|m| (m.detection_id, m)).collect();
    let leaders: Vec<Option<&str>> = groups
        .iter()
        .zip(&known)
        .map(|(group, k)| {
            let found: Vec<&Match> = group
                .iter()
                .filter_map(|id| by_detection.get(id).copied())
                .collect();
            k.is_none()
                .then(|| leading_designation(&found).map(|(designation, _)| designation))
                .flatten()
        })
        .collect();
    let refined = confirm_on_nbody(groups, &leaders, &near_earth, &by_id, identify_cfg, rule);
    for (k, r) in known.iter_mut().zip(refined) {
        if k.is_none() {
            *k = r;
        }
    }
    known
}

/// Two-body from the catalog epoch can miss an object passing near Earth by hundreds of arcseconds.
const NEAR_EARTH_MATCH_ARCSEC: f64 = 1800.0;
const NEAR_EARTH_Q_AU: f64 = 1.3;

fn confirm_on_nbody(
    groups: &[Vec<i64>],
    leaders: &[Option<&str>],
    orbits: &[OrbitEntry],
    by_id: &HashMap<i64, &Detection>,
    identify_cfg: &IdentifyConfig,
    rule: &KnownRule,
) -> Vec<Option<String>> {
    let wanted: HashSet<&str> = leaders.iter().flatten().copied().collect();
    if wanted.is_empty() {
        return vec![None; groups.len()];
    }
    let elements: HashMap<&str, OrbitalElements> = orbits
        .iter()
        .filter(|o| wanted.contains(o.designation.as_str()))
        .map(|o| (o.designation.as_str(), o.elements))
        .collect();
    groups
        .par_iter()
        .zip(leaders.par_iter())
        .map(|(group, leader)| {
            let designation = (*leader)?;
            let detections: Vec<&Detection> = group
                .iter()
                .filter_map(|id| by_id.get(id).copied())
                .collect();
            designation_on_nbody_orbit(
                &detections,
                group.len(),
                designation,
                elements.get(designation)?,
                identify_cfg,
                rule,
            )
        })
        .collect()
}

const COMET_MATCH_ARCSEC: f64 = 15.0;

/// The detections of each cataloged comet, by designation.
pub fn known_comets(detections: &[Detection], orbits: &[OrbitEntry]) -> Vec<(String, Vec<i64>)> {
    let comets: Vec<OrbitEntry> = orbits
        .iter()
        .filter(|o| is_comet_designation(&o.designation))
        .cloned()
        .collect();
    if comets.is_empty() || detections.is_empty() {
        return Vec::new();
    }
    let cfg = IdentifyConfig {
        match_radius_arcsec: COMET_MATCH_ARCSEC,
        ..IdentifyConfig::default()
    };
    let mut by_comet: BTreeMap<String, Vec<i64>> = BTreeMap::new();
    for m in identify(detections, &comets, &cfg) {
        by_comet
            .entry(m.designation)
            .or_default()
            .push(m.detection_id);
    }
    by_comet
        .into_iter()
        .map(|(designation, mut ids)| {
            ids.sort_unstable();
            (designation, ids)
        })
        .collect()
}

pub fn satellites(groups: &[Vec<i64>], detections: &[Detection]) -> Vec<Option<&'static str>> {
    let by_id: HashMap<i64, &Detection> = detections.iter().map(|d| (d.id, d)).collect();
    groups
        .iter()
        .map(|group| {
            let members: Vec<&Detection> = group
                .iter()
                .filter_map(|id| by_id.get(id).copied())
                .collect();
            if members.is_empty() {
                return None;
            }
            SATELLITE_RADII_DEG
                .iter()
                .find(|(planet, radius)| {
                    members.iter().all(|d| {
                        let (ra, dec) = predict_radec(&planet.elements_at(d.jd), d.jd);
                        angular_separation_deg(d.ra, d.dec, ra, dec) <= *radius
                    })
                })
                .map(|(planet, _)| planet.name)
        })
        .collect()
}

/// The detections a linked track is made of, ascending.
pub fn track_detections(track: &Track, tracklets: &[Tracklet]) -> Vec<i64> {
    let mut ids: Vec<i64> = track
        .members
        .iter()
        .flat_map(|&m| tracklets[m].ids.iter().copied())
        .collect();
    ids.sort_unstable();
    ids.dedup();
    ids
}

/// What a persisting pass wrote.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct PersistReport {
    /// Whether the pass held the tracks lock, or was a dry run. A pass that
    /// found another one writing stores nothing.
    pub ran: bool,
    /// Whether the pass stopped early: asked to stop, or it lost the lock.
    pub interrupted: bool,
    /// Tracks that could not be resolved, stored or stamped.
    pub failed: usize,
    pub stored: usize,
    /// Of `stored`, tracks re-found exactly as they were and left alone.
    pub unchanged: usize,
    pub stamped: u64,
    /// Stored ids absorbed by merges.
    pub absorbed: usize,
}

impl PersistReport {
    /// Whether the pass did everything it set out to, so a run that stores
    /// nightly can count the night done.
    pub fn complete(&self) -> bool {
        self.ran && !self.interrupted && self.failed == 0
    }
}

/// A request to stop, shared between whatever receives the signal and the
/// passes it should end.
///
/// A pass checks it between tracks, so a stop never cuts a write in half and
/// the tracks lock is always released. It also records whether a pass is
/// writing, so a signal handler can tell whether exiting at once would leave
/// the lock held.
#[derive(Debug)]
pub struct Stop {
    requested: AtomicBool,
    writing: AtomicBool,
}

impl Stop {
    pub const fn new() -> Self {
        Stop {
            requested: AtomicBool::new(false),
            writing: AtomicBool::new(false),
        }
    }

    /// Ask every pass to stop. True when one is writing and will stop at the
    /// next track; false when nothing holds the lock and exiting is safe.
    pub fn request(&self) -> bool {
        self.requested.store(true, Ordering::Relaxed);
        self.writing.load(Ordering::Relaxed)
    }

    pub fn requested(&self) -> bool {
        self.requested.load(Ordering::Relaxed)
    }
}

impl Default for Stop {
    fn default() -> Self {
        Stop::new()
    }
}

/// One thing a pass found, ready to be stored as a track.
struct Candidate {
    members: Vec<i64>,
    fit: (BoundFit, Option<f64>),
    orbit: Option<StoredOrbit>,
}

fn orbit_of(fit: &OrbitFit) -> StoredOrbit {
    StoredOrbit {
        epoch_jd: fit.epoch_jd,
        pos: fit.state.pos,
        vel: fit.state.vel,
    }
}

/// The residual a good fit is held to on every pass.
const GOOD_RESIDUAL_ARCSEC: f64 = 2.0;

/// `plan` without the members its orbit does not reproduce, when that orbit
/// was fitted on only some of them, and with the verdict refitted on the rest.
/// A member with no position to check is kept.
async fn keep_reproduced(
    db: &mongodb::Database,
    plan: UpsertPlan,
    run: &HashMap<i64, &Detection>,
    stored: &HashMap<i64, Detection>,
) -> Result<UpsertPlan, mongodb::error::Error> {
    let (plan, refit) = plan.within_own_reach();
    let Some(fitted_on) = plan.bound_fit_detections else {
        return Ok(plan);
    };
    if plan.bound_fit.as_deref() != Some(BoundFit::Good.as_str())
        || (fitted_on >= plan.n_detections && !refit)
    {
        return Ok(plan);
    }
    let found = member_detections(db, &plan.members, run, stored).await?;
    let itf_detections: Vec<Detection> = plan.itf.iter().map(ItfObservation::detection).collect();
    let observations: Vec<Observation> = found
        .iter()
        .flatten()
        .chain(&itf_detections)
        .map(|d| Observation {
            jd: d.jd,
            ra: d.ra,
            dec: d.dec,
            site: d.site.unwrap_or(ZTF),
        })
        .collect();
    let best = plan
        .seeds
        .iter()
        .filter_map(|(orbit, rms)| {
            let seed = State {
                pos: orbit.pos,
                vel: orbit.vel,
            };
            let (verdicts, fit) = reproduced(
                &observations,
                &seed,
                orbit.epoch_jd,
                rms.unwrap_or(0.0),
                GOOD_RESIDUAL_ARCSEC,
            )?;
            let mut verdicts = verdicts.into_iter();
            let (mut members, mut epochs, mut dropped) = (Vec::new(), Vec::new(), Vec::new());
            for ((member, epoch), position) in plan.members.iter().zip(&plan.epochs).zip(&found) {
                if position.is_none() || verdicts.next().unwrap_or(true) {
                    members.push(member.clone());
                    epochs.push(*epoch);
                } else {
                    dropped.push(member.clone());
                }
            }
            let itf: Vec<ItfObservation> = plan
                .itf
                .iter()
                .filter(|_| verdicts.next().unwrap_or(true))
                .cloned()
                .collect();
            let summary = summarise(&observed(&members, &epochs, &itf));
            Some((members, epochs, itf, dropped, summary, fit))
        })
        .max_by(
            |(.., (n_a, nights_a, ..), fit_a), (.., (n_b, nights_b, ..), fit_b)| {
                (n_a, nights_a)
                    .cmp(&(n_b, nights_b))
                    .then(fit_b.rms_arcsec.total_cmp(&fit_a.rms_arcsec))
            },
        );
    let Some((
        members,
        epochs,
        itf,
        dropped,
        (n_detections, n_nights, arc_days, first_jd, last_jd),
        fit,
    )) = best
    else {
        return Ok(if refit { plan.without_fit() } else { plan });
    };
    Ok(UpsertPlan {
        members,
        epochs,
        itf,
        n_detections,
        n_nights,
        arc_days,
        first_jd,
        last_jd,
        bound_fit_residual_arcsec: Some(fit.rms_arcsec),
        bound_fit_detections: Some(fit.n_obs as i32),
        orbit: Some(orbit_of(&fit)),
        dropped,
        unchanged_since: None,
        ..plan
    })
}

pub fn held_to_precision(plan: &UpsertPlan) -> bool {
    // Dropping one of an unidentified two-night track's few detections lets almost any orbit through.
    plan.orbit.is_some()
        && plan.unchanged_since.is_none()
        && plan.kind.as_deref() != Some(FAST_KIND)
        && !(plan.n_nights == 2 && plan.designation.is_none())
        && plan.bound_fit.as_deref() == Some(BoundFit::Good.as_str())
}

pub async fn hold_to_precision(
    db: &mongodb::Database,
    plan: UpsertPlan,
    run: &HashMap<i64, &Detection>,
    stored: &HashMap<i64, Detection>,
) -> Result<Option<UpsertPlan>, mongodb::error::Error> {
    let Some(orbit) = plan.orbit.filter(|_| held_to_precision(&plan)) else {
        return Ok(Some(plan));
    };
    let found = member_detections(db, &plan.members, run, stored).await?;
    let itf_detections: Vec<Detection> = plan.itf.iter().map(ItfObservation::detection).collect();
    let observations: Vec<Observation> = found
        .iter()
        .flatten()
        .chain(&itf_detections)
        .map(|d| Observation {
            jd: d.jd,
            ra: d.ra,
            dec: d.dec,
            site: d.site.unwrap_or(ZTF),
        })
        .collect();
    let seed = State {
        pos: orbit.pos,
        vel: orbit.vel,
    };
    let Some((verdicts, fit)) = within_precision(&observations, &seed, orbit.epoch_jd) else {
        return Ok(None);
    };
    let mut verdicts = verdicts.into_iter();
    let (mut members, mut epochs, mut dropped) = (Vec::new(), Vec::new(), plan.dropped.clone());
    for ((member, epoch), position) in plan.members.iter().zip(&plan.epochs).zip(&found) {
        if position.is_none() || verdicts.next().unwrap_or(true) {
            members.push(member.clone());
            epochs.push(*epoch);
        } else {
            dropped.push(member.clone());
        }
    }
    let itf: Vec<ItfObservation> = plan
        .itf
        .iter()
        .filter(|_| verdicts.next().unwrap_or(true))
        .cloned()
        .collect();
    let (n_detections, n_nights, arc_days, first_jd, last_jd) =
        summarise(&observed(&members, &epochs, &itf));
    Ok(Some(UpsertPlan {
        members,
        epochs,
        itf,
        n_detections,
        n_nights,
        arc_days,
        first_jd,
        last_jd,
        bound_fit_residual_arcsec: Some(fit.rms_arcsec),
        bound_fit_detections: Some(fit.n_obs as i32),
        orbit: Some(orbit_of(&fit)),
        dropped,
        ..plan
    }))
}

/// The detection behind each of `members`, from the run or else its alert, and
/// `None` for one with neither.
async fn member_detections(
    db: &mongodb::Database,
    members: &[Member],
    run: &HashMap<i64, &Detection>,
    stored: &HashMap<i64, Detection>,
) -> Result<Vec<Option<Detection>>, mongodb::error::Error> {
    let ids: Vec<i64> = members
        .iter()
        .map(|(survey, id)| detection_id(survey, *id))
        .collect();
    let at_hand = |id: &i64| run.get(id).map(|d| **d).or_else(|| stored.get(id).copied());
    let elsewhere: Vec<Member> = members
        .iter()
        .zip(&ids)
        .filter(|&(_, id)| at_hand(id).is_none())
        .map(|(m, _)| m.clone())
        .collect();
    let loaded = load_positions(db, &elsewhere).await?;
    Ok(ids
        .iter()
        .map(|id| at_hand(id).or_else(|| loaded.get(id).copied()))
        .collect())
}

pub async fn member_residuals(
    db: &mongodb::Database,
    track: &StoredTrack,
) -> Result<Vec<Option<[f64; 2]>>, mongodb::error::Error> {
    let Some(orbit) = track.orbit else {
        return Ok(Vec::new());
    };
    let state = State {
        pos: orbit.pos,
        vel: orbit.vel,
    };
    let found =
        member_detections(db, &track.member_keys(), &HashMap::new(), &HashMap::new()).await?;
    Ok(found
        .iter()
        .map(|d| {
            let d = d.as_ref()?;
            let obs = Observation {
                jd: d.jd,
                ra: d.ra,
                dec: d.dec,
                site: d.site.unwrap_or(ZTF),
            };
            observed_minus_computed(&state, orbit.epoch_jd, &obs).map(|(ra, dec)| [ra, dec])
        })
        .collect())
}

/// `plan` with the spread of its nightly magnitudes under its orbit, over every
/// member, including those of the tracks it extends. Skipped for a plan that
/// writes nothing.
pub async fn with_mag_spread(
    db: &mongodb::Database,
    mut plan: UpsertPlan,
    run: &HashMap<i64, &Detection>,
    stored: &HashMap<i64, Detection>,
) -> Result<UpsertPlan, mongodb::error::Error> {
    let Some(orbit) = plan.orbit.filter(|_| plan.unchanged_since.is_none()) else {
        return Ok(plan);
    };
    let found = member_detections(db, &plan.members, run, stored).await?;
    let itf_detections: Vec<Detection> = plan.itf.iter().map(ItfObservation::detection).collect();
    let detections: Vec<&Detection> = found.iter().flatten().chain(&itf_detections).collect();
    let state = State {
        pos: orbit.pos,
        vel: orbit.vel,
    };
    plan.mag_spread = night_magnitude_spread(&state, orbit.epoch_jd, &detections);
    Ok(plan)
}

pub async fn with_ztf_images(
    db: &mongodb::Database,
    mut plan: UpsertPlan,
    run: &HashMap<i64, &Detection>,
    stored: &HashMap<i64, Detection>,
) -> Result<UpsertPlan, mongodb::error::Error> {
    if plan.unchanged_since.is_some() {
        return Ok(plan);
    }
    plan.ztf_images = None;
    let Some(orbit) = plan.orbit.filter(|_| plan.designation.is_none()) else {
        return Ok(plan);
    };
    let state = State {
        pos: orbit.pos,
        vel: orbit.vel,
    };
    let ztf: Vec<Member> = plan
        .members
        .iter()
        .filter(|(survey, _)| matches!(survey, Survey::Ztf))
        .cloned()
        .collect();
    let found = member_detections(db, &ztf, run, stored).await?;
    let mut reduced: Vec<f64> = found
        .iter()
        .flatten()
        .filter_map(|d| {
            Some(d.mag? + v_offset(d.band) - magnitude_term(&state, orbit.epoch_jd, d.jd)?)
        })
        .collect();
    if reduced.is_empty() {
        return Ok(plan);
    }
    reduced.sort_by(f64::total_cmp);
    plan.ztf_images = ztf_images(
        db,
        &state,
        orbit.epoch_jd,
        plan.first_jd,
        plan.last_jd,
        reduced[reduced.len() / 2],
        &ztf.iter().map(|(_, id)| *id).collect(),
    )
    .await?;
    Ok(plan)
}

/// Positions of `members` from their alerts, by detection id.
pub async fn load_positions(
    db: &mongodb::Database,
    members: &[Member],
) -> Result<HashMap<i64, Detection>, mongodb::error::Error> {
    let mut positions = HashMap::new();
    for (survey, ids) in alerts_by_survey(members) {
        for chunk in ids.chunks(10_000) {
            let mut cursor = db
                .collection::<Document>(&format!("{survey}_alerts"))
                .find(doc! { "_id": { "$in": chunk } })
                .projection(projection(&survey))
                .await?;
            while let Some(doc) = cursor.next().await {
                if let Some(d) = detection_from(&survey, &doc?) {
                    positions.insert(d.id, d);
                }
            }
        }
    }
    Ok(positions)
}

/// Store each track under a durable id and stamp it onto its member alerts.
///
/// `known` is parallel to `tracks`, or empty when tracks were not matched to
/// the catalog. Stops between tracks once `stop` is set.
#[allow(clippy::too_many_arguments)]
pub async fn persist_tracks(
    db: &mongodb::Database,
    tracks: &[Track],
    tracklets: &[Tracklet],
    reference_jd: f64,
    detections: &[Detection],
    labels: &HashMap<i64, String>,
    known: &[Option<String>],
    planets: &[Option<&'static str>],
    dry_run: bool,
    min_detections: usize,
    min_nights: usize,
    stop: &Stop,
) -> PersistReport {
    let candidates = tracks.iter().map(|track| Candidate {
        members: track_detections(track, tracklets),
        // None means too few points to constrain an orbit; anything that
        // survived with a residual already passed the gate.
        fit: match track.residual_arcsec {
            Some(r) => (BoundFit::Good, Some(r)),
            None => (BoundFit::Ungated, None),
        },
        orbit: track.residual_arcsec.map(|_| StoredOrbit {
            epoch_jd: reference_jd,
            pos: track.state.pos,
            vel: track.state.vel,
        }),
    });
    persist(
        db,
        "tracks",
        None,
        candidates,
        detections,
        labels,
        known,
        planets,
        dry_run,
        &HashMap::new(),
        (min_detections, min_nights),
        stop,
    )
    .await
}

/// Store each THOR cluster the same way a linked track is stored.
///
/// The bound-fit verdict goes with it: a cluster no bound orbit reproduces is
/// the interesting one, and persisting it as though it were clean would lose
/// exactly what makes it worth looking at. `known` is parallel to `clusters`,
/// or empty when clusters were not matched to the catalog. Stops between
/// clusters once `stop` is set.
#[allow(clippy::too_many_arguments)]
pub async fn persist_clusters(
    db: &mongodb::Database,
    clusters: &[(thor::Cluster, Verdict)],
    detections: &[Detection],
    labels: &HashMap<i64, String>,
    known: &[Option<String>],
    planets: &[Option<&'static str>],
    dry_run: bool,
    min_detections: usize,
    min_nights: usize,
    stop: &Stop,
) -> PersistReport {
    let candidates = clusters.iter().map(|(cluster, verdict)| Candidate {
        members: cluster.ids.clone(),
        fit: (verdict.0, verdict.residual()),
        orbit: verdict.2,
    });
    persist(
        db,
        "THOR clusters",
        None,
        candidates,
        detections,
        labels,
        known,
        planets,
        dry_run,
        &HashMap::new(),
        (min_detections, min_nights),
        stop,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn persist_fast(
    db: &mongodb::Database,
    tracks: &[FastTrack],
    detections: &[Detection],
    labels: &HashMap<i64, String>,
    known: &[Option<String>],
    planets: &[Option<&'static str>],
    dry_run: bool,
    min_detections: usize,
    min_nights: usize,
    stop: &Stop,
) -> PersistReport {
    let candidates = tracks.iter().map(|track| Candidate {
        members: track.members.clone(),
        fit: (BoundFit::Good, Some(track.fit.rms_arcsec)),
        orbit: Some(orbit_of(&track.fit)),
    });
    persist(
        db,
        "fast tracks",
        Some(FAST_KIND),
        candidates,
        detections,
        labels,
        known,
        planets,
        dry_run,
        &HashMap::new(),
        (min_detections, min_nights),
        stop,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub async fn persist_fast_tracklets(
    db: &mongodb::Database,
    tracklets: &[Tracklet],
    detections: &[Detection],
    labels: &HashMap<i64, String>,
    known: &[Option<String>],
    planets: &[Option<&'static str>],
    dry_run: bool,
    stop: &Stop,
) -> PersistReport {
    let candidates = tracklets.iter().map(|t| Candidate {
        members: t.ids.clone(),
        fit: (BoundFit::Ungated, None),
        orbit: None,
    });
    persist(
        db,
        "fast tracklets",
        Some(FAST_KIND),
        candidates,
        detections,
        labels,
        known,
        planets,
        dry_run,
        &HashMap::new(),
        (2, 1),
        stop,
    )
    .await
}

pub async fn persist_comets(
    db: &mongodb::Database,
    comets: &[(String, Vec<i64>)],
    detections: &[Detection],
    dry_run: bool,
    stop: &Stop,
) -> PersistReport {
    let candidates = comets.iter().map(|(_, ids)| Candidate {
        members: ids.clone(),
        fit: (BoundFit::Ungated, None),
        orbit: None,
    });
    let known: Vec<Option<String>> = comets.iter().map(|(d, _)| Some(d.clone())).collect();
    persist(
        db,
        "known comets",
        None,
        candidates,
        detections,
        &HashMap::new(),
        &known,
        &[],
        dry_run,
        &HashMap::new(),
        (1, 1),
        stop,
    )
    .await
}

/// Also holds a track drawing on the ITF, whose tracklets can join an alert's by chance.
pub fn fails_two_night_rule(plan: &UpsertPlan, kind: Option<&str>) -> bool {
    (plan.n_nights == 2 || !plan.itf.is_empty())
        && plan.designation.is_none()
        && kind != Some(FAST_KIND)
        && (plan.rms_ratio().unwrap_or(0.0) > MAX_TWO_NIGHT_RMS_RATIO
            || plan.mag_spread.unwrap_or(0.0) > MAX_TWO_NIGHT_MAG_SPREAD)
}

/// Store each candidate as a track, holding the tracks lock throughout.
///
/// One at a time rather than in bulk: identity is decided against what is
/// already stored, so two tracks of the same object in one run must see each
/// other's writes. The lock is renewed as the pass goes and released however
/// it ends, including when `stop` cuts it short, so a shutdown never leaves it
/// held for its lease.
#[allow(clippy::too_many_arguments)]
async fn persist(
    db: &mongodb::Database,
    what: &str,
    kind: Option<&str>,
    candidates: impl Iterator<Item = Candidate>,
    detections: &[Detection],
    labels: &HashMap<i64, String>,
    known: &[Option<String>],
    planets: &[Option<&'static str>],
    dry_run: bool,
    stored: &HashMap<i64, Detection>,
    (min_detections, min_nights): (usize, usize),
    stop: &Stop,
) -> PersistReport {
    let mut report = PersistReport::default();
    if stop.requested() {
        report.interrupted = true;
        return report;
    }
    // Marked before the lock is taken, so a signal handler never exits between
    // taking it and a pass that would have released it.
    stop.writing.store(true, Ordering::Relaxed);
    let lock = if dry_run {
        None
    } else {
        match acquire_lock(db).await {
            Ok(Some(lock)) => Some(lock),
            Ok(None) => {
                error!("another run is persisting tracks, not writing");
                stop.writing.store(false, Ordering::Relaxed);
                return report;
            }
            Err(e) => {
                error!("could not take the tracks lock: {}", e);
                stop.writing.store(false, Ordering::Relaxed);
                return report;
            }
        }
    };
    report.ran = true;
    let mut renewed = std::time::Instant::now();
    let by_id: HashMap<i64, &Detection> = detections.iter().map(|d| (d.id, d)).collect();
    let mut off_orbit = 0;
    for (
        i,
        Candidate {
            members,
            fit,
            orbit,
        },
    ) in candidates.enumerate()
    {
        if stop.requested() {
            info!("asked to stop, leaving the rest of the {} unstored", what);
            report.interrupted = true;
            break;
        }
        if let Some(lock) = &lock {
            if renewed.elapsed() >= LOCK_RENEW_EVERY {
                match renew_lock(db, lock).await {
                    Ok(true) => renewed = std::time::Instant::now(),
                    Ok(false) => {
                        error!(
                            "lost the tracks lock, leaving the rest of the {} unstored",
                            what
                        );
                        report.interrupted = true;
                        break;
                    }
                    // The lease outlasts a few failed renewals, but not so many
                    // that it could lapse while this pass is still writing.
                    Err(e) if renewed.elapsed() < LOCK_LEASE / 2 => {
                        error!("could not renew the tracks lock: {}", e)
                    }
                    Err(e) => {
                        error!(
                            "could not renew the tracks lock before its lease could lapse, leaving the rest of the {} unstored: {}",
                            what, e
                        );
                        report.interrupted = true;
                        break;
                    }
                }
            }
        }
        let found: Vec<&Detection> = members
            .iter()
            .filter_map(|id| by_id.get(id).copied().or_else(|| stored.get(id)))
            .collect();
        if found.len() != members.len() {
            error!(
                "one of the {} references detections not in this run, skipping",
                what
            );
            continue;
        }
        let (elsewhere, alerts): (Vec<&Detection>, Vec<&Detection>) =
            found.iter().copied().partition(|d| member_of(d).is_none());
        let keys: Vec<Member> = alerts.iter().filter_map(|d| member_of(d)).collect();
        if !elsewhere.is_empty() && keys.len() < MIN_ALERTS_WITH_ITF {
            continue;
        }
        let rows: Vec<i64> = elsewhere.iter().filter_map(|d| itf_row(d.id)).collect();
        let itf: Vec<ItfObservation> = match itf_observations(db, &rows).await {
            Ok(mut by_row) => elsewhere
                .iter()
                .filter_map(|d| match itf_row(d.id) {
                    Some(row) => by_row.remove(&row),
                    None => Some(ItfObservation {
                        id: d.id,
                        trksub: None,
                        stn: d.site?.mpc_code.to_string(),
                        jd: d.jd,
                        ra: d.ra,
                        dec: d.dec,
                        mag: d.mag,
                        band: d.band.map(String::from),
                    }),
                })
                .collect(),
            Err(e) => {
                error!("could not read the ITF rows of one of the {}: {}", what, e);
                report.failed += 1;
                continue;
            }
        };
        let jds: Vec<f64> = alerts.iter().map(|d| d.jd).collect();
        // A track of a known object records the designation, which is what tells
        // a consumer this is a recovery rather than a discovery candidate. The
        // survey's own label comes first, then the catalog match.
        let designation = members
            .iter()
            .find_map(|id| labels.get(id))
            .map(|l| crate::utils::mpcorb::normalize_ztf_ssnamenr(l).unwrap_or_else(|| l.clone()))
            .or_else(|| known.get(i).cloned().flatten());
        let near_planet = planets.get(i).copied().flatten().map(str::to_string);
        let plan = match plan_upsert(
            db,
            &keys,
            &jds,
            &itf,
            designation,
            near_planet,
            Some(fit),
            orbit,
        )
        .await
        {
            Ok(plan) => match kind {
                Some(kind) => plan.with_kind(kind),
                None => plan,
            },
            Err(e) => {
                error!("could not resolve one of the {}: {}", what, e);
                report.failed += 1;
                continue;
            }
        };
        let plan = match keep_reproduced(db, plan, &by_id, stored).await {
            Ok(plan) => plan,
            Err(e) => {
                error!(
                    "could not check one of the {} against its orbit: {}",
                    what, e
                );
                report.failed += 1;
                continue;
            }
        };
        let plan = match hold_to_precision(db, plan, &by_id, stored).await {
            Ok(Some(plan)) => plan,
            Ok(None) => {
                info!(
                    "dropping one of the {}: its orbit leaves too many detections beyond their astrometric precision",
                    what
                );
                continue;
            }
            Err(e) => {
                error!(
                    "could not check one of the {} against its astrometric precision: {}",
                    what, e
                );
                report.failed += 1;
                continue;
            }
        };
        let plan = match plan.within_own_reach() {
            (plan, true) => plan.without_fit(),
            (plan, false) => plan,
        };
        let plan = match with_mag_spread(db, plan, &by_id, stored).await {
            Ok(plan) => plan,
            Err(e) => {
                error!(
                    "could not load the magnitudes of one of the {}: {}",
                    what, e
                );
                report.failed += 1;
                continue;
            }
        };
        let plan = match with_ztf_images(db, plan, &by_id, stored).await {
            Ok(plan) => plan,
            Err(e) => {
                error!(
                    "could not read the ZTF images along one of the {}: {}",
                    what, e
                );
                report.failed += 1;
                continue;
            }
        };
        off_orbit += plan.dropped.len();
        let plan = match kind
            .filter(|k| *k == FAST_KIND)
            .and_then(|_| neo_score_of(&found))
        {
            Some(score) => plan.with_neo_score(score.noid),
            None => plan,
        };
        let plan = match kind.filter(|k| *k == FAST_KIND) {
            Some(_) => match lsst_trail_angles(db, &found).await {
                Ok(angles) => match trail_angle_offset_sigma(&found, &angles) {
                    Some(sigma) => plan.with_trail_angle_offset_sigma(sigma),
                    None => plan,
                },
                Err(e) => {
                    error!(
                        "could not read the trail angles of one of the {}: {}",
                        what, e
                    );
                    report.failed += 1;
                    continue;
                }
            },
            None => plan,
        };
        if !plan.meets(min_detections, min_nights) {
            info!(
                "dropping a track: {} detections over {} nights after {} contested detection(s) were left with another track and {} were off its orbit",
                plan.n_detections,
                plan.n_nights,
                plan.contested.len(),
                plan.dropped.len()
            );
            continue;
        }
        if fails_two_night_rule(&plan, kind) {
            info!(
                "dropping an unidentified track {}: residual {:.1} times the astrometric precision, nightly magnitudes {:.1} apart",
                if plan.itf.is_empty() { "over two nights" } else { "drawing on the ITF" },
                plan.rms_ratio().unwrap_or(0.0),
                plan.mag_spread.unwrap_or(0.0)
            );
            continue;
        }
        let unchanged = plan.unchanged_since.is_some();
        let superseded = plan.superseded.clone();
        let count = |report: &mut PersistReport| {
            report.stored += 1;
            report.unchanged += unchanged as usize;
            report.absorbed += superseded.len();
        };
        if dry_run {
            info!("would store {}", plan.describe());
            count(&mut report);
            // A real run stamps nothing new on a track it leaves unchanged.
            if !unchanged {
                report.stamped += plan.members.len() as u64;
            }
            continue;
        }
        match commit_upsert(db, plan).await {
            Ok(up) => {
                count(&mut report);
                if !superseded.is_empty() {
                    info!("track {} absorbed {}", up.track.id, superseded.join(", "));
                }
                // An unchanged track's members were stamped when it was written;
                // only one whose stamp failed then is written again.
                let stamped = if unchanged {
                    stamp_missing(db, &up.track).await
                } else {
                    stamp_members(db, &up.track).await
                };
                match stamped {
                    Ok(n) => report.stamped += n,
                    Err(e) => {
                        error!("could not stamp {}: {}", up.track.id, e);
                        report.failed += 1;
                    }
                }
            }
            Err(e) => {
                error!("could not store one of the {}: {}", what, e);
                report.failed += 1;
            }
        }
    }
    if let Some(lock) = &lock {
        if let Err(e) = release_lock(db, lock).await {
            error!("could not release the tracks lock: {}", e);
        }
    }
    stop.writing.store(false, Ordering::Relaxed);
    info!(
        "{} {} {} ({} unchanged, {} failed), stamped {} alerts, absorbed {} superseded ids, left {} detections off their orbits",
        if dry_run {
            "dry run: would store"
        } else {
            "stored"
        },
        report.stored,
        what,
        report.unchanged,
        report.failed,
        report.stamped,
        report.absorbed,
        off_orbit
    );
    report
}

pub async fn load_targets(
    db: &mongodb::Database,
    since_jd: f64,
    until_jd: f64,
) -> Result<(Vec<Target>, HashSet<i64>), DiscoveryError> {
    let mut cursor = db
        .collection::<StoredTrack>(TRACKS_COLLECTION)
        .find(doc! { "last_jd": { "$gte": since_jd } })
        .await?;
    let mut stored = Vec::new();
    while cursor.advance().await? {
        if let Ok(t) = cursor.deserialize_current() {
            stored.push(t);
        }
    }
    let claimed: HashSet<i64> = stored
        .iter()
        .flat_map(|t| {
            t.member_keys()
                .into_iter()
                .map(|(survey, id)| detection_id(&survey, id))
                .chain(t.itf.iter().map(|o| o.detection().id))
        })
        .collect();
    let fitted: Vec<&StoredTrack> = stored
        .iter()
        .filter(|t| {
            t.first_jd <= until_jd
                && t.orbit.is_some()
                && t.bound_fit.as_deref() == Some(BoundFit::Good.as_str())
        })
        .collect();
    let wanted: Vec<Member> = fitted.iter().flat_map(|t| t.member_keys()).collect();
    let positions = load_positions(db, &wanted).await?;
    let targets = fitted
        .into_iter()
        .filter_map(|t| {
            let orbit = t.orbit?;
            let members: Vec<Detection> = t
                .member_keys()
                .iter()
                .filter_map(|(survey, id)| positions.get(&detection_id(survey, *id)).copied())
                .chain(t.itf.iter().map(ItfObservation::detection))
                .collect();
            (members.len() == t.members.len() + t.itf.len()).then(|| Target {
                id: t.id.clone(),
                state: State {
                    pos: orbit.pos,
                    vel: orbit.vel,
                },
                epoch_jd: orbit.epoch_jd,
                members,
            })
        })
        .collect();
    Ok((targets, claimed))
}

pub async fn held_by_tracks(
    db: &mongodb::Database,
    since_jd: f64,
    min_nights: usize,
) -> Result<HashSet<i64>, DiscoveryError> {
    let mut cursor = db
        .collection::<StoredTrack>(TRACKS_COLLECTION)
        .find(doc! {
            "last_jd": { "$gte": since_jd },
            "n_nights": { "$gte": min_nights as i64 },
        })
        .await?;
    let mut held = HashSet::new();
    while cursor.advance().await? {
        if let Ok(t) = cursor.deserialize_current() {
            held.extend(
                t.member_keys()
                    .into_iter()
                    .map(|(survey, id)| detection_id(&survey, id)),
            );
            held.extend(t.itf.iter().map(|o| o.detection().id));
        }
    }
    Ok(held)
}

#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct AttachReport {
    pub persist: PersistReport,
    pub joined: usize,
    pub attached: usize,
}

#[allow(clippy::too_many_arguments)]
pub async fn attach_pass(
    db: &mongodb::Database,
    found: &[Vec<i64>],
    detections: &[Detection],
    since_jd: f64,
    gate_arcsec: f64,
    site: &Site,
    conics: Conics,
    dry_run: bool,
    stop: &Stop,
) -> Result<AttachReport, DiscoveryError> {
    let until_jd = detections.iter().map(|d| d.jd).fold(f64::MIN, f64::max);
    let (targets, claimed) = load_targets(db, since_jd, until_jd).await?;
    let by_id: HashMap<i64, Detection> = detections.iter().map(|d| (d.id, *d)).collect();
    let stored: HashMap<i64, Detection> = targets
        .iter()
        .flat_map(|t| t.members.iter().map(|d| (d.id, *d)))
        .collect();
    let in_found: HashSet<i64> = found.iter().flatten().copied().collect();
    let mut report = AttachReport::default();
    let mut candidates = Vec::new();
    let joined = |target: &Target, extra: &mut dyn Iterator<Item = i64>, fit: &OrbitFit| {
        let mut members: Vec<i64> = target.members.iter().map(|d| d.id).chain(extra).collect();
        members.sort_unstable();
        members.dedup();
        Candidate {
            members,
            fit: (BoundFit::Good, Some(fit.rms_arcsec)),
            orbit: Some(orbit_of(fit)),
        }
    };

    for group in found {
        let dets: Vec<Detection> = group
            .iter()
            .filter_map(|id| by_id.get(id).copied())
            .collect();
        if dets.len() != group.len() {
            continue;
        }
        if let Some((target, fit)) = match_track(&targets, &dets, site, gate_arcsec, conics) {
            report.joined += 1;
            candidates.push(joined(target, &mut group.iter().copied(), &fit));
        }
    }

    let mut pool = Pool::new(
        detections
            .iter()
            .filter(|d| !claimed.contains(&d.id) && !in_found.contains(&d.id))
            .copied(),
        site,
    );
    let mut order: Vec<&Target> = targets.iter().collect();
    order.sort_by(|a, b| b.members.len().cmp(&a.members.len()).then(a.id.cmp(&b.id)));
    for target in order {
        if let Some((extra, fit)) = pool.attach(target, site, gate_arcsec, conics) {
            report.attached += extra.len();
            candidates.push(joined(target, &mut extra.iter().map(|d| d.id), &fit));
        }
    }

    report.persist = persist(
        db,
        "attachments",
        None,
        candidates.into_iter(),
        detections,
        &HashMap::new(),
        &[],
        &[],
        dry_run,
        &stored,
        (1, 1),
        stop,
    )
    .await;
    Ok(report)
}

/// How much of what a search could have found it did find, against labels.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub struct Recall {
    /// Labeled objects with tracklets on at least two nights: what linking
    /// can reach.
    pub linkable: usize,
    /// Of those, the ones a track drawn from that object alone recovered.
    pub recovered: usize,
    /// Tracks whose detections belong to one labeled object.
    pub pure_tracks: usize,
    /// Tracks drawing on more than one labeled object.
    pub mixed_tracks: usize,
}

impl Recall {
    /// Recovered over linkable, as a fraction; zero when nothing was linkable.
    pub fn fraction(&self) -> f64 {
        if self.linkable == 0 {
            0.0
        } else {
            self.recovered as f64 / self.linkable as f64
        }
    }
}

/// Score linked `tracks` against the `labels` their detections carry.
pub fn recall(tracks: &[Track], tracklets: &[Tracklet], labels: &HashMap<i64, String>) -> Recall {
    let label_of = |t: &Tracklet| t.ids.iter().find_map(|id| labels.get(id));
    let mut nights: HashMap<&String, HashSet<i64>> = HashMap::new();
    for t in tracklets {
        if let Some(name) = label_of(t) {
            nights.entry(name).or_default().insert(t.night());
        }
    }
    let linkable: HashSet<&String> = nights
        .into_iter()
        .filter(|(_, n)| n.len() >= 2)
        .map(|(name, _)| name)
        .collect();

    let mut report = Recall {
        linkable: linkable.len(),
        ..Recall::default()
    };
    let mut recovered: HashSet<&String> = HashSet::new();
    for track in tracks {
        let names: HashSet<&String> = track
            .members
            .iter()
            .filter_map(|&m| label_of(&tracklets[m]))
            .collect();
        match names.len() {
            0 => {}
            1 => {
                report.pure_tracks += 1;
                recovered.extend(names.into_iter().filter(|n| linkable.contains(n)));
            }
            _ => report.mixed_tracks += 1,
        }
    }
    report.recovered = recovered.len();
    report
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::heliolinc::Hypothesis;

    fn tracklet(ids: &[i64], jd: f64) -> Tracklet {
        Tracklet::from_motion(ids.to_vec(), jd, 10.0, 5.0, 0.2, 0.0, 0.1)
    }

    fn track(members: &[usize]) -> Track {
        Track {
            members: members.to_vec(),
            hypothesis: Hypothesis {
                r_au: 2.5,
                rdot_au_per_day: 0.0,
            },
            state: State {
                pos: [2.5, 0.0, 0.0],
                vel: [0.0, 0.01, 0.0],
            },
            nights: 2,
            rms_au: 0.0,
            residual_arcsec: Some(0.5),
        }
    }

    /// Recall counts an object linkable once its tracklets span two nights,
    /// and recovered only when a track holds that object alone.
    #[test]
    fn test_recall_counts_linkable_and_recovered_objects() {
        let tracklets = vec![
            tracklet(&[1, 2], 2460010.8),
            tracklet(&[3, 4], 2460012.8),
            tracklet(&[5, 6], 2460010.8),
            tracklet(&[7, 8], 2460012.8),
            tracklet(&[9, 10], 2460010.8),
        ];
        let labels: HashMap<i64, String> = [(1, "A"), (3, "A"), (5, "B"), (7, "B"), (9, "C")]
            .into_iter()
            .map(|(id, name)| (id, name.to_string()))
            .collect();
        // A found alone, B only mixed in with A, C seen one night only.
        let tracks = vec![track(&[0, 1]), track(&[1, 2])];
        let r = recall(&tracks, &tracklets, &labels);
        assert_eq!(r.linkable, 2, "A and B span two nights, C does not");
        assert_eq!(r.recovered, 1, "only A has a track of its own");
        assert_eq!(r.pure_tracks, 1);
        assert_eq!(r.mixed_tracks, 1);
        assert!((r.fraction() - 0.5).abs() < 1e-12);
    }

    #[test]
    fn test_reference_epoch_is_the_middle_of_the_span() {
        let tracklets = vec![tracklet(&[1], 2460010.0), tracklet(&[2], 2460014.0)];
        assert_eq!(reference_epoch(&tracklets), 2460012.0);
    }

    #[test]
    fn test_track_detections_are_ascending_and_distinct() {
        let tracklets = vec![tracklet(&[5, 3], 2460010.8), tracklet(&[3, 9], 2460012.8)];
        assert_eq!(track_detections(&track(&[0, 1]), &tracklets), vec![3, 5, 9]);
    }

    /// Rubin's visits straddle 00:00 UTC, so only Chile's own night joins them.
    #[test]
    fn test_ztf_and_rubin_nights_link_into_one_track() {
        use crate::utils::heliolinc::{link_tracklets, LinkConfig};
        use crate::utils::identify::predict_radec_from;
        use crate::utils::sso_geometry::{OrbitalElements, RUBIN, ZTF};

        let el = OrbitalElements::elliptical(2460012.0, 2.5, 0.1, 5.0, 40.0, 60.0, 30.0);
        let visits = [
            (2460010.80, None),
            (2460010.86, None),
            (2460012.47, Some(RUBIN)),
            (2460012.53, Some(RUBIN)),
            (2460015.47, Some(RUBIN)),
            (2460015.53, Some(RUBIN)),
            (2460017.80, None),
            (2460017.86, None),
        ];
        let detections: Vec<Detection> = visits
            .iter()
            .enumerate()
            .map(|(k, &(jd, site))| {
                let (ra, dec) = predict_radec_from(&el, jd, site.as_ref().unwrap_or(&ZTF));
                Detection {
                    id: k as i64,
                    jd,
                    ra,
                    dec,
                    mag: Some(19.0),
                    mag_err: Some(0.1),
                    band: Some('r'),
                    site,
                }
            })
            .collect();
        let cfg = TrackletConfig::default();
        let tracklets = tracklets_per_night(&detections, &cfg);
        assert_eq!(tracklets.len(), 4);
        let link = LinkConfig {
            reference_jd: reference_epoch(&tracklets),
            ..LinkConfig::default()
        };
        let tracks = link_tracklets(&tracklets, &detections, &link);
        assert_eq!(tracks.len(), 1, "{tracks:?}");
        assert_eq!(tracks[0].nights, 4);
        assert_eq!(track_detections(&tracks[0], &tracklets).len(), 8);

        let at_utc_midnight: Vec<Detection> = detections
            .iter()
            .map(|d| Detection { site: None, ..*d })
            .collect();
        assert_eq!(tracklets_per_night(&at_utc_midnight, &cfg).len(), 2);
    }

    #[test]
    fn test_a_pair_is_dropped_when_either_detection_pairs_with_many_others() {
        let at = |id: i64, jd: f64, ra: f64, dec: f64| Detection {
            id,
            jd,
            ra,
            dec,
            ..detection(id, jd)
        };
        let (t0, t1) = (2460000.70, 2460000.75);
        let mut dets = vec![at(1, t0, 120.0, 20.0), at(2, t1, 120.0, 20.015)];
        let crowded = [(0.016, 0.0), (-0.016, 0.0), (0.0, 0.015), (0.0, -0.015)];
        dets.push(at(10, t0, 140.0, 20.0));
        for (k, (dra, ddec)) in crowded.iter().enumerate() {
            dets.push(at(11 + k as i64, t1, 140.0 + dra, 20.0 + ddec));
        }
        let cfg = TrackletConfig::default();
        let ids: Vec<Vec<i64>> = tracklets_per_night(&dets, &cfg)
            .into_iter()
            .map(|t| t.ids)
            .collect();
        assert_eq!(ids, vec![vec![1, 2]]);
        dets.truncate(2 + 1 + 3);
        assert_eq!(tracklets_per_night(&dets, &cfg).len(), 4);
    }

    #[test]
    fn test_a_tracklet_is_dropped_when_most_exposures_over_its_path_missed_it() {
        let at = |id: i64, jd: f64, ra: f64, dec: f64| Detection {
            id,
            jd,
            ra,
            dec,
            ..detection(id, jd)
        };
        let mut dets = Vec::new();
        for k in 0..20 {
            let jd = 2460000.70 + k as f64 * 2.0 / 1440.0;
            let drift = 0.3 * (jd - 2460000.70);
            dets.push(at(100 + k, jd, 120.0, 20.0 + drift));
            if [0, 9, 19].contains(&k) {
                dets.push(at(200 + k, jd, 125.0, 20.0 + drift));
            }
            dets.push(at(300 + k, jd, 125.0, 20.2));
        }
        let cfg = TrackletConfig::default();
        let ids: Vec<Vec<i64>> = tracklets_per_night(&dets, &cfg)
            .into_iter()
            .map(|t| t.ids)
            .collect();
        assert_eq!(ids, vec![(100..120).collect::<Vec<i64>>()]);
        dets.retain(|d| d.id < 300);
        assert_eq!(tracklets_per_night(&dets, &cfg).len(), 2);
    }

    #[test]
    fn test_a_tracklet_mostly_inside_a_longer_one_is_dropped() {
        let tracklet =
            |ids: Vec<i64>| Tracklet::from_motion(ids, 2460000.7, 120.0, 20.0, 0.3, 0.0, 0.5);
        let kept: Vec<Vec<i64>> = without_fragments(vec![
            tracklet(vec![2, 3, 4, 5, 99]),
            tracklet(vec![1, 2, 3, 4, 5, 6]),
            tracklet(vec![6, 7, 8]),
            tracklet(vec![1, 50]),
        ])
        .into_iter()
        .map(|t| t.ids)
        .collect();
        assert_eq!(
            kept,
            vec![vec![1, 2, 3, 4, 5, 6], vec![6, 7, 8], vec![1, 50]]
        );
    }

    fn detection(id: i64, jd: f64) -> Detection {
        Detection {
            id,
            jd,
            ra: 10.0,
            dec: 10.0,
            mag: None,
            mag_err: None,
            band: None,
            site: None,
        }
    }

    #[test]
    fn test_a_group_that_stays_next_to_saturn_is_flagged() {
        use crate::utils::sso_geometry::SATURN;

        let near = |id: i64, jd: f64, north_deg: f64| {
            let (ra, dec) = predict_radec(&SATURN.elements_at(jd), jd);
            Detection {
                ra,
                dec: dec + north_deg,
                ..detection(id, jd)
            }
        };
        let detections = vec![
            near(1, 2461337.7, 0.5),
            near(2, 2461339.7, -0.8),
            near(3, 2461339.7, 3.0),
        ];
        assert_eq!(
            satellites(&[vec![1, 2], vec![1, 3]], &detections),
            vec![Some("saturn"), None]
        );
    }

    /// Detections on consecutive nights, with ids no other test uses.
    fn fresh_detections(n: i64) -> Vec<Detection> {
        let base = (uuid::Uuid::new_v4().as_u128() as i64).abs() / 16;
        (0..n)
            .map(|k| detection(base + k, 2460000.0 + k as f64))
            .collect()
    }

    /// A pass asked to stop must store nothing more and still release the
    /// lock, or the next run would wait out the lease.
    #[tokio::test]
    async fn test_a_stopped_pass_releases_the_lock() {
        let db = crate::utils::tracks::tests::private_db("stop").await;
        let detections = fresh_detections(4);
        let candidates = || {
            std::iter::once(Candidate {
                members: detections.iter().map(|d| d.id).collect(),
                fit: (BoundFit::Good, Some(0.5)),
                orbit: None,
            })
        };

        // Asked before it starts, a pass does not even take the lock.
        let stop = Stop::new();
        assert!(
            !stop.request(),
            "nothing is writing yet, so exiting is safe"
        );
        let report = persist(
            &db,
            "tracks",
            None,
            candidates(),
            &detections,
            &HashMap::new(),
            &[],
            &[],
            false,
            &HashMap::new(),
            (2, 2),
            &stop,
        )
        .await;
        assert!(!report.ran && report.interrupted && !report.complete());
        assert_eq!(report.stored, 0);
        assert!(!crate::utils::tracks::lock_is_held(&db).await.unwrap());

        // Asked mid-pass, it finishes the track it is on, stores no more, and
        // releases the lock.
        let stop = Stop::new();
        let more = fresh_detections(4);
        let all: Vec<Detection> = detections.iter().chain(&more).copied().collect();
        let two = [&detections, &more].into_iter().enumerate().map(|(k, ds)| {
            if k == 1 {
                assert!(stop.request(), "the first track is being written");
            }
            Candidate {
                members: ds.iter().map(|d| d.id).collect(),
                fit: (BoundFit::Good, Some(0.5)),
                orbit: None,
            }
        });
        let report = persist(
            &db,
            "tracks",
            None,
            two,
            &all,
            &HashMap::new(),
            &[],
            &[],
            false,
            &HashMap::new(),
            (2, 2),
            &stop,
        )
        .await;
        assert!(report.ran && report.interrupted && !report.complete());
        assert_eq!(report.stored, 1);
        assert!(!crate::utils::tracks::lock_is_held(&db).await.unwrap());
        assert!(!stop.writing.load(Ordering::Relaxed));

        let report = persist(
            &db,
            "tracks",
            None,
            candidates(),
            &detections,
            &HashMap::new(),
            &[],
            &[],
            false,
            &HashMap::new(),
            (2, 2),
            &Stop::new(),
        )
        .await;
        assert!(report.complete());
        assert_eq!(
            (report.stored, report.unchanged, report.stamped),
            (1, 1, 0),
            "the first track was stored before the stop"
        );

        let again = persist(
            &db,
            "tracks",
            None,
            candidates(),
            &detections,
            &HashMap::new(),
            &[],
            &[],
            true,
            &HashMap::new(),
            (2, 2),
            &Stop::new(),
        )
        .await;
        assert_eq!(
            (again.stored, again.unchanged, again.stamped),
            (1, 1, 0),
            "a dry run stamps nothing on a track a real run would leave unchanged"
        );
        db.drop().await.unwrap();
    }

    /// Another run holding the lock means this pass stores nothing and says so.
    #[tokio::test]
    async fn test_a_pass_without_the_lock_does_not_run() {
        let db = crate::utils::tracks::tests::private_db("busy").await;
        let other = crate::utils::tracks::acquire_lock(&db)
            .await
            .unwrap()
            .unwrap();
        let report = persist(
            &db,
            "tracks",
            None,
            std::iter::empty(),
            &[],
            &HashMap::new(),
            &[],
            &[],
            false,
            &HashMap::new(),
            (2, 2),
            &Stop::new(),
        )
        .await;
        assert!(!report.ran && !report.complete());
        assert!(
            crate::utils::tracks::lock_is_held(&db).await.unwrap(),
            "left with its holder"
        );
        crate::utils::tracks::release_lock(&db, &other)
            .await
            .unwrap();
        db.drop().await.unwrap();
    }

    #[tokio::test]
    async fn test_the_itf_tracklets_stay_as_submitted() {
        let db = crate::utils::tracks::tests::private_db("itf_tracklets").await;
        let row = |id: i64, trksub: &str, jd: f64, ra: f64, dec: f64| {
            doc! {
                "_id": id,
                "trksub": trksub,
                "stn": "F51",
                "status": "I",
                "obstime": mongodb::bson::DateTime::from_millis(((jd - UNIX_EPOCH_JD) * MS_PER_DAY) as i64),
                "ra": ra,
                "dec": dec,
            }
        };
        db.collection::<Document>(ITF_COLLECTION)
            .insert_many([
                row(1, "A", 2460001.90, 10.00, 10.0),
                row(2, "A", 2460001.95, 10.01, 10.0),
                row(3, "B", 2460001.90, 10.00, 10.005),
                row(4, "B", 2460001.95, 10.01, 10.005),
            ])
            .await
            .unwrap();
        let (detections, tracklets) = load_itf(&db, 2460000, 2460002).await.unwrap();
        let rows: Vec<Vec<i64>> = tracklets
            .iter()
            .map(|t| t.ids.iter().filter_map(|&id| itf_row(id)).collect())
            .collect();
        assert_eq!(rows, vec![vec![1, 2], vec![3, 4]]);
        assert_eq!(
            tracklets_per_night(&detections, &TrackletConfig::default()).len(),
            4
        );
        db.drop().await.unwrap();
    }

    #[tokio::test]
    async fn test_a_track_keeps_the_itf_and_css_observations_it_draws_on() {
        let db = crate::utils::tracks::tests::private_db("itf").await;
        let row = |id: i64, stn: &str, jd: f64, status: &str| {
            doc! {
                "_id": id,
                "trksub": "P12abcd",
                "stn": stn,
                "status": status,
                "obstime": mongodb::bson::DateTime::from_millis(((jd - UNIX_EPOCH_JD) * MS_PER_DAY) as i64),
                "ra": 10.0,
                "dec": 10.0,
                "mag": 21.0,
                "band": "Pw",
            }
        };
        db.collection::<Document>(ITF_COLLECTION)
            .insert_many([
                row(1, "F51", 2460001.95, "I"),
                row(2, "F51", 2460001.97, "I"),
                row(3, "F51", 2460002.95, "I"),
                row(4, "I41", 2460001.90, "I"),
                row(5, "F51", 2460001.96, "P"),
                row(6, "F51", 2460010.00, "I"),
                row(7, "C51", 2460001.92, "I"),
            ])
            .await
            .unwrap();
        let (mut itf, _) = load_itf(&db, 2460000, 2460002).await.unwrap();
        let mut rows: Vec<i64> = itf.iter().filter_map(|d| itf_row(d.id)).collect();
        rows.sort_unstable();
        assert_eq!(rows, vec![1, 2, 3]);

        let ztf = fresh_detections(3);
        for (id, jd) in [(-42, 2460002.8), (-43, 2460010.0)] {
            itf.push(Detection {
                id,
                jd,
                band: Some('G'),
                site: Some(crate::utils::sso_geometry::MT_LEMMON),
                ..ztf[2]
            });
        }
        let pair = [ztf[0], ztf[2]];
        let detections: Vec<Detection> =
            pair.iter().chain(&itf).chain(&ztf[1..2]).copied().collect();
        let candidate = |members: Vec<i64>| Candidate {
            members,
            fit: (BoundFit::Ungated, None),
            orbit: None,
        };
        let with_itf =
            |alerts: &[Detection]| candidate(alerts.iter().chain(&itf).map(|d| d.id).collect());
        let (labels, stored, stop) = (HashMap::new(), HashMap::new(), Stop::new());
        let store = |candidate: Candidate| {
            persist(
                &db,
                "tracks",
                None,
                std::iter::once(candidate),
                &detections,
                &labels,
                &[],
                &[],
                false,
                &stored,
                (2, 2),
                &stop,
            )
        };

        let lone = store(with_itf(&ztf[1..2])).await;
        assert_eq!(lone.stored, 0, "one alert beside the ITF is not stored");
        let report = store(with_itf(&pair)).await;
        assert_eq!(report.stored, 1);
        let track = db
            .collection::<StoredTrack>(TRACKS_COLLECTION)
            .find_one(doc! {})
            .await
            .unwrap()
            .unwrap();
        assert_eq!(track.members, vec![pair[0].id, pair[1].id]);
        assert_eq!(
            track.itf.iter().map(|o| o.id).collect::<Vec<_>>(),
            vec![-42, 1, 2, 3]
        );
        assert_eq!(track.itf[0].stn, "G96");
        assert_eq!(track.itf[1].trksub.as_deref(), Some("P12abcd"));
        assert_eq!((track.n_detections, track.n_nights), (6, 3));
        db.drop().await.unwrap();
    }

    #[tokio::test]
    async fn test_a_rerun_does_not_attach_to_a_track_first_seen_later() {
        let db = crate::utils::tracks::tests::private_db("begun").await;
        let track = |id: &str, first: f64, row: i64| {
            let itf: Vec<Document> = (0..3)
                .map(|k| {
                    doc! { "id": -(row + k), "stn": "G96", "jd": first + k as f64, "ra": 10.0, "dec": 10.0 }
                })
                .collect();
            doc! {
                "_id": id,
                "members": [],
                "itf": itf,
                "bound_fit": BoundFit::Good.as_str(),
                "orbit": { "epoch_jd": first, "pos": [2.5, 0.0, 0.0], "vel": [0.0, 0.01, 0.0] },
                "n_detections": 3,
                "n_nights": 3,
                "arc_days": 2.0,
                "first_jd": first,
                "last_jd": first + 2.0,
            }
        };
        db.collection::<Document>(TRACKS_COLLECTION)
            .insert_many([track("seen", 2460000.0, 1), track("later", 2461000.0, 10)])
            .await
            .unwrap();
        let (targets, claimed) = load_targets(&db, 2459990.0, 2460010.0).await.unwrap();
        let ids: Vec<&str> = targets.iter().map(|t| t.id.as_str()).collect();
        assert_eq!(ids, vec!["seen"]);
        assert!(
            claimed.contains(&-10),
            "a later track still holds its detections"
        );
        db.drop().await.unwrap();
    }
}
