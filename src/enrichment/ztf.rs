use crate::alert::{Candidate, ZtfCandidate};
use crate::conf::AppConfig;
#[cfg(feature = "gpu")]
use crate::enrichment::models::FitContexts;
use crate::enrichment::{
    babamul::{Babamul, BabamulZtfAlert},
    decam::{add_decam_match, DecamMatch},
    fetch_alerts,
    lsst::{lsst_detections, lsst_nondetections},
    models::{
        applecider_postprocess::{self, AppleCiderFusion, AppleCiderModalities},
        AcaiModel, AppleCiderOutputs, BtsBotModel, FusionModel, Model, ModelError, SharedModels,
    },
    EnrichmentWorker, EnrichmentWorkerError, LsstMatch,
};
use crate::milvus::{BackupQueue, EmbeddingRow, MilvusSink};
use crate::utils::cutouts::{AlertCutout, CutoutStorage};
use crate::utils::db::mongify;
use crate::utils::enums::{ProgramId, Survey};
use crate::utils::gp_fit::{self, GpPoint};
use crate::utils::host::{HostGalaxyAssociation, HostSummary};
use crate::utils::lightcurve_fits::{self, FitInput};
use crate::utils::lightcurves::{
    analyze_photometry, is_stationary, prepare_photometry, signed_snr, summarise_detections,
    ActivityMetrics, AllBandsProperties, Band, DetectionHistory, EpisodeHistory, Morphology,
    MultisurveyDetectionHistory, Outburst, PerBandProperties, PhotometryMag, EPISODE_GAP_DAYS,
    STATIONARY_MIN_FORCED_SNR, ZTF_ZP,
};
use crate::utils::linking::{angular_separation_deg, night_at};
use crate::utils::mpcorb::{
    elements_from_document, is_comet_designation, normalize_ztf_ssnamenr, ORBITS_COLLECTION,
};
use crate::utils::o11y::logging::log_error;
use crate::utils::outburst::{
    is_static_interloper, median, stored_static_interloper, Point, MAX_SEPARATION_ARCSEC,
};
use crate::utils::phase_curve::{curves_from_document, PhaseCurve, BASELINES_COLLECTION};
use crate::utils::sso_geometry::{geometry_at, OrbitalElements, ZTF};
use crate::utils::variability::PerBandVariability;
use apache_avro_derive::AvroSchema;
use apache_avro_macros::serdavro;
use futures::TryStreamExt;
use mongodb::bson::{doc, Document};
use mongodb::options::{UpdateOneModel, WriteModel};
use mongodb::{Collection, Database};
use ndarray::Array;
#[cfg(all(feature = "gpu", target_os = "linux"))]
use sbpl_pso::gpu as sbpl_gpu;
#[cfg(all(feature = "gpu", target_os = "macos"))]
use sbpl_pso::gpu_metal as sbpl_gpu;
use serde::{Deserialize, Deserializer, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use tracing::{debug, instrument, trace, warn};
#[cfg(all(feature = "gpu", target_os = "linux"))]
use villar_pso::gpu::{GpuBatchData, GpuContext, SourceData};
#[cfg(all(feature = "gpu", target_os = "macos"))]
use villar_pso::gpu_metal::{GpuBatchData, GpuContext, SourceData};

#[serdavro]
#[derive(Debug, Clone, Serialize, Deserialize)]
/// Represents ZTF alert photometry data we retrieve from the database
/// (e.g. prv_candidates, prv_nondetections) and later convert to `ZtfPhotometry`
pub struct ZtfAlertPhotometry {
    pub jd: f64,
    pub magpsf: Option<f64>,
    pub sigmapsf: Option<f64>,
    pub diffmaglim: f64,
    #[serde(rename = "psfFlux")]
    pub flux: Option<f64>, // in nJy
    #[serde(rename = "psfFluxErr")]
    pub flux_err: f64, // in nJy
    pub band: Band,
    pub ra: Option<f64>,
    pub dec: Option<f64>,
    pub snr_psf: Option<f64>,
    /// Legacy fallback for documents that pre-date the snr migration.
    #[allow(dead_code)]
    #[serde(rename = "snr", default, skip_serializing)]
    pub snr_legacy: Option<f64>,
    pub programid: i32,
}

#[serdavro]
#[derive(Debug, Clone, Serialize, Deserialize)]
/// Represents ZTF forced photometry data we retrieve from the database
/// (e.g. prv_candidates, prv_nondetections) and later convert to `ZtfPhotometry`
pub struct ZtfForcedPhotometry {
    pub jd: f64,
    pub magpsf: Option<f64>,
    pub sigmapsf: Option<f64>,
    pub diffmaglim: f64,
    // TODO: read from psfFlux once that is moved to a fixed ZP in the database
    #[serde(rename = "forcediffimflux")]
    pub flux: Option<f64>,
    // TODO: read from psfFlux once that is moved to a fixed ZP in the database
    #[serde(rename = "forcediffimfluxunc")]
    pub flux_err: f64,
    pub band: Band,
    pub magzpsci: Option<f64>,
    pub ra: Option<f64>,
    pub dec: Option<f64>,
    pub snr_psf: Option<f64>,
    /// Legacy fallback for documents that pre-date the snr migration.
    #[allow(dead_code)]
    #[serde(rename = "snr", default, skip_serializing)]
    pub snr_legacy: Option<f64>,
    pub programid: i32,
    pub procstatus: Option<String>,
}

#[serdavro]
#[derive(Debug, Clone, Serialize, Deserialize)]
/// Represents ZTF photometry data we retrieved from the database
/// (from alert or forced photometry)
pub struct ZtfPhotometry {
    pub jd: f64,
    pub magpsf: Option<f64>,
    pub sigmapsf: Option<f64>,
    pub diffmaglim: f64,
    #[serde(rename = "psfFlux")]
    pub flux: Option<f64>, // in nJy
    #[serde(rename = "psfFluxErr")]
    pub flux_err: f64, // in nJy
    pub band: Band,
    pub ra: Option<f64>,
    pub dec: Option<f64>,
    pub snr_psf: Option<f64>,
    pub programid: i32,
}

impl TryFrom<ZtfAlertPhotometry> for ZtfPhotometry {
    type Error = EnrichmentWorkerError;
    fn try_from(phot: ZtfAlertPhotometry) -> Result<Self, Self::Error> {
        Ok(ZtfPhotometry {
            jd: phot.jd,
            magpsf: phot.magpsf,
            sigmapsf: phot.sigmapsf,
            diffmaglim: phot.diffmaglim,
            flux: phot.flux,
            flux_err: phot.flux_err,
            ra: phot.ra,
            dec: phot.dec,
            band: phot.band,
            snr_psf: phot.snr_psf.or(phot.snr_legacy),
            programid: phot.programid,
        })
    }
}

impl TryFrom<ZtfForcedPhotometry> for ZtfPhotometry {
    type Error = EnrichmentWorkerError;
    fn try_from(phot: ZtfForcedPhotometry) -> Result<Self, Self::Error> {
        let procstatus = phot.procstatus.ok_or(EnrichmentWorkerError::Serialization(
            "missing procstatus".to_string(),
        ))?;
        // TODO: accept all "acceptable" procstatus (if not just "0")
        if procstatus != "0" {
            return Err(EnrichmentWorkerError::BadProcstatus(procstatus));
        }

        // TODO: remove this conversion once we read flux and flux_err from the database with a fixed ZP
        let zp_scaling_factor = if let Some(magzpsci) = phot.magzpsci {
            10f64.powf((ZTF_ZP as f64 - magzpsci) / 2.5)
        } else {
            return Err(EnrichmentWorkerError::MissingMagZPSci);
        };

        let flux = phot
            .flux
            .filter(|f| *f != -99999.0 && !f.is_nan())
            .map(|f| f * zp_scaling_factor);
        let flux_err = if phot.flux_err != -99999.0 && !phot.flux_err.is_nan() {
            phot.flux_err * zp_scaling_factor
        } else {
            return Err(EnrichmentWorkerError::MissingFluxPSF);
        };

        Ok(ZtfPhotometry {
            jd: phot.jd,
            magpsf: phot.magpsf,
            sigmapsf: phot.sigmapsf,
            diffmaglim: phot.diffmaglim,
            flux,
            flux_err,
            ra: phot.ra,
            dec: phot.dec,
            band: phot.band,
            snr_psf: phot.snr_psf.or(phot.snr_legacy),
            programid: phot.programid,
        })
    }
}

fn convert_photometry<T>(points: Option<Vec<T>>, kind: &str) -> Vec<ZtfPhotometry>
where
    T: TryInto<ZtfPhotometry, Error = EnrichmentWorkerError>,
{
    points
        .unwrap_or_default()
        .into_iter()
        .filter_map(|p| {
            p.try_into()
                .map_err(|e| {
                    if matches!(e, EnrichmentWorkerError::BadProcstatus(_)) {
                        trace!("Failed to convert {} to ZtfPhotometry: {}", kind, e);
                    } else {
                        warn!("Failed to convert {} to ZtfPhotometry: {}", kind, e);
                    }
                })
                .ok()
        })
        .collect()
}

pub fn deserialize_ztf_alert_lightcurve<'de, D>(
    deserializer: D,
) -> Result<Vec<ZtfPhotometry>, D::Error>
where
    D: Deserializer<'de>,
{
    let points = <Option<Vec<ZtfAlertPhotometry>> as Deserialize>::deserialize(deserializer)?;
    Ok(convert_photometry(points, "ZtfAlertPhotometry"))
}

pub fn deserialize_ztf_forced_lightcurve<'de, D>(
    deserializer: D,
) -> Result<Vec<ZtfPhotometry>, D::Error>
where
    D: Deserializer<'de>,
{
    let points = <Option<Vec<ZtfForcedPhotometry>> as Deserialize>::deserialize(deserializer)?;
    Ok(convert_photometry(points, "ZtfForcedPhotometry"))
}

impl ZtfPhotometry {
    /// `min_snr` of `None` applies no SNR cut.
    pub fn to_photometry_mag(&self, min_snr: Option<f64>) -> Option<PhotometryMag> {
        match (self.snr_psf, self.magpsf, self.sigmapsf) {
            (Some(snr), Some(mag), Some(sig)) => match min_snr {
                Some(thresh) if snr.abs() < thresh => None,
                _ => Some(PhotometryMag {
                    time: self.jd,
                    mag: mag as f32,
                    mag_err: sig as f32,
                    band: self.band.clone(),
                }),
            },
            _ => None,
        }
    }

    pub fn to_gp_point(&self) -> Option<GpPoint> {
        if self.magpsf.is_some() && self.flux.is_some_and(|f| f < 0.0) {
            return None;
        }
        Some(GpPoint {
            jd: self.jd,
            magpsf: self.magpsf,
            sigmapsf: self.sigmapsf,
            diffmaglim: self.diffmaglim,
            band: self.band.clone(),
        })
    }

    pub fn to_positive_mag(&self) -> Option<PhotometryMag> {
        if self.flux.is_some_and(|f| f < 0.0) {
            return None;
        }
        self.to_photometry_mag(None)
    }
}

pub fn ztf_detections(
    prv_candidates: &[ZtfPhotometry],
) -> impl Iterator<Item = (f64, Survey, &Band)> {
    prv_candidates
        .iter()
        .filter(|p| p.flux.is_some_and(|f| f >= 0.0))
        .map(|p| (p.jd, Survey::Ztf, &p.band))
}

pub fn ztf_nondetections<'a>(
    prv_nondetections: &'a [ZtfPhotometry],
    fp_hists: &'a [ZtfPhotometry],
) -> impl Iterator<Item = (f64, f32, Survey, &'a Band)> {
    prv_nondetections
        .iter()
        .chain(
            fp_hists
                .iter()
                .filter(|p| p.magpsf.is_none() && p.flux.is_some()),
        )
        .map(|p| (p.jd, p.diffmaglim as f32, Survey::Ztf, &p.band))
}

/// What the CPU light-curve fits take from an alert, given its positive detections.
pub fn ztf_fit_input(alert: &ZtfAlertForEnrichment, detections: Vec<PhotometryMag>) -> FitInput {
    let epoch = alert.candidate.candidate.jd;
    FitInput {
        epoch,
        detections,
        first_alert: ztf_detections(&alert.prv_candidates)
            .map(|(jd, ..)| jd)
            .filter(|jd| *jd <= epoch)
            .min_by(f64::total_cmp),
        limits: ztf_nondetections(&alert.prv_nondetections, &alert.fp_hists)
            .filter(|(jd, ..)| *jd <= epoch)
            .map(|(jd, limit, ..)| (jd, limit))
            .collect(),
    }
}

pub fn create_ztf_alert_pipeline(include_classifications: bool) -> Vec<Document> {
    let mut pipeline = vec![
        doc! {
            "$match": {
                "_id": {"$in": []}
            }
        },
        doc! {
            "$lookup": {
                "from": "ZTF_alerts_aux",
                "localField": "objectId",
                "foreignField": "_id",
                "as": "aux"
            }
        },
        doc! {
            "$unwind": {
                "path": "$aux",
                "preserveNullAndEmptyArrays": false
            }
        },
        doc! {
            "$lookup": {
                "from": "LSST_alerts_aux",
                "localField": "aux.aliases.LSST.0",
                "foreignField": "_id",
                "as": "lsst_aux"
            }
        },
        doc! {
            "$project": {
                "objectId": 1,
                "candidate": 1,
                "prv_candidates": "$aux.prv_candidates",
                "prv_nondetections": "$aux.prv_nondetections",
                "fp_hists": "$aux.fp_hists",
                "host_galaxy": "$aux.host_galaxy",
                "survey_matches": {
                    "lsst": {
                        "$cond": {
                            "if": { "$gt": [ { "$size": "$lsst_aux" }, 0 ] },
                            "then": {
                                "objectId": { "$arrayElemAt": [ "$lsst_aux._id", 0 ] },
                                "prv_candidates": { "$arrayElemAt": [ "$lsst_aux.prv_candidates", 0 ] },
                                "fp_hists": { "$arrayElemAt": [ "$lsst_aux.fp_hists", 0 ] },
                                "ra": { "$add": [
                                    { "$arrayElemAt": [{ "$arrayElemAt": [ "$lsst_aux.coordinates.radec_geojson.coordinates", 0 ] }, 0]},
                                    180
                                ]},
                                "dec": { "$arrayElemAt": [{ "$arrayElemAt": [ "$lsst_aux.coordinates.radec_geojson.coordinates", 0 ] }, 1]},
                            },
                            "else": null
                        }
                    }
                }
            }
        },
    ];

    if include_classifications {
        if let Some(project_stage) = pipeline.last_mut() {
            if let Ok(project_doc) = project_stage.get_document_mut("$project") {
                project_doc.insert("classifications", 1);
            }
        }
    }

    pipeline
}

#[derive(Deserialize, Serialize, Debug, Clone, AvroSchema)]
pub struct ZtfSurveyMatches {
    pub lsst: Option<LsstMatch>,
}

#[serdavro]
#[derive(Deserialize, Serialize, Debug, Clone)]
pub struct ZtfMatch {
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub ra: f64,
    pub dec: f64,
    #[serde(deserialize_with = "deserialize_ztf_alert_lightcurve")]
    pub prv_candidates: Vec<ZtfPhotometry>,
    #[serde(deserialize_with = "deserialize_ztf_alert_lightcurve")]
    pub prv_nondetections: Vec<ZtfPhotometry>,
    #[serde(deserialize_with = "deserialize_ztf_forced_lightcurve")]
    pub fp_hists: Vec<ZtfPhotometry>,
}

/// ZTF alert structure used to deserialize alerts
/// from the database, used by the enrichment worker
/// to compute features and ML scores
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ZtfAlertForEnrichment {
    #[serde(rename = "_id")]
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: ZtfCandidate,
    #[serde(deserialize_with = "deserialize_ztf_alert_lightcurve")]
    pub prv_candidates: Vec<ZtfPhotometry>,
    #[serde(deserialize_with = "deserialize_ztf_alert_lightcurve")]
    pub prv_nondetections: Vec<ZtfPhotometry>,
    #[serde(deserialize_with = "deserialize_ztf_forced_lightcurve")]
    pub fp_hists: Vec<ZtfPhotometry>,
    #[serde(default)]
    pub host_galaxy: Option<HostGalaxyAssociation>,
    pub survey_matches: Option<ZtfSurveyMatches>,
    #[serde(default)]
    pub decam_match: Option<DecamMatch>,
}

/// Longest window `Outburst` scores over, so also how far back history is read.
const HISTORY_WINDOW_DAYS: f64 = 30.0;

/// One historical detection as the outburst statistic needs it, or `None` when
/// the document is missing photometry or geometry.
fn history_point(doc: &Document) -> Option<(String, f64, Point)> {
    let candidate = doc.get_document("candidate").ok()?;
    if stored_static_interloper(candidate) {
        return None;
    }
    let sso = doc
        .get_document("properties")
        .ok()?
        .get_document("sso")
        .ok()?;
    let number = |d: &Document, key: &str| d.get(key).and_then(crate::utils::bson_number);
    Some((
        candidate.get_str("ssnamenr").ok()?.to_string(),
        number(candidate, "jd")?,
        Point {
            rh: number(sso, "helio_dist")?,
            delta: number(sso, "topo_dist")?,
            phase: number(sso, "phase_angle")?,
            mag: number(candidate, "magpsf")?,
            mag_err: number(candidate, "sigmapsf")?,
            band: number(candidate, "fid")? as u8,
        },
    ))
}

/// Score this detection against the object's own earlier photometry.
///
/// `None` unless the alert is a mover with geometry and at least one earlier
/// detection that also has geometry. Nearly every mover is seen more than once
/// in a month, so the limiting factor is geometry on the earlier detection.
fn outburst_for(
    sso: &ZtfSsoAssociation,
    candidate: &Candidate,
    sso_history: &HashMap<String, Vec<(f64, Point)>>,
    baselines: &HashMap<String, HashMap<u8, PhaseCurve>>,
) -> Option<Outburst> {
    // A detection away from the object's position is not a measurement of it.
    let separation = sso.separation_arcsec? as f64;
    if separation >= MAX_SEPARATION_ARCSEC || is_interloper(candidate) {
        return None;
    }
    let test = Point {
        rh: sso.helio_dist? as f64,
        delta: sso.topo_dist? as f64,
        phase: sso.phase_angle? as f64,
        mag: candidate.magpsf as f64,
        mag_err: candidate.sigmapsf as f64,
        band: candidate.fid as u8,
    };
    // A redelivery is already stored, and comparing a point to itself is a zero.
    let designation = sso.designation.as_deref()?;
    let history: Vec<(f64, Point)> = sso_history
        .get(designation)
        .map(|points| {
            points
                .iter()
                .filter(|(jd, _)| *jd < candidate.jd)
                .copied()
                .collect()
        })
        .unwrap_or_default();
    let curve = baselines.get(designation).and_then(|b| b.get(&test.band));
    Outburst::from_history(&history, test, candidate.jd, curve)
}

fn is_rock(candidate: &Candidate, orbits: &HashMap<String, OrbitalElements>) -> bool {
    // IPAC predicts no magnitude for comets.
    let known_comet = candidate
        .ssnamenr
        .as_deref()
        .is_some_and(|name| orbits.contains_key(name) && is_comet_designation(name));
    (0.0..12.0).contains(&candidate.ssdistnr.unwrap_or(f32::INFINITY))
        && (candidate.ssmagnr.unwrap_or(f32::INFINITY) >= 0.0 || known_comet)
        && !is_interloper(candidate)
}

fn is_interloper(candidate: &Candidate) -> bool {
    candidate.ssdistnr.is_some_and(|separation| {
        is_static_interloper(
            f64::from(separation),
            candidate.ssmagnr.map(f64::from),
            f64::from(candidate.magpsf),
            Some(f64::from(candidate.ndethist)),
            candidate.distnr.map(f64::from),
        )
    })
}

const MAX_SHAPE_SEPARATION_ARCSEC: f64 = 5.0;
const EXTENDED_SEERATIO: f64 = 0.75;
const MAX_TRAIL_ARCSEC: f64 = 1.0;
const MIN_MOTION_SPAN_DAYS: f64 = 1.0 / 1440.0;
const DEFAULT_EXPTIME_SECONDS: f64 = 30.0;
const ARCSEC_PER_SECOND_AT_ONE_DEG_PER_DAY: f64 = 3600.0 / 86400.0;

#[derive(Debug, Clone, Copy)]
struct Shape {
    jd: f64,
    ra: f64,
    dec: f64,
    seeratio: f64,
    classtar: Option<f64>,
    exptime: f64,
}

#[derive(Default)]
struct SsoHistory {
    points: HashMap<String, Vec<(f64, Point)>>,
    shapes: HashMap<String, Vec<Shape>>,
}

fn history_shape(doc: &Document) -> Option<(String, Shape)> {
    let candidate = doc.get_document("candidate").ok()?;
    let number = |key: &str| candidate.get(key).and_then(crate::utils::bson_number);
    if number("ssdistnr")? > MAX_SHAPE_SEPARATION_ARCSEC {
        return None;
    }
    Some((
        candidate.get_str("ssnamenr").ok()?.to_string(),
        Shape {
            jd: number("jd")?,
            ra: number("ra")?,
            dec: number("dec")?,
            seeratio: number("seeratio")?,
            classtar: number("classtar"),
            exptime: number("exptime").unwrap_or(DEFAULT_EXPTIME_SECONDS),
        },
    ))
}

fn judge_night(shapes: &[Shape]) -> Option<(f64, Option<f64>)> {
    let first = shapes.iter().min_by(|a, b| a.jd.total_cmp(&b.jd))?;
    let last = shapes.iter().max_by(|a, b| a.jd.total_cmp(&b.jd))?;
    let span = last.jd - first.jd;
    if shapes.len() < 2 || span < MIN_MOTION_SPAN_DAYS {
        return None;
    }
    let rate = angular_separation_deg(first.ra, first.dec, last.ra, last.dec) / span;
    let exptime = shapes.iter().map(|s| s.exptime).fold(0.0, f64::max);
    if rate * exptime * ARCSEC_PER_SECOND_AT_ONE_DEG_PER_DAY > MAX_TRAIL_ARCSEC {
        return None;
    }
    let seeratios: Vec<f64> = shapes.iter().map(|s| s.seeratio).collect();
    let classtars: Vec<f64> = shapes.iter().filter_map(|s| s.classtar).collect();
    Some((median(&seeratios)?, median(&classtars)))
}

fn morphology_for(
    sso: &ZtfSsoAssociation,
    candidate: &Candidate,
    shapes: &HashMap<String, Vec<Shape>>,
) -> Option<Morphology> {
    let separation = sso.separation_arcsec? as f64;
    if separation > MAX_SHAPE_SEPARATION_ARCSEC {
        return None;
    }
    let own = Shape {
        jd: candidate.jd,
        ra: candidate.ra,
        dec: candidate.dec,
        seeratio: candidate.seeratio? as f64,
        classtar: candidate.classtar.map(f64::from),
        exptime: candidate.exptime.map_or(DEFAULT_EXPTIME_SECONDS, f64::from),
    };
    let earlier = shapes
        .get(sso.designation.as_deref()?)
        .into_iter()
        .flatten()
        .filter(|s| s.jd < own.jd && s.jd >= own.jd - HISTORY_WINDOW_DAYS);
    let mut nights: HashMap<i64, Vec<Shape>> = HashMap::new();
    for shape in earlier.copied().chain(std::iter::once(own)) {
        nights
            .entry(night_at(shape.jd, Some(&ZTF)))
            .or_default()
            .push(shape);
    }
    let own_night = night_at(own.jd, Some(&ZTF));
    let mut morphology = Morphology::default();
    for (night, shapes) in &nights {
        let Some((seeratio, classtar)) = judge_night(shapes) else {
            continue;
        };
        morphology.nights += 1;
        if seeratio < EXTENDED_SEERATIO {
            morphology.extended_nights += 1;
        }
        if *night == own_night {
            morphology.seeratio = Some(seeratio as f32);
            morphology.classtar = classtar.map(|c| c as f32);
        }
    }
    (morphology.nights > 0).then_some(morphology)
}

/// Solar system object association for a single ZTF detection.
///
/// ZTF `objectId`s are positional, so a moving object is given a new one on very
/// nearly every detection (measured over a week of alerts: 1.03 detections per
/// `objectId`). `designation` is therefore the only stable key across a moving
/// object's detections — downstream consumers building light curves must group on
/// it, never on `objectId`. For the same reason the alert's `prv_candidates` and
/// `fp_hists` describe whatever else has occupied that sky position, not this
/// object.
#[derive(
    Debug, Clone, Default, serde::Deserialize, serde::Serialize, AvroSchema, utoipa::ToSchema,
)]
#[serde(default)]
pub struct ZtfSsoAssociation {
    /// Known solar system object identified here. Not thresholded on separation.
    pub is_sso: bool,
    /// MPC designation (ZTF `ssnamenr`), e.g. `"9816"`.
    pub designation: Option<String>,
    /// Arcseconds to the predicted position (ZTF `ssdistnr`); `None` if unmatched.
    pub separation_arcsec: Option<f32>,
    /// Catalogued magnitude predicted for the object (ZTF `ssmagnr`).
    pub predicted_mag: Option<f32>,
    /// Who made the association, `"ipac"` for the one carried in the alert.
    pub source: Option<String>,
    /// Sun-to-object distance at the alert epoch, au. `None` if absent from `MPC_orbits`.
    #[serde(default)]
    pub helio_dist: Option<f32>,
    /// Observer-to-object distance at the alert epoch, au.
    #[serde(default)]
    pub topo_dist: Option<f32>,
    /// Sun-object-observer angle at the alert epoch, degrees.
    #[serde(default)]
    pub phase_angle: Option<f32>,
    /// Angle from perihelion at the alert epoch, degrees, negative inbound.
    #[serde(default)]
    pub true_anomaly: Option<f32>,
    /// Perihelion passage, JD. Per detection because a refreshed orbit moves it.
    #[serde(default)]
    pub perihelion_time: Option<f64>,
    #[serde(default)]
    pub a: Option<f32>,
    #[serde(default)]
    pub e: Option<f32>,
    #[serde(default)]
    pub incl: Option<f32>,
    #[serde(default)]
    pub q: Option<f32>,
    #[serde(default)]
    pub tisserand_jupiter: Option<f32>,
}

impl ZtfSsoAssociation {
    /// Negative upstream values are "no match" sentinels, normalised to `None`.
    pub fn from_ipac(
        designation: Option<String>,
        ssdistnr: Option<f32>,
        ssmagnr: Option<f32>,
    ) -> Self {
        let is_sso = designation.is_some();
        ZtfSsoAssociation {
            is_sso,
            source: is_sso.then(|| "ipac".to_string()),
            designation,
            separation_arcsec: ssdistnr.filter(|d| *d >= 0.0),
            predicted_mag: ssmagnr.filter(|m| *m >= 0.0),
            helio_dist: None,
            topo_dist: None,
            phase_angle: None,
            true_anomaly: None,
            perihelion_time: None,
            a: None,
            e: None,
            incl: None,
            q: None,
            tisserand_jupiter: None,
        }
    }

    pub fn with_geometry(mut self, elements: Option<&OrbitalElements>, jd: f64) -> Self {
        if let Some(elements) = elements {
            let geometry = geometry_at(elements, jd, &ZTF);
            self.helio_dist = Some(geometry.helio_dist as f32);
            self.topo_dist = Some(geometry.topo_dist as f32);
            self.phase_angle = Some(geometry.phase_angle as f32);
            self.true_anomaly = Some(geometry.true_anomaly as f32);
            self.perihelion_time = Some(geometry.perihelion_time);
            self.a = (elements.e < 1.0).then_some(elements.a as f32);
            self.e = Some(elements.e as f32);
            self.incl = Some(elements.incl as f32);
            self.q = Some(elements.q as f32);
            self.tisserand_jupiter = elements.tisserand_jupiter().map(|t| t as f32);
        }
        self
    }
}

/// ZTF alert properties computed during enrichment and inserted back into the alert document
#[derive(Debug, Clone, Deserialize, Serialize, AvroSchema, utoipa::ToSchema)]
pub struct ZtfAlertProperties {
    /// Deprecated, thresholded at a hardcoded 12". Prefer `sso.is_sso`.
    pub rock: bool,
    /// Coincides with a PS1 star: sgscore1 > 0.76 within 2", or a red point source within 1".
    pub star: bool,
    /// Within 20" of a Gaia star with G <= 12 or a PS1 star with r <= 15, where the
    /// subtraction may be unreliable.
    pub near_brightstar: bool,
    /// A host galaxy was associated within the configured `max_dlr`.
    ///
    /// `None` on alerts never evaluated for a host -- enriched before this
    /// existed, or with host association disabled. That is not the same as
    /// `Some(false)`, which means evaluated and nothing passed the cut, so a
    /// filter must not read absence as "no host".
    #[serde(default)]
    pub hosted: Option<bool>,
    /// Copy of `host_galaxy.best_host`, so alert searches can cut on it without reading aux.
    #[serde(default)]
    #[avro(default = "null")]
    pub best_host: Option<HostSummary>,
    /// Detections at this position span more than 0.01 day (about 15 minutes).
    pub stationary: bool,
    pub photstats: PerBandProperties,
    pub multisurvey_photstats: Option<PerBandProperties>,
    /// `None` means never evaluated, not "not an asteroid".
    #[serde(default)]
    pub sso: Option<ZtfSsoAssociation>,
    #[serde(default)]
    pub activity: Option<ActivityMetrics>,
    /// Per-object detection-history summary for history-aware filters (pos/neg
    /// detection counts, first/last negative epoch, rolling 30-day counts).
    /// `None` on alerts enriched before this field existed.
    #[serde(default)]
    pub detection_history: Option<DetectionHistory>,
    #[serde(default)]
    pub multisurvey_detection_history: Option<MultisurveyDetectionHistory>,
    /// Detection episodes, for finding sources that outburst more than once.
    /// `None` on alerts enriched before this field existed.
    pub episode_history: Option<EpisodeHistory>,
    #[serde(default)]
    pub variability: Option<PerBandVariability>,
}

/// Field order matches the ONNX output index (0-7).
///
/// Used both for the calibrated leaf probabilities and for the raw Dirichlet
/// `alpha`, which share these eight class keys.
///
/// `#[serdavro]` rather than `AvroSchema`, so the filter schema carries the
/// stored class names (`AGN-like`, ...) instead of the Rust field names.
#[serdavro]
#[derive(Debug, Clone, Deserialize, Serialize, utoipa::ToSchema)]
pub struct AppleCiderClassProbs {
    #[serde(rename = "AGN-like")]
    pub agn_like: f32,
    #[serde(rename = "Accreting WD Var")]
    pub accreting_wd_var: f32,
    #[serde(rename = "Other Stellar Var")]
    pub other_stellar_var: f32,
    #[serde(rename = "TDE")]
    pub tde: f32,
    #[serde(rename = "Ia-like SN")]
    pub ia_like_sn: f32,
    #[serde(rename = "Stripped Envelope SN")]
    pub stripped_envelope_sn: f32,
    #[serde(rename = "H-rich CCSN")]
    pub h_rich_ccsn: f32,
    #[serde(rename = "Superluminous SN")]
    pub superluminous_sn: f32,
}

impl AppleCiderClassProbs {
    pub(crate) fn from_probs(p: &[f32]) -> Option<Self> {
        if p.len() < 8 {
            return None;
        }
        Some(Self {
            agn_like: p[0],
            accreting_wd_var: p[1],
            other_stellar_var: p[2],
            tde: p[3],
            ia_like_sn: p[4],
            stripped_envelope_sn: p[5],
            h_rich_ccsn: p[6],
            superluminous_sn: p[7],
        })
    }

    pub(crate) fn from_slice_f64(p: &[f64]) -> Option<Self> {
        let as_f32: Vec<f32> = p.iter().map(|&v| v as f32).collect();
        Self::from_probs(&as_f32)
    }
}

/// ZTF alert ML classifier scores
#[derive(Debug, Clone, Deserialize, Serialize, AvroSchema, utoipa::ToSchema)]
pub struct ZtfAlertClassifications {
    /// ACAI score for a hosted transient, such as a supernova on its galaxy (Duev et al. 2021).
    pub acai_h: f32,
    /// ACAI score for a nuclear transient, at the center of its host.
    pub acai_n: f32,
    /// ACAI score for a variable star.
    pub acai_v: f32,
    /// ACAI score for an orphan transient, with no visible host.
    pub acai_o: f32,
    /// ACAI score for a bogus alert, a subtraction artifact: keep low values.
    pub acai_b: f32,
    /// BTSbot score for a bright extragalactic transient worth a spectrum (Rehemtulla et al. 2024).
    pub btsbot: f32,
    /// Calibrated, prior-adjusted leaf probabilities. Previously the raw head
    /// output; `applecider_outputs.alpha` still recovers that exactly.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub applecider_fusion: Option<AppleCiderFusion>,
    /// Evidence, hierarchy and abstention decision, all derived from `alpha`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub applecider_outputs: Option<AppleCiderOutputs>,
    /// Goes to Milvus, never to Mongo, so it is kept out of the filter schema.
    #[serde(skip_serializing)]
    #[avro(skip)]
    pub fusion_embedding: Option<Vec<f32>>,
}

/// Every alert that reaches inference has a decoded triplet and a metadata
/// vector, so those flags are true whenever an output exists; `redshift` is
/// false because the deployed export has no input for it.
const APPLECIDER_MODALITIES: AppleCiderModalities = AppleCiderModalities {
    photometry: true,
    science_stamp: true,
    reference_stamp: true,
    metadata: true,
    redshift: false,
};

const CIDER_MAX_LC_SPAN_DAYS: f64 = 100.0;
const CIDER_MIN_PHOTOMETRY_POINTS: usize = 2;

const ACAI_BTS_NAMES: [&str; 6] = ["acai_h", "acai_n", "acai_v", "acai_o", "acai_b", "btsbot"];

/// Per-object program for Milvus, from this alert and every prior detection:
/// public (1) if any detection is public, else partnership (2) if any is
/// partnership, else private (3). Other values are ignored; `None` means none
/// of these was found, and the object is not stored.
fn milvus_programid(alert_programid: i32, prv_candidates: &[ZtfPhotometry]) -> Option<i32> {
    const PUBLIC: i32 = ProgramId::Public as i32;
    const PARTNERSHIP: i32 = ProgramId::Partnership as i32;
    // `ProgramId` names 3 after Caltech, but it holds every private program.
    const PRIVATE: i32 = ProgramId::Caltech as i32;

    let programids = || {
        prv_candidates
            .iter()
            .map(|p| p.programid)
            .chain([alert_programid])
            .filter(|pid| matches!(*pid, PUBLIC | PARTNERSHIP | PRIVATE))
    };
    if programids().next().is_none() {
        None
    } else if programids().any(|pid| pid == PUBLIC) {
        Some(PUBLIC)
    } else if programids().any(|pid| pid == PARTNERSHIP) {
        Some(PARTNERSHIP)
    } else {
        Some(PRIVATE)
    }
}

struct AlertWork {
    candid: i64,
    programid: i32,
    properties: ZtfAlertProperties,
    /// Kept for AppleCiDER's metadata vector; ACAI and BTSbot read the alert
    /// packet directly.
    all_bands_properties: AllBandsProperties,
    cutouts: AlertCutout,
    alert: ZtfAlertForEnrichment,
    ztf_lightcurve: Vec<PhotometryMag>,
}

impl AlertWork {
    fn cider_eligible(&self) -> bool {
        let lc = &self.ztf_lightcurve;
        !self.properties.rock
            && lc.len() >= CIDER_MIN_PHOTOMETRY_POINTS
            && lc
                .last()
                .and_then(|last| lc.first().map(|first| last.time - first.time))
                .unwrap_or(f64::MAX)
                <= CIDER_MAX_LC_SPAN_DAYS
    }
}

pub struct ZtfEnrichmentWorker {
    input_queue: String,
    output_queue: String,
    client: mongodb::Client,
    alert_collection: Collection<Document>,
    /// MPC orbital elements, refreshed nightly by `mpcorb_ingest`.
    mpc_orbits: Collection<Document>,
    /// Fitted per-object phase curves, rebuilt by `sso_baselines`.
    sso_baselines: Collection<Document>,
    alert_cutout_storage: CutoutStorage,
    alert_pipeline: Vec<Document>,
    /// Shared ONNX models (loaded once, shared across all enrichment workers
    /// via Arc). On Linux+`gpu` this also owns the per-device CUDA stream.
    models: Arc<SharedModels>,
    /// This worker's own light-curve fit contexts; `None` for a CPU set.
    #[cfg(feature = "gpu")]
    fits: Option<FitContexts>,
    babamul: Option<Babamul>,
    /// Sink for fusion embeddings, upserted after classification. Inert when
    /// `milvus.write_embeddings` is false, and self-pausing while Milvus is
    /// unreachable so an outage there never stalls enrichment.
    milvus: MilvusSink,
    gpu_enabled: bool,
    /// Enrichment set stamped onto every alert this worker enriches.
    enrichment_set: i64,
    /// Alerts per batch; also the largest ONNX input shape. See [`EnrichmentWorkerConfig::batch_size`].
    batch_size: usize,
}

/// Smallest halving of `cap` that holds `n` rows: few shapes keep the CUDA arena bounded.
fn inference_rows(n: usize, cap: usize) -> usize {
    const MIN_ROWS: usize = 8;
    let mut rows = cap;
    while rows.div_ceil(2) >= n.max(MIN_ROWS) {
        rows = rows.div_ceil(2);
    }
    rows
}

fn position_index(indices: &[usize]) -> HashMap<usize, usize> {
    indices
        .iter()
        .enumerate()
        .map(|(pos, idx)| (*idx, pos))
        .collect()
}

/// The alert's ZTF photometry up to its own epoch, as the GP fit takes it.
/// A matched LSST object's photometry is left out.
fn gp_observations(alert: &ZtfAlertForEnrichment, config: &rust_gp::GpConfig) -> Vec<rust_gp::Obs> {
    let jd = alert.candidate.candidate.jd;
    // Alert photometry ahead of forced, so it is kept for an exposure both report.
    let points = alert
        .prv_candidates
        .iter()
        .chain(&alert.prv_nondetections)
        .chain(&alert.fp_hists)
        .filter(|p| p.jd <= jd)
        .filter_map(ZtfPhotometry::to_gp_point);
    gp_fit::observations(points, config)
}

#[cfg(feature = "gpu")]
fn to_villar_photometry(p: &PhotometryMag) -> Option<villar_pso::PhotometryMag> {
    let band = match p.band {
        Band::G => villar_pso::Band::G,
        Band::R => villar_pso::Band::R,
        _ => return None,
    };
    Some(villar_pso::PhotometryMag {
        time: p.time,
        mag: p.mag,
        mag_err: p.mag_err,
        band,
    })
}

/// The alert's own ZTF photometry up to its epoch, as the SBPL fit takes it:
/// detections under the same SNR cuts as the rest of enrichment, keeping only
/// positive-difference points.
///
/// The sign is read from `psfFlux` because `magpsf` is the magnitude of its
/// absolute value: without the test, a variable fading below its reference
/// would read as a brightening.
#[cfg_attr(not(feature = "gpu"), allow(dead_code))]
fn sbpl_photometry(
    prv_candidates: &[ZtfPhotometry],
    fp_hists: &[ZtfPhotometry],
    jd: f64,
) -> Vec<PhotometryMag> {
    let positive_by_jd = |p: &&ZtfPhotometry| p.jd <= jd && p.flux.is_some_and(|f| f > 0.0);
    let mut lightcurve: Vec<PhotometryMag> = prv_candidates
        .iter()
        .filter(positive_by_jd)
        .filter_map(|p| p.to_photometry_mag(None))
        .chain(
            fp_hists
                .iter()
                .filter(positive_by_jd)
                .filter_map(|p| p.to_photometry_mag(Some(3.0))),
        )
        .collect();
    // Of two copies of one exposure, deduplication keeps the smaller-error one;
    // the sort is stable, so the alert's own wins a tie.
    prepare_photometry(&mut lightcurve);
    lightcurve
}

/// The SBPL fit's earliest onset: the JD of the latest alert non-detection
/// before the light curve's first point, if its limit is fainter than that
/// point. A shallower limit does not rule out the source being there already.
#[cfg_attr(not(feature = "gpu"), allow(dead_code))]
fn sbpl_t0_min(prv_nondetections: &[ZtfPhotometry], lightcurve: &[PhotometryMag]) -> Option<f64> {
    let first = lightcurve.first()?;
    prv_nondetections
        .iter()
        .filter(|p| p.jd < first.time)
        .max_by(|a, b| a.jd.total_cmp(&b.jd))
        .filter(|p| p.diffmaglim > first.mag as f64)
        .map(|p| p.jd)
}

/// Longest light curve the SBPL fit takes, days. ZTF loses optical afterglows
/// within a few weeks, so a longer history belongs to another kind of source.
const SBPL_MAX_SPAN_DAYS: f64 = 30.0;

/// Whether a light curve sorted by time is short enough for the SBPL fit.
#[cfg_attr(not(feature = "gpu"), allow(dead_code))]
fn sbpl_within_span(lightcurve: &[PhotometryMag]) -> bool {
    match (lightcurve.first(), lightcurve.last()) {
        (Some(first), Some(last)) => last.time - first.time <= SBPL_MAX_SPAN_DAYS,
        _ => true,
    }
}

/// Group photometry into sbpl-pso's per-band flux map (µJy, zeropoint 23.9),
/// keyed by the band names sbpl-pso looks effective frequencies up by.
#[cfg(feature = "gpu")]
fn to_sbpl_bands(lightcurve: &[PhotometryMag]) -> HashMap<String, sbpl_pso::BandData> {
    let mut bands: HashMap<String, sbpl_pso::BandData> = HashMap::new();
    for p in lightcurve {
        let name = match p.band {
            Band::G => "g",
            Band::R => "r",
            Band::I => "i",
            _ => continue,
        };
        let (flux, flux_err) = sbpl_pso::mag_to_flux(p.mag as f64, p.mag_err as f64);
        let band = bands.entry(name.to_string()).or_default();
        band.times.push(p.time);
        band.fluxes.push(flux);
        band.flux_errs.push(flux_err);
    }
    bands
}

/// SBPL fits that decline after the break (`alpha2 <= 0`) and, before it,
/// either rise to a peak (`alpha1 > 0`) or already decline (`alpha1 < 0`), as a
/// GRB afterglow does before its jet break.
#[cfg(feature = "gpu")]
fn sbpl_pso_config() -> sbpl_pso::PsoConfig {
    sbpl_pso::PsoConfig {
        // Afterglow closure relations put the pre-break decline at -0.75 to -2
        // for electron index p = 2-3, and shallower with energy injection.
        alpha1_min: -3.0,
        alpha1_max: 10.0,
        alpha2_min: -10.0,
        alpha2_max: 0.0,
        // The rising and declining shapes are separate basins. On replayed
        // alerts of AT 2026fgk from +10 d, 63-83% of seeds reached the best fit
        // at 10 restarts (one alert 10%); 20 reached 83-100% but took 5.7x the
        // GPU time of the 3-restart peak fit on a 750-alert batch.
        n_restarts: 10,
        ..Default::default()
    }
}

/// The `sbpl_fit.*` fields for one alert, NaN wherever the fit has no value.
#[cfg(feature = "gpu")]
fn sbpl_fit_doc(result: &sbpl_pso::SbplResult) -> Document {
    let fields = [
        ("alpha1", result.alpha1),
        ("alpha2", result.alpha2),
        ("beta", result.beta),
        ("logd", result.logd),
        ("loga", result.loga),
        ("tb", result.tb),
        ("t0", result.t0),
        ("alpha1_err", result.alpha1_err),
        ("alpha2_err", result.alpha2_err),
        ("beta_err", result.beta_err),
        ("logd_err", result.logd_err),
        ("loga_err", result.loga_err),
        ("tb_err", result.tb_err),
        ("t0_err", result.t0_err),
        ("reduced_chi2", result.reduced_chi2),
    ];
    let mut set_doc = doc! {
        "sbpl_fit.n_obs": result.n_obs as i64,
        "sbpl_fit.n_bands": result.n_bands as i64,
    };
    for (name, value) in fields {
        set_doc.insert(format!("sbpl_fit.{}", name), value.unwrap_or(f64::NAN));
    }
    set_doc
}

/// A result with nothing fitted, for alerts the fit never ran on.
#[cfg(feature = "gpu")]
fn unfitted_sbpl(n_obs: usize, n_bands: usize) -> sbpl_pso::SbplResult {
    sbpl_pso::SbplResult {
        alpha1: None,
        alpha2: None,
        beta: None,
        logd: None,
        loga: None,
        tb: None,
        t0: None,
        alpha1_err: None,
        alpha2_err: None,
        beta_err: None,
        logd_err: None,
        loga_err: None,
        tb_err: None,
        t0_err: None,
        reduced_chi2: None,
        n_obs,
        n_bands,
    }
}

#[async_trait::async_trait]
impl EnrichmentWorker for ZtfEnrichmentWorker {
    #[instrument(skip(shared_models), err)]
    async fn new(
        config_path: &str,
        shared_models: Option<Arc<SharedModels>>,
    ) -> Result<Self, EnrichmentWorkerError> {
        let config = AppConfig::from_path(config_path)?;
        let db: Database = config.build_db().await?;
        let client = db.client().clone();
        let alert_collection = db.collection("ZTF_alerts");
        let mpc_orbits = db.collection(ORBITS_COLLECTION);
        let sso_baselines = db.collection(BASELINES_COLLECTION);
        let alert_cutout_storage = config.build_cutout_storage(&Survey::Ztf).await?;

        // CPU workers each load their own models: no mutex contention.
        // Loaded before resolving the set, which publishes it as what this worker runs.
        let models = match shared_models {
            Some(models) => models,
            None => SharedModels::load(None)?,
        };
        #[cfg(feature = "gpu")]
        let fits = models
            .gpu_ctx
            .as_ref()
            .map(|ctx| FitContexts::new(ctx.device_id()))
            .transpose()?;

        crate::enrichment::version::initialize_indexes(&db).await?;
        // A GPU build with the GPU off in config computes no `villar_fit`.
        #[cfg(feature = "gpu")]
        let gpu_active = models.gpu_ctx.is_some();
        #[cfg(not(feature = "gpu"))]
        let gpu_active = false;
        let enrichment_set = crate::enrichment::version::resolve_current_set(
            &db,
            "ztf",
            crate::enrichment::version::ZTF_MODELS,
            gpu_active,
        )
        .await?
        .id;
        tracing::info!(enrichment_set, "enrichment set resolved");

        let input_queue = "ZTF_alerts_enrichment_queue".to_string();
        let output_queue = "ZTF_alerts_filter_queue".to_string();

        let babamul: Option<Babamul> = if config.babamul.enabled {
            Some(Babamul::new(&config))
        } else {
            None
        };

        let batch_size = config
            .workers
            .get(&Survey::Ztf)
            .ok_or(EnrichmentWorkerError::WorkerConfigMissing(Survey::Ztf))?
            .enrichment
            .batch_size;

        let milvus_queue = if config.milvus.write_embeddings && config.milvus.backup_queue.enabled {
            match config.build_redis().await {
                Ok(con) => Some(BackupQueue::new(
                    con,
                    "ZTF_milvus_embedding_backup_queue".to_string(),
                    config.milvus.backup_queue.max_rows,
                )),
                Err(error) => {
                    warn!(
                        %error,
                        "could not open the milvus backup queue; embeddings \
                         rejected during an outage will be dropped"
                    );
                    None
                }
            }
        } else {
            None
        };

        let milvus = MilvusSink::connect_or_degrade(&config.milvus, milvus_queue).await;

        Ok(ZtfEnrichmentWorker {
            enrichment_set,
            input_queue,
            output_queue,
            client,
            alert_collection,
            mpc_orbits,
            sso_baselines,
            alert_cutout_storage,
            alert_pipeline: add_decam_match(create_ztf_alert_pipeline(false)),
            models,
            #[cfg(feature = "gpu")]
            fits,
            babamul,
            milvus,
            gpu_enabled: config.gpu.is_active(),
            batch_size,
        })
    }

    fn survey() -> Survey {
        Survey::Ztf
    }

    fn disable_babamul(&mut self) {
        self.babamul = None;
    }

    fn input_queue_name(&self) -> String {
        self.input_queue.clone()
    }

    fn output_queue_name(&self) -> String {
        self.output_queue.clone()
    }

    async fn on_idle(&mut self) {
        self.milvus.drain_when_idle().await;
    }

    #[instrument(skip_all, err)]
    async fn process_alerts(
        &mut self,
        candids: &[i64],
    ) -> Result<Vec<String>, EnrichmentWorkerError> {
        let alerts: Vec<ZtfAlertForEnrichment> =
            fetch_alerts(candids, &self.alert_pipeline, &self.alert_collection).await?;

        if alerts.len() != candids.len() {
            warn!(
                "only {} alerts fetched from {} candids",
                alerts.len(),
                candids.len()
            );
        }
        if alerts.is_empty() {
            return Ok(vec![]);
        }

        let mut candid_to_cutouts = self
            .alert_cutout_storage
            .retrieve_multiple_cutouts(candids, true)
            .await?;

        if candid_to_cutouts.len() != alerts.len() {
            warn!(
                "only {} cutouts fetched from {} candids",
                candid_to_cutouts.len(),
                alerts.len()
            );
        }

        let now = flare::Time::now().to_jd();

        let mut updates = Vec::new();
        let mut processed_alerts = Vec::new();
        let mut enriched_alerts: Vec<BabamulZtfAlert> = Vec::new();
        // Fusion embeddings to write to Milvus, collected only when the
        // integration is enabled and the alert produced an embedding.
        let mut embedding_rows: Vec<EmbeddingRow> = Vec::new();

        // Independent reads: awaiting them in turn pays each round trip.
        let (orbits, sso_history, baselines) = tokio::join!(
            Self::fetch_orbits(&self.mpc_orbits, &alerts),
            Self::fetch_sso_history(&self.alert_collection, &alerts),
            Self::fetch_baselines(&self.sso_baselines, &alerts),
        );

        let batch_size = alerts.len();
        let mut skipped_empty_lightcurve: Vec<i64> = Vec::new();
        let mut work_items: Vec<AlertWork> = Vec::with_capacity(alerts.len());
        let gp_config = gp_fit::gp_config();
        // One per work item, in the same order.
        let mut gp_inputs: Vec<(i64, Vec<rust_gp::Obs>)> = Vec::with_capacity(alerts.len());
        let mut fit_inputs: Vec<FitInput> = Vec::with_capacity(alerts.len());
        #[cfg(feature = "gpu")]
        let mut villar_inputs: Vec<(i64, Vec<PhotometryMag>)> = Vec::new();
        // (candid, light curve, t0_min)
        #[cfg(feature = "gpu")]
        let mut sbpl_inputs: Vec<(i64, Vec<PhotometryMag>, Option<f64>)> = Vec::new();
        for alert in alerts {
            let candid = alert.candid;
            let cutouts = candid_to_cutouts
                .remove(&candid)
                .ok_or_else(|| EnrichmentWorkerError::MissingCutouts(candid))?;
            let (properties, all_bands_properties, programid, fit_lightcurve, ztf_lightcurve) =
                match Self::alert_properties(&alert, &orbits, &sso_history, &baselines) {
                    Ok(v) => v,
                    // Skip the alert instead of aborting the batch: the queue keeps draining.
                    Err(EnrichmentWorkerError::EmptyLightcurve(_)) => {
                        skipped_empty_lightcurve.push(candid);
                        debug!(candid, "skipping alert: empty lightcurve after filtering");
                        continue;
                    }
                    Err(e) => return Err(e),
                };
            // Known solar-system objects are passed with no photometry, so each fit
            // still writes its unfitted fields; the fits apply their own minimum-data cuts.
            let fit = !properties.rock;
            let fit_lightcurve = if fit { fit_lightcurve } else { Vec::new() };
            #[cfg(feature = "gpu")]
            if self.fits.is_some() {
                villar_inputs.push((candid, fit_lightcurve.clone()));
                let mut lightcurve = if fit {
                    sbpl_photometry(
                        &alert.prv_candidates,
                        &alert.fp_hists,
                        alert.candidate.candidate.jd,
                    )
                } else {
                    Vec::new()
                };
                if !sbpl_within_span(&lightcurve) {
                    lightcurve.clear();
                }
                let t0_min = sbpl_t0_min(&alert.prv_nondetections, &lightcurve);
                sbpl_inputs.push((candid, lightcurve, t0_min));
            }
            fit_inputs.push(ztf_fit_input(&alert, fit_lightcurve));

            let observations = if fit {
                gp_observations(&alert, &gp_config)
            } else {
                Vec::new()
            };
            gp_inputs.push((candid, observations));
            work_items.push(AlertWork {
                candid,
                programid,
                properties,
                all_bands_properties,
                cutouts,
                alert,
                ztf_lightcurve,
            });
        }

        if !skipped_empty_lightcurve.is_empty() {
            warn!(
                skipped = skipped_empty_lightcurve.len(),
                enriched = work_items.len(),
                batch_size,
                "skipped alerts with empty lightcurves during enrichment"
            );
            // Stamped anyway, or `stale` would reselect and skip them on every run.
            updates.extend(skipped_empty_lightcurve.iter().map(|candid| {
                WriteModel::UpdateOne(
                    UpdateOneModel::builder()
                        .namespace(self.alert_collection.namespace())
                        .filter(doc! { "_id": *candid })
                        .update(doc! { "$set": { "enrichment_set": self.enrichment_set } })
                        .build(),
                )
            }));
        }

        // CPU-only, so the fits run on the Rayon pool while inference holds this thread.
        let span = tracing::Span::current();
        let gp_span = span.clone();
        let gp_task = tokio::task::spawn_blocking(move || {
            gp_span.in_scope(|| gp_fit::fit_many(&gp_inputs, &gp_config))
        });
        let fits_task = tokio::task::spawn_blocking(move || {
            span.in_scope(|| lightcurve_fits::fit_many(&fit_inputs))
        });

        let classifications_list = self.classify(&self.models, &work_items)?;

        let mut gp_fits = gp_task
            .await
            .inspect_err(|e| warn!("GP fitting failed for the whole batch: {}", e))
            .ok()
            .map(Vec::into_iter);
        let mut fits = fits_task
            .await
            .unwrap_or_else(|e| {
                warn!("light curve fitting failed for the whole batch: {}", e);
                Vec::new()
            })
            .into_iter();

        for (item, mut classifications) in work_items.into_iter().zip(classifications_list) {
            // Extracting the fusion embedding from the classifications
            let fusion_embedding = classifications
                .as_mut()
                .and_then(|cls| cls.fusion_embedding.take());

            let mut set_doc = doc! {
                "properties": mongify(&item.properties),
                "updated_at": now,
                // Stamped even when a model declined the alert: `MissingField` fills those in.
                "enrichment_set": self.enrichment_set,
            };
            if let Some(cls) = &classifications {
                set_doc.insert("classifications", mongify(cls));
            }
            // Every key null when the light curve could not be fitted, absent
            // when fitting never ran, so a backfill can select on the missing key.
            if let Some(fit) = gp_fits.as_mut().and_then(Iterator::next) {
                set_doc.insert("gp_fit", fit);
            }
            if let Some(Some(fit)) = fits.next() {
                set_doc.insert("arnett_fit", mongify(&fit.arnett));
                set_doc.insert("thermal_fit", mongify(&fit.thermal));
                set_doc.insert("kilonova_fit", fit.kilonova.as_ref().map(mongify));
            }

            updates.push(WriteModel::UpdateOne(
                UpdateOneModel::builder()
                    .namespace(self.alert_collection.namespace())
                    .filter(doc! {"_id": item.candid})
                    .update(doc! { "$set": set_doc })
                    .build(),
            ));
            processed_alerts.push(format!("{},{}", item.programid, item.candid));

            if self.milvus.is_writing() {
                let programid = milvus_programid(item.programid, &item.alert.prv_candidates);
                if let (Some(embedding), Some(programid)) = (fusion_embedding, programid) {
                    embedding_rows.push(EmbeddingRow {
                        object_id: item.alert.object_id.clone(),
                        embedding,
                        candid: item.candid,
                        jd: item.alert.candidate.candidate.jd,
                        programid,
                    });
                }
            }

            if self.babamul.is_some() {
                enriched_alerts.push(BabamulZtfAlert::from_alert_and_properties(
                    item.alert,
                    item.properties,
                ));
            }
        }

        // bulk_write rejects an empty operation list.
        if !updates.is_empty() {
            self.client.bulk_write(updates).await?;
        }

        // Writing fusion embeddings to Milvus. Never fails the batch: the
        // alerts are already persisted in Mongo by this point.
        self.milvus.upsert(&embedding_rows).await;

        // Light-curve fitting needs SharedModels loaded on a GPU device.
        #[cfg(feature = "gpu")]
        if let Some(fits) = self.fits.as_ref() {
            // Each fit alternates kernels with CPU work on its own stream, so
            // side by side they overlap. Both crates bind the device per call.
            let span = tracing::Span::current();
            let (villar_updates, sbpl_updates) = std::thread::scope(|scope| {
                let villar = scope.spawn(|| {
                    span.in_scope(|| self.villar_fit_updates(&fits.villar, &villar_inputs))
                });
                let sbpl = self.sbpl_fit_updates(&fits.sbpl, &sbpl_inputs);
                let villar = villar
                    .join()
                    .unwrap_or_else(|p| std::panic::resume_unwind(p));
                (villar, sbpl)
            });
            let fit_updates: Vec<WriteModel> =
                villar_updates.into_iter().chain(sbpl_updates).collect();

            if !fit_updates.is_empty() {
                if let Err(e) = self.client.bulk_write(fit_updates).await {
                    // The stamp stays: `MissingField` picks up the missing fits.
                    warn!("failed to write light-curve fit results: {}", e);
                }
            }
        }

        // Babamul is a side output: its failure must not keep the batch from
        // reaching the filter queue.
        if let Some(babamul) = self.babamul.as_ref() {
            if let Err(error) = babamul.process_ztf_alerts(enriched_alerts).await {
                log_error!(error, "failed to publish enriched ZTF alerts to Babamul");
            }
        }

        Ok(processed_alerts)
    }
}

#[cfg(feature = "gpu")]
impl ZtfEnrichmentWorker {
    /// `$set` of `fields` on one alert document.
    fn set_update(&self, candid: i64, fields: Document) -> WriteModel {
        WriteModel::UpdateOne(
            UpdateOneModel::builder()
                .namespace(self.alert_collection.namespace())
                .filter(doc! { "_id": candid })
                .update(doc! { "$set": fields })
                .build(),
        )
    }

    /// Villar fits for `inputs`, one update per alert (see docs/villar-fit.md).
    #[instrument(skip_all, fields(n_alerts = inputs.len()))]
    fn villar_fit_updates(
        &self,
        gpu_ctx: &GpuContext,
        inputs: &[(i64, Vec<PhotometryMag>)],
    ) -> Vec<WriteModel> {
        // Same keys as a successful fit, all NaN, so consumers see one schema.
        let nan_set_doc = {
            let mut d = doc! {
                "villar_fit.reduced_chi2": f64::NAN,
                "villar_fit.peak_mag": f64::NAN,
                "villar_fit.t_peak": f64::NAN,
            };
            for filt in villar_pso::FILTERS {
                for pname in villar_pso::PARAM_NAMES {
                    d.insert(format!("villar_fit.{}_{}", pname, filt), f64::NAN);
                }
            }
            d
        };

        let mut villar_updates: Vec<WriteModel> = Vec::new();
        let mut fittable: Vec<(i64, SourceData)> = Vec::new();
        for (candid, lc) in inputs {
            let villar_lc: Vec<villar_pso::PhotometryMag> =
                lc.iter().filter_map(to_villar_photometry).collect();
            match villar_pso::preprocess_from_photometry(&villar_lc) {
                Ok(preproc) => fittable.push((
                    *candid,
                    SourceData {
                        name: candid.to_string(),
                        data: preproc,
                    },
                )),
                Err(e) => {
                    trace!(candid, "skipping Villar fit: {}", e);
                    villar_updates.push(self.set_update(*candid, nan_set_doc.clone()));
                }
            }
        }

        if !fittable.is_empty() {
            let (candids, sources): (Vec<i64>, Vec<SourceData>) = fittable.into_iter().unzip();
            let source_refs: Vec<&SourceData> = sources.iter().collect();
            let pso_config = villar_pso::PsoConfig::default();

            let batch_result = GpuBatchData::new(gpu_ctx, &source_refs);

            match batch_result
                .and_then(|batch| gpu_ctx.batch_pso_multi_seed(&batch, &source_refs, &pso_config))
            {
                Ok(results) => {
                    for (result, candid) in results.into_iter().zip(candids) {
                        let mut set_doc = doc! {
                            "villar_fit.reduced_chi2": result.reduced_chi2,
                            "villar_fit.peak_mag": result.peak_mag,
                            "villar_fit.t_peak": result.t_peak,
                        };
                        for (key, val) in result.params_mag.to_named_map() {
                            set_doc.insert(format!("villar_fit.{}", key), val);
                        }
                        villar_updates.push(self.set_update(candid, set_doc));
                    }
                }
                Err(e) => {
                    warn!("GPU Villar batch fitting failed: {}", e);
                    villar_updates.extend(
                        candids
                            .into_iter()
                            .map(|c| self.set_update(c, nan_set_doc.clone())),
                    );
                }
            }
        }

        villar_updates
    }

    /// SBPL fits for `inputs`, one update per alert (see docs/sbpl-fit.md).
    ///
    /// An alert the fit skips, or one in a batch the GPU fails, is written with
    /// NaN parameters, so consumers see one schema.
    #[instrument(skip_all, fields(n_alerts = inputs.len()))]
    fn sbpl_fit_updates(
        &self,
        sbpl_ctx: &sbpl_gpu::GpuContext,
        inputs: &[(i64, Vec<PhotometryMag>, Option<f64>)],
    ) -> Vec<WriteModel> {
        // Bounds are fixed per source in prepare_source; batch_fit reads only
        // the effort and seed.
        let config = sbpl_pso_config();

        let mut sbpl_updates: Vec<WriteModel> = Vec::new();
        let mut fittable: Vec<(i64, sbpl_gpu::SourceData)> = Vec::new();
        for (candid, lc, t0_min) in inputs {
            let source_config = sbpl_pso::PsoConfig {
                t0_min: *t0_min,
                ..config.clone()
            };
            match sbpl_pso::prepare_source(&to_sbpl_bands(lc), &source_config) {
                sbpl_pso::Preparation::Ready(prepared) => fittable.push((
                    *candid,
                    sbpl_gpu::SourceData {
                        name: candid.to_string(),
                        prepared,
                    },
                )),
                sbpl_pso::Preparation::Unfittable(result) => {
                    trace!(
                        candid,
                        n_obs = result.n_obs,
                        n_bands = result.n_bands,
                        "skipping SBPL fit: too little data"
                    );
                    sbpl_updates.push(self.set_update(*candid, sbpl_fit_doc(&result)));
                }
                sbpl_pso::Preparation::Empty => {
                    trace!(candid, "skipping SBPL fit: no g, r or i photometry");
                    sbpl_updates.push(self.set_update(*candid, sbpl_fit_doc(&unfitted_sbpl(0, 0))));
                }
            }
        }

        if !fittable.is_empty() {
            let (candids, sources): (Vec<i64>, Vec<sbpl_gpu::SourceData>) =
                fittable.into_iter().unzip();

            match sbpl_gpu::GpuBatchData::new(sbpl_ctx, &sources)
                .and_then(|batch| sbpl_ctx.batch_fit(&batch, &config))
            {
                Ok(results) => {
                    for (result, candid) in results.iter().zip(candids) {
                        sbpl_updates.push(self.set_update(candid, sbpl_fit_doc(result)));
                    }
                }
                Err(e) => {
                    warn!("GPU SBPL batch fitting failed: {}", e);
                    for (source, candid) in sources.iter().zip(candids) {
                        let unfitted =
                            unfitted_sbpl(source.prepared.n_obs, source.prepared.n_bands);
                        sbpl_updates.push(self.set_update(candid, sbpl_fit_doc(&unfitted)));
                    }
                }
            }
        }

        sbpl_updates
    }
}

/// Leaves `enrichment_set` alone: the classifications it stamps are not recomputed.
pub struct ZtfSubsetWorker {
    client: mongodb::Client,
    alert_collection: Collection<Document>,
    mpc_orbits: Collection<Document>,
    sso_baselines: Collection<Document>,
    alert_pipeline: Vec<Document>,
    properties: Vec<String>,
    gp_fit: bool,
}

#[async_trait::async_trait]
impl EnrichmentWorker for ZtfSubsetWorker {
    #[instrument(skip(_shared_models), err)]
    async fn new(
        config_path: &str,
        _shared_models: Option<Arc<SharedModels>>,
    ) -> Result<Self, EnrichmentWorkerError> {
        let config = AppConfig::from_path(config_path)?;
        let db: Database = config.build_db().await?;
        Ok(ZtfSubsetWorker {
            client: db.client().clone(),
            alert_collection: db.collection("ZTF_alerts"),
            mpc_orbits: db.collection(ORBITS_COLLECTION),
            sso_baselines: db.collection(BASELINES_COLLECTION),
            alert_pipeline: add_decam_match(create_ztf_alert_pipeline(false)),
            properties: Vec::new(),
            gp_fit: false,
        })
    }

    fn survey() -> Survey {
        Survey::Ztf
    }

    fn disable_babamul(&mut self) {}

    fn write_only(&mut self, properties: Vec<String>, gp_fit: bool) -> bool {
        self.properties = properties;
        self.gp_fit = gp_fit;
        true
    }

    fn input_queue_name(&self) -> String {
        "ZTF_alerts_enrichment_queue".to_string()
    }

    fn output_queue_name(&self) -> String {
        "ZTF_alerts_filter_queue".to_string()
    }

    #[instrument(skip_all, err)]
    async fn process_alerts(
        &mut self,
        candids: &[i64],
    ) -> Result<Vec<String>, EnrichmentWorkerError> {
        let alerts: Vec<ZtfAlertForEnrichment> =
            fetch_alerts(candids, &self.alert_pipeline, &self.alert_collection).await?;
        if alerts.is_empty() {
            return Ok(vec![]);
        }

        let orbits = ZtfEnrichmentWorker::fetch_orbits(&self.mpc_orbits, &alerts).await;

        let gp_task = self.gp_fit.then(|| {
            let gp_config = gp_fit::gp_config();
            let inputs: Vec<(i64, Vec<rust_gp::Obs>)> = alerts
                .iter()
                .map(|alert| {
                    let observations = if is_rock(&alert.candidate.candidate, &orbits) {
                        Vec::new()
                    } else {
                        gp_observations(alert, &gp_config)
                    };
                    (alert.candid, observations)
                })
                .collect();
            tokio::task::spawn_blocking(move || gp_fit::fit_many(&inputs, &gp_config))
        });

        let (sso_history, baselines) = if self.properties.is_empty() {
            Default::default()
        } else {
            tokio::join!(
                ZtfEnrichmentWorker::fetch_sso_history(&self.alert_collection, &alerts),
                ZtfEnrichmentWorker::fetch_baselines(&self.sso_baselines, &alerts),
            )
        };

        let mut gp_fits = match gp_task {
            Some(task) => task
                .await
                .inspect_err(|e| warn!("GP fitting failed for the whole batch: {}", e))
                .ok()
                .map(Vec::into_iter),
            None => None,
        };

        let now = flare::Time::now().to_jd();
        let mut updates = Vec::with_capacity(alerts.len());
        let mut processed_alerts = Vec::with_capacity(alerts.len());
        for alert in &alerts {
            let mut set_doc = Document::new();
            if !self.properties.is_empty() {
                match ZtfEnrichmentWorker::alert_properties(
                    alert,
                    &orbits,
                    &sso_history,
                    &baselines,
                ) {
                    Ok((properties, ..)) => {
                        let properties = mongify(&properties);
                        for key in &self.properties {
                            if let Some(value) = properties.get(key) {
                                set_doc.insert(format!("properties.{key}"), value.clone());
                            }
                        }
                    }
                    Err(EnrichmentWorkerError::EmptyLightcurve(_)) => {}
                    Err(e) => return Err(e),
                }
            }
            if let Some(fit) = gp_fits.as_mut().and_then(Iterator::next) {
                set_doc.insert("gp_fit", fit);
            }
            if set_doc.is_empty() {
                continue;
            }
            set_doc.insert("updated_at", now);
            updates.push(WriteModel::UpdateOne(
                UpdateOneModel::builder()
                    .namespace(self.alert_collection.namespace())
                    .filter(doc! { "_id": alert.candid })
                    .update(doc! { "$set": set_doc })
                    .build(),
            ));
            processed_alerts.push(alert.candid.to_string());
        }

        if !updates.is_empty() {
            self.client.bulk_write(updates).await?;
        }
        Ok(processed_alerts)
    }
}

impl ZtfEnrichmentWorker {
    /// Keyed by `ssnamenr` as the alert carries it, not by the MPCORB key.
    async fn fetch_orbits(
        mpc_orbits: &Collection<Document>,
        alerts: &[ZtfAlertForEnrichment],
    ) -> HashMap<String, OrbitalElements> {
        let key_by_name: HashMap<&str, String> = alerts
            .iter()
            .filter_map(|a| a.candidate.candidate.ssnamenr.as_deref())
            .collect::<HashSet<_>>()
            .into_iter()
            .filter_map(|name| normalize_ztf_ssnamenr(name).map(|key| (name, key)))
            .collect();

        if key_by_name.is_empty() {
            return HashMap::new();
        }

        // A number and its "(number)Name" form reduce to the same key.
        let keys: Vec<&String> = key_by_name
            .values()
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();

        let cursor = match mpc_orbits.find(doc! { "_id": { "$in": &keys } }).await {
            Ok(cursor) => cursor,
            Err(e) => {
                warn!("failed to query {}: {}", ORBITS_COLLECTION, e);
                return HashMap::new();
            }
        };

        let docs: Vec<Document> = match cursor.try_collect().await {
            Ok(docs) => docs,
            Err(e) => {
                warn!("failed to read {}: {}", ORBITS_COLLECTION, e);
                return HashMap::new();
            }
        };

        let by_key: HashMap<&str, OrbitalElements> = docs
            .iter()
            .filter_map(|doc| Some((doc.get_str("_id").ok()?, elements_from_document(doc)?)))
            .collect();

        // An empty catalogue looks like every object missing, so say which it is.
        if by_key.is_empty() {
            let catalogue_empty = mpc_orbits
                .estimated_document_count()
                .await
                .is_ok_and(|count| count == 0);
            if catalogue_empty {
                warn!("{} is empty, enriching without geometry", ORBITS_COLLECTION);
            } else {
                debug!(
                    "no elements found in {} for any of {} objects in this batch",
                    ORBITS_COLLECTION,
                    keys.len()
                );
            }
        }

        key_by_name
            .into_iter()
            .filter_map(|(name, key)| Some((name.to_string(), *by_key.get(key.as_str())?)))
            .collect()
    }

    /// Fitted phase curves for the batch's objects, keyed by `ssnamenr` then band.
    ///
    /// One `$in` per batch, for the same reason `fetch_orbits` batches. An object
    /// with no entry is scored against its window alone.
    async fn fetch_baselines(
        sso_baselines: &Collection<Document>,
        alerts: &[ZtfAlertForEnrichment],
    ) -> HashMap<String, HashMap<u8, PhaseCurve>> {
        let names: Vec<&str> = alerts
            .iter()
            .filter_map(|a| a.candidate.candidate.ssnamenr.as_deref())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();

        if names.is_empty() {
            return HashMap::new();
        }

        let cursor = match sso_baselines.find(doc! { "_id": { "$in": &names } }).await {
            Ok(cursor) => cursor,
            Err(e) => {
                warn!("failed to query {}: {}", BASELINES_COLLECTION, e);
                return HashMap::new();
            }
        };
        let docs: Vec<Document> = match cursor.try_collect().await {
            Ok(docs) => docs,
            Err(e) => {
                warn!("failed to read {}: {}", BASELINES_COLLECTION, e);
                return HashMap::new();
            }
        };

        docs.iter()
            .filter_map(|doc| {
                Some((
                    doc.get_str("_id").ok()?.to_string(),
                    curves_from_document(doc),
                ))
            })
            .collect()
    }

    /// A moving object's own recent photometry, keyed by `ssnamenr`.
    ///
    /// `objectId` cannot be used to join a mover's detections, so this reads the
    /// alert collection directly on the `ssnamenr`/`jd` index. One `$in` per
    /// batch, for the same reason `fetch_orbits` batches. Points without geometry
    /// are dropped: the statistic scales every point to the test epoch and
    /// cannot place one whose distances are unknown.
    ///
    /// A failure is not fatal, matching `fetch_orbits`.
    async fn fetch_sso_history(
        alert_collection: &Collection<Document>,
        alerts: &[ZtfAlertForEnrichment],
    ) -> SsoHistory {
        let names: Vec<&str> = alerts
            .iter()
            .filter_map(|a| a.candidate.candidate.ssnamenr.as_deref())
            .collect::<HashSet<_>>()
            .into_iter()
            .collect();

        if names.is_empty() {
            return SsoHistory::default();
        }

        let earliest = alerts
            .iter()
            .map(|a| a.candidate.candidate.jd)
            .fold(f64::INFINITY, f64::min)
            - HISTORY_WINDOW_DAYS;

        let filter = doc! {
            "candidate.ssnamenr": { "$in": &names },
            "candidate.jd": { "$gte": earliest },
            "candidate.ssdistnr": { "$gte": 0.0, "$lt": MAX_SEPARATION_ARCSEC },
        };
        let projection = doc! {
            "_id": 0,
            "candidate.ssnamenr": 1,
            "candidate.jd": 1,
            "candidate.fid": 1,
            "candidate.magpsf": 1,
            "candidate.sigmapsf": 1,
            "candidate.ssdistnr": 1,
            "candidate.ssmagnr": 1,
            "candidate.ndethist": 1,
            "candidate.distnr": 1,
            "candidate.ra": 1,
            "candidate.dec": 1,
            "candidate.seeratio": 1,
            "candidate.classtar": 1,
            "candidate.exptime": 1,
            "properties.sso.helio_dist": 1,
            "properties.sso.topo_dist": 1,
            "properties.sso.phase_angle": 1,
        };

        let cursor = match alert_collection.find(filter).projection(projection).await {
            Ok(cursor) => cursor,
            Err(e) => {
                warn!("failed to query solar system history: {}", e);
                return SsoHistory::default();
            }
        };
        let docs: Vec<Document> = match cursor.try_collect().await {
            Ok(docs) => docs,
            Err(e) => {
                warn!("failed to read solar system history: {}", e);
                return SsoHistory::default();
            }
        };

        let mut history = SsoHistory::default();
        for doc in &docs {
            if let Some((name, jd, point)) = history_point(doc) {
                history.points.entry(name).or_default().push((jd, point));
            }
            if let Some((name, shape)) = history_shape(doc) {
                history.shapes.entry(name).or_default().push(shape);
            }
        }
        for points in history.points.values_mut() {
            points.sort_by(|a, b| a.0.total_cmp(&b.0));
        }
        history
    }

    fn alert_properties(
        alert: &ZtfAlertForEnrichment,
        orbits: &HashMap<String, OrbitalElements>,
        sso_history: &SsoHistory,
        baselines: &HashMap<String, HashMap<u8, PhaseCurve>>,
    ) -> Result<
        (
            ZtfAlertProperties,
            AllBandsProperties,
            i32,
            Vec<PhotometryMag>,
            Vec<PhotometryMag>,
        ),
        EnrichmentWorkerError,
    > {
        let candidate = &alert.candidate.candidate;
        let programid = candidate.programid;

        let activity = ActivityMetrics::from_magnitudes(Some(candidate.magpsf), candidate.magap);

        // Evaluated at the observation epoch, so a stale MPCORB degrades gradually.
        let elements = candidate
            .ssnamenr
            .as_deref()
            .and_then(|name| orbits.get(name));

        let sso = ZtfSsoAssociation::from_ipac(
            candidate.ssnamenr.clone(),
            candidate.ssdistnr,
            candidate.ssmagnr,
        )
        .with_geometry(elements, candidate.jd);

        let activity = ActivityMetrics {
            outburst: outburst_for(&sso, candidate, &sso_history.points, baselines),
            morphology: morphology_for(&sso, candidate, &sso_history.shapes),
            ..activity
        };

        let sgscore1 = candidate.sgscore1.unwrap_or(0.0);
        let sgscore2 = candidate.sgscore2.unwrap_or(0.0);
        let sgscore3 = candidate.sgscore3.unwrap_or(0.0);
        let distpsnr1 = candidate.distpsnr1.unwrap_or(f32::INFINITY);
        let distpsnr2 = candidate.distpsnr2.unwrap_or(f32::INFINITY);
        let distpsnr3 = candidate.distpsnr3.unwrap_or(f32::INFINITY);

        let srmag1 = candidate.srmag1.unwrap_or(f32::INFINITY);
        let srmag2 = candidate.srmag2.unwrap_or(f32::INFINITY);
        let srmag3 = candidate.srmag3.unwrap_or(f32::INFINITY);
        let sgmag1 = candidate.sgmag1.unwrap_or(f32::INFINITY);
        let simag1 = candidate.simag1.unwrap_or(f32::INFINITY);
        let szmag1 = candidate.szmag1.unwrap_or(f32::INFINITY);

        let neargaiabright = candidate.neargaiabright.unwrap_or(f32::INFINITY);
        let maggaiabright = candidate.maggaiabright.unwrap_or(f32::INFINITY);

        let is_star = (sgscore1 > 0.76 && (0.0..=2.0).contains(&distpsnr1))
            || (sgscore1 > 0.2
                && (0.0..=1.0).contains(&distpsnr1)
                && srmag1 > 0.0
                && ((szmag1 > 0.0 && srmag1 - szmag1 > 3.0)
                    || (simag1 > 0.0 && srmag1 - simag1 > 3.0)));

        let is_near_brightstar = ((0.0..=20.0).contains(&neargaiabright)
            && maggaiabright > 0.0
            && maggaiabright <= 12.0)
            || (sgscore1 > 0.49 && distpsnr1 <= 20.0 && srmag1 > 0.0 && srmag1 <= 15.0)
            || (sgscore2 > 0.49 && distpsnr2 <= 20.0 && srmag2 > 0.0 && srmag2 <= 15.0)
            || (sgscore3 > 0.49 && distpsnr3 <= 20.0 && srmag3 > 0.0 && srmag3 <= 15.0)
            || (sgscore1 == 0.5
                && distpsnr1 < 0.5
                && (sgmag1 < 17.0 || srmag1 < 17.0 || simag1 < 17.0));

        let prv_candidates: Vec<PhotometryMag> = alert
            .prv_candidates
            .iter()
            .filter(|p| p.jd <= alert.candidate.candidate.jd)
            .filter_map(|p| p.to_photometry_mag(None))
            .collect();
        let fp_hists: Vec<PhotometryMag> = alert
            .fp_hists
            .iter()
            .filter(|p| p.jd <= alert.candidate.candidate.jd)
            .filter_map(|p| p.to_photometry_mag(None))
            .collect();

        let mut lightcurve = [prv_candidates, fp_hists].concat();

        prepare_photometry(&mut lightcurve);

        // No usable photometry: every feature would come from placeholder zeros.
        if lightcurve.is_empty() {
            return Err(EnrichmentWorkerError::EmptyLightcurve(alert.candid));
        }
        let (_, all_bands_properties, _) = analyze_photometry(&lightcurve);
        let mut detections: Vec<PhotometryMag> = alert
            .prv_candidates
            .iter()
            .chain(&alert.fp_hists)
            .filter(|p| p.jd <= alert.candidate.candidate.jd)
            .filter_map(|p| p.to_positive_mag())
            .collect();
        prepare_photometry(&mut detections);
        let photstats = analyze_photometry(&detections).0;
        let fit_lightcurve = detections.clone();
        let stationary = is_stationary(
            alert
                .prv_candidates
                .iter()
                .filter(|p| p.jd <= alert.candidate.candidate.jd)
                .filter_map(|p| p.to_photometry_mag(None))
                .chain(
                    alert
                        .fp_hists
                        .iter()
                        .filter(|p| p.jd <= alert.candidate.candidate.jd)
                        .filter_map(|p| p.to_photometry_mag(Some(STATIONARY_MIN_FORCED_SNR))),
                )
                .map(|p| p.time),
        );

        let mut has_matches = false;
        if let Some(survey_matches) = &alert.survey_matches {
            if let Some(lsst_match) = &survey_matches.lsst {
                detections.extend(
                    lsst_match
                        .prv_candidates
                        .iter()
                        .chain(&lsst_match.fp_hists)
                        .filter(|p| p.jd <= candidate.jd)
                        .filter_map(|p| p.to_positive_mag()),
                );
                prepare_photometry(&mut detections);
                has_matches = true;
            }
        }
        let multisurvey_photstats = if has_matches {
            analyze_photometry(&detections).0
        } else {
            photstats.clone()
        };
        let decam_lightcurve = alert
            .decam_match
            .as_ref()
            .map(|m| m.lightcurve(candidate.jd))
            .unwrap_or_default();
        let multisurvey_photstats = if decam_lightcurve.is_empty() {
            multisurvey_photstats
        } else {
            let mut with_decam = [detections, decam_lightcurve].concat();
            prepare_photometry(&mut with_decam);
            analyze_photometry(&with_decam).0
        };

        let hosted = alert.host_galaxy.as_ref().map(|hg| hg.best_host.is_some());
        let best_host = alert
            .host_galaxy
            .as_ref()
            .and_then(|hg| hg.best_host.as_ref())
            .map(HostSummary::from);

        // Per-object detection history for history-aware filters, from the full
        // accumulated light curve (positive/negative by psfFlux sign).
        let (mut detection_history, episode_history) = summarise_detections(
            alert
                .prv_candidates
                .iter()
                .map(|p| (p.jd, p.flux.filter(|f| !f.is_nan()).map(|f| f < 0.0))),
            // magpsf is set only above SNT, so it marks a forced detection.
            alert
                .fp_hists
                .iter()
                .filter(|p| p.magpsf.is_some())
                .map(|p| (p.jd, signed_snr(p.snr_psf, p.flux))),
            candidate.jd,
            EPISODE_GAP_DAYS,
        );
        detection_history.add_nondetections(
            ztf_nondetections(&alert.prv_nondetections, &alert.fp_hists)
                .map(|(jd, maglim, ..)| (jd, maglim)),
            candidate.jd,
        );

        let lsst_match = alert.survey_matches.as_ref().and_then(|m| m.lsst.as_ref());
        let multisurvey_detection_history = MultisurveyDetectionHistory::from_points(
            ztf_detections(&alert.prv_candidates)
                .chain(
                    lsst_match
                        .into_iter()
                        .flat_map(|m| lsst_detections(&m.prv_candidates)),
                )
                .chain(alert.decam_match.iter().flat_map(|m| m.detections())),
            ztf_nondetections(&alert.prv_nondetections, &alert.fp_hists)
                .chain(
                    lsst_match
                        .into_iter()
                        .flat_map(|m| lsst_nondetections(&m.fp_hists)),
                )
                .chain(alert.decam_match.iter().flat_map(|m| m.nondetections())),
            candidate.jd,
        );

        let variability = PerBandVariability::from_points(
            alert
                .fp_hists
                .iter()
                .filter(|p| p.jd <= candidate.jd)
                .filter_map(|p| Some((p.jd, p.flux?, p.flux_err, p.band.clone()))),
        );

        Ok((
            ZtfAlertProperties {
                rock: is_rock(candidate, orbits),
                star: is_star,
                near_brightstar: is_near_brightstar,
                hosted,
                best_host,
                stationary,
                photstats,
                multisurvey_photstats: Some(multisurvey_photstats),
                sso: Some(sso),
                activity: Some(activity),
                detection_history: Some(detection_history),
                multisurvey_detection_history: Some(multisurvey_detection_history),
                episode_history: Some(episode_history),
                variability: Some(variability),
            },
            all_bands_properties,
            programid,
            fit_lightcurve,
            lightcurve,
        ))
    }

    fn predict_acai_btsbot(
        models: &SharedModels,
        metadata: &ndarray::Array2<f32>,
        btsbot_metadata: &ndarray::Array2<f32>,
        triplet: &ndarray::Array4<f32>,
    ) -> Result<[Vec<f32>; 6], ModelError> {
        Ok([
            models.acai_h.lock().unwrap().predict(metadata, triplet)?,
            models.acai_n.lock().unwrap().predict(metadata, triplet)?,
            models.acai_v.lock().unwrap().predict(metadata, triplet)?,
            models.acai_o.lock().unwrap().predict(metadata, triplet)?,
            models.acai_b.lock().unwrap().predict(metadata, triplet)?,
            models
                .btsbot
                .lock()
                .unwrap()
                .predict(btsbot_metadata, triplet)?,
        ])
    }

    fn classify(
        &self,
        models: &SharedModels,
        work_items: &[AlertWork],
    ) -> Result<Vec<Option<ZtfAlertClassifications>>, EnrichmentWorkerError> {
        if self.gpu_enabled {
            models.bind_device()?;
            return self.classify_gpu_batch(models, work_items);
        }

        Self::classify_per_item(models, work_items)
    }

    fn classify_per_item(
        models: &SharedModels,
        work_items: &[AlertWork],
    ) -> Result<Vec<Option<ZtfAlertClassifications>>, EnrichmentWorkerError> {
        let mut results = Vec::with_capacity(work_items.len());
        for item in work_items {
            let triplet = match AcaiModel::get_triplet(&[&item.cutouts]) {
                Ok(triplet) => triplet,
                Err(err) => {
                    warn!(
                        "Skipping ML inference for candid {} due to invalid cutouts: {}",
                        item.candid, err
                    );
                    results.push(None);
                    continue;
                }
            };
            let metadata_result = AcaiModel::get_metadata(&[&item.alert]);
            let btsbot_metadata_result = BtsBotModel::get_metadata(&[&item.alert]);

            let cls = if let (Ok(metadata), Ok(btsbot_metadata)) =
                (metadata_result, btsbot_metadata_result)
            {
                let [acai_h, acai_n, acai_v, acai_o, acai_b, btsbot] =
                    Self::predict_acai_btsbot(models, &metadata, &btsbot_metadata, &triplet)?;

                let cider_result =
                    if item.cider_eligible() {
                        (|| -> Result<(AppleCiderFusion, AppleCiderOutputs, Vec<f32>), ModelError> {
                        let mut m = models.cider.lock().unwrap();
                        let meta = m.get_metadata(&[&item.alert], &[&item.all_bands_properties])?;
                        let img = m.get_triplet(&[&item.cutouts])?;
                        let (tx, tpm, tg, n_det) =
                            m.photometry_inputs(item.ztf_lightcurve.clone())?;
                        let out = m.predict(&tx, &tpm, &tg, &meta, &img)?;
                        let (fusion, outputs) =
                            applecider_postprocess::derive(&out.alpha, n_det, APPLECIDER_MODALITIES)
                                .ok_or(ModelError::MissingFeature(
                                    "applecider: unexpected output length",
                                ))?;
                        Ok((fusion, outputs, out.embedding))
                    })()
                    .map_err(|e| {
                        warn!("cider inference failed for candid {}: {}", item.candid, e);
                    })
                    .ok()
                    } else {
                        None
                    };

                Some(ZtfAlertClassifications {
                    acai_h: acai_h[0],
                    acai_n: acai_n[0],
                    acai_v: acai_v[0],
                    acai_o: acai_o[0],
                    acai_b: acai_b[0],
                    btsbot: btsbot[0],
                    applecider_fusion: cider_result.as_ref().map(|(p, _, _)| p.clone()),
                    applecider_outputs: cider_result.as_ref().map(|(_, o, _)| o.clone()),
                    fusion_embedding: cider_result.map(|(_, _, emb)| emb),
                })
            } else {
                warn!(
                    "Skipping ML inference for candid {} due to missing features",
                    item.candid
                );
                None
            };
            results.push(cls);
        }
        Ok(results)
    }

    fn classify_gpu_batch(
        &self,
        models: &SharedModels,
        work_items: &[AlertWork],
    ) -> Result<Vec<Option<ZtfAlertClassifications>>, EnrichmentWorkerError> {
        let mut results = vec![None; work_items.len()];

        let all_alerts: Vec<&ZtfAlertForEnrichment> = work_items.iter().map(|w| &w.alert).collect();
        let all_cutouts: Vec<&AlertCutout> = work_items.iter().map(|w| &w.cutouts).collect();

        let (triplet_indices, triplet_all) = AcaiModel::get_triplet_indexed(&all_cutouts)?;
        let (acai_indices, acai_metadata_all) = AcaiModel::get_metadata_indexed(&all_alerts)?;
        let (bts_indices, bts_metadata_all) = BtsBotModel::get_metadata_indexed(&all_alerts)?;

        let triplet_pos = position_index(&triplet_indices);
        let acai_pos = position_index(&acai_indices);
        let bts_pos = position_index(&bts_indices);

        let mut selected: Vec<(usize, usize, usize, usize)> = Vec::new();
        for (idx, item) in work_items.iter().enumerate() {
            match (triplet_pos.get(&idx), acai_pos.get(&idx), bts_pos.get(&idx)) {
                (Some(&tpos), Some(&apos), Some(&bpos)) => selected.push((idx, tpos, apos, bpos)),
                _ => warn!(
                    "Skipping ML inference for candid {} due to missing features",
                    item.candid
                ),
            }
        }

        if selected.is_empty() {
            return Ok(results);
        }

        // AppleCiDER, padded like ACAI and BTSbot to one of a few shapes (see
        // `inference_rows`); the pad rows are dropped afterwards.
        //
        // Pad rows repeat the chunk's first alert rather than being zeroed: an
        // all-padding `tempo_pad_mask` row makes the attention softmax divide by
        // zero, and a NaN row is a worse thing to hand the runtime than one
        // redundant alert.
        let cider_indices: Vec<usize> = selected
            .iter()
            .map(|&(idx, ..)| idx)
            .filter(|&i| work_items[i].cider_eligible())
            .collect();
        let cider_pos = position_index(&cider_indices);

        type CiderRows = (Vec<(AppleCiderFusion, AppleCiderOutputs)>, Vec<Vec<f32>>);
        let cider_rows: Option<CiderRows> = (!cider_indices.is_empty())
            .then(|| -> Result<CiderRows, ModelError> {
                let mut derived_all = Vec::with_capacity(cider_indices.len());
                let mut embeddings_all: Vec<Vec<f32>> = Vec::with_capacity(cider_indices.len());
                let mut cider = models.cider.lock().unwrap();

                for chunk in cider_indices.chunks(self.batch_size) {
                    let n_real = chunk.len();
                    let n_rows = inference_rows(n_real, self.batch_size);
                    let mut rows: Vec<usize> = Vec::with_capacity(n_rows);
                    rows.extend_from_slice(chunk);
                    rows.resize(n_rows, chunk[0]);

                    let alerts: Vec<&ZtfAlertForEnrichment> =
                        rows.iter().map(|&i| &work_items[i].alert).collect();
                    let cutouts: Vec<&AlertCutout> =
                        rows.iter().map(|&i| &work_items[i].cutouts).collect();
                    let props: Vec<&AllBandsProperties> = rows
                        .iter()
                        .map(|&i| &work_items[i].all_bands_properties)
                        .collect();

                    let meta = cider.get_metadata(&alerts, &props)?;
                    let image = cider.get_triplet(&cutouts)?;

                    let phot: Vec<_> = rows
                        .iter()
                        .map(|&i| cider.photometry_inputs(work_items[i].ztf_lightcurve.clone()))
                        .collect::<Result<Vec<_>, _>>()?;

                    let tx_views: Vec<_> = phot.iter().map(|(x, _, _, _)| x.view()).collect();
                    let tpm_views: Vec<_> = phot.iter().map(|(_, m, _, _)| m.view()).collect();
                    let tg_views: Vec<_> = phot.iter().map(|(_, _, g, _)| g.view()).collect();
                    let n_detections: Vec<usize> =
                        phot[..n_real].iter().map(|(_, _, _, n)| *n).collect();

                    let tx = ndarray::concatenate(ndarray::Axis(0), &tx_views)?;
                    let tpm = ndarray::concatenate(ndarray::Axis(0), &tpm_views)?;
                    let tg = ndarray::concatenate(ndarray::Axis(0), &tg_views)?;

                    let out = cider.predict(&tx, &tpm, &tg, &meta, &image)?;

                    // Drop the pad rows before anything downstream sees them.
                    let n_cls = applecider_postprocess::CLASS_NAMES.len();
                    let derived = applecider_postprocess::derive_batch(
                        &out.alpha[..n_real * n_cls],
                        &n_detections,
                        APPLECIDER_MODALITIES,
                    )
                    .ok_or(ModelError::MissingFeature(
                        "applecider: unexpected alpha batch shape",
                    ))?;
                    derived_all.extend(derived);

                    let emb_dim = out.embedding.len() / n_rows;
                    for row in 0..n_real {
                        embeddings_all
                            .push(out.embedding[row * emb_dim..(row + 1) * emb_dim].to_vec());
                    }
                }
                Ok((derived_all, embeddings_all))
            })
            .and_then(|r| {
                r.map_err(|e| {
                    warn!("applecider batch inference failed: {}", e);
                })
                .ok()
            });

        for chunk in selected.chunks(self.batch_size) {
            let n_rows = inference_rows(chunk.len(), self.batch_size);
            let mut triplet = Array::zeros((n_rows, 63, 63, 3));
            let mut metadata = Array::zeros((n_rows, 25));
            let mut btsbot_metadata = Array::zeros((n_rows, 25));

            for (row, &(_, tpos, apos, bpos)) in chunk.iter().enumerate() {
                triplet
                    .slice_mut(ndarray::s![row, .., .., ..])
                    .assign(&triplet_all.slice(ndarray::s![tpos, .., .., ..]));
                metadata.row_mut(row).assign(&acai_metadata_all.row(apos));
                btsbot_metadata
                    .row_mut(row)
                    .assign(&bts_metadata_all.row(bpos));
            }

            let scores = Self::predict_acai_btsbot(models, &metadata, &btsbot_metadata, &triplet)?;
            for (name, got) in ACAI_BTS_NAMES.iter().zip(scores.iter().map(Vec::len)) {
                if got != n_rows {
                    return Err(EnrichmentWorkerError::ConfigurationError(format!(
                        "model {} returned {} scores for {} padded inputs",
                        name, got, n_rows
                    )));
                }
            }
            let [acai_h, acai_n, acai_v, acai_o, acai_b, btsbot] = scores;

            for (batch_idx, &(item_idx, ..)) in chunk.iter().enumerate() {
                let cider_row = cider_pos.get(&item_idx).copied().zip(cider_rows.as_ref());
                let derived = cider_row.map(|(row, (derived, _))| &derived[row]);
                results[item_idx] = Some(ZtfAlertClassifications {
                    acai_h: acai_h[batch_idx],
                    acai_n: acai_n[batch_idx],
                    acai_v: acai_v[batch_idx],
                    acai_o: acai_o[batch_idx],
                    acai_b: acai_b[batch_idx],
                    btsbot: btsbot[batch_idx],
                    applecider_fusion: derived.map(|(p, _)| p.clone()),
                    applecider_outputs: derived.map(|(_, o)| o.clone()),
                    fusion_embedding: cider_row
                        .map(|(row, (_, embeddings))| embeddings[row].clone()),
                });
            }
        }

        Ok(results)
    }
}

pub fn ztf_alert_properties_without_sso(
    alert: &ZtfAlertForEnrichment,
) -> Result<(ZtfAlertProperties, Vec<PhotometryMag>), EnrichmentWorkerError> {
    let (properties, _, _, fit_lightcurve, _) = ZtfEnrichmentWorker::alert_properties(
        alert,
        &HashMap::new(),
        &SsoHistory::default(),
        &HashMap::new(),
    )?;
    Ok((properties, fit_lightcurve))
}

#[cfg(test)]
mod enrichment_stamp_tests {
    use super::*;

    #[tokio::test]
    async fn a_worker_resolves_a_set_from_the_models_it_loaded() {
        let config_path = crate::conf::test_config_path();
        let worker = match ZtfEnrichmentWorker::new(&config_path, None).await {
            Ok(worker) => worker,
            Err(EnrichmentWorkerError::RunModelError(
                ModelError::MissingOrtDylibPath
                | ModelError::Ort(_)
                | ModelError::OrtSessionBuilder(_),
            )) => {
                eprintln!("skipping: ONNX Runtime is not available on this machine");
                return;
            }
            Err(e) => panic!("could not build an enrichment worker: {e}"),
        };
        assert!(worker.enrichment_set > 0, "a set id was never assigned");

        let db = crate::conf::get_test_db().await;
        let set = db
            .collection::<crate::enrichment::version::EnrichmentSet>(
                crate::enrichment::version::SETS_COLLECTION,
            )
            .find_one(mongodb::bson::doc! { "_id": worker.enrichment_set })
            .await
            .expect("queryable")
            .expect("the worker's set was interned");

        assert_eq!(
            set.models.len(),
            crate::enrichment::version::ZTF_MODELS.len()
        );
        for m in crate::enrichment::version::ZTF_MODELS {
            let recorded = set.models.get(m.field).expect("model recorded");
            assert_eq!(recorded.name, m.version);
            assert_eq!(recorded.sha256.len(), 64);
        }
        assert_eq!(set.survey, "ztf");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_classifications() -> ZtfAlertClassifications {
        ZtfAlertClassifications {
            acai_h: 0.1,
            acai_n: 0.2,
            acai_v: 0.3,
            acai_o: 0.4,
            acai_b: 0.5,
            btsbot: 0.6,
            applecider_fusion: None,
            applecider_outputs: None,
            fusion_embedding: Some(vec![1.0, 2.0, 3.0]),
        }
    }

    fn detection(programid: i32) -> ZtfPhotometry {
        ZtfPhotometry {
            jd: 2460000.5,
            magpsf: Some(19.0),
            sigmapsf: Some(0.1),
            diffmaglim: 20.5,
            flux: Some(1000.0),
            flux_err: 50.0,
            band: Band::G,
            ra: None,
            dec: None,
            snr_psf: None,
            programid,
        }
    }

    #[test]
    fn a_public_alert_makes_the_object_public() {
        assert_eq!(milvus_programid(1, &[]), Some(1));
        assert_eq!(milvus_programid(1, &[detection(2), detection(3)]), Some(1));
    }

    #[test]
    fn any_public_detection_in_the_history_makes_the_object_public() {
        assert_eq!(milvus_programid(2, &[detection(2), detection(1)]), Some(1));
        assert_eq!(milvus_programid(3, &[detection(1)]), Some(1));
    }

    #[test]
    fn any_partnership_detection_without_a_public_one_makes_the_object_partnership() {
        assert_eq!(milvus_programid(2, &[]), Some(2));
        assert_eq!(milvus_programid(2, &[detection(2), detection(2)]), Some(2));
        assert_eq!(milvus_programid(2, &[detection(2), detection(3)]), Some(2));
        assert_eq!(milvus_programid(3, &[detection(2)]), Some(2));
    }

    #[test]
    fn an_object_with_only_private_detections_is_private() {
        assert_eq!(milvus_programid(3, &[]), Some(3));
        assert_eq!(milvus_programid(3, &[detection(3), detection(3)]), Some(3));
    }

    #[test]
    fn unknown_programs_are_ignored() {
        assert_eq!(milvus_programid(2, &[detection(0), detection(4)]), Some(2));
        assert_eq!(milvus_programid(0, &[detection(1)]), Some(1));
    }

    #[test]
    fn an_object_with_no_known_program_is_not_classified() {
        assert_eq!(milvus_programid(0, &[]), None);
        assert_eq!(milvus_programid(0, &[detection(0), detection(7)]), None);
    }

    /// The enrichment worker takes the embedding out of the classifications
    /// before building the Mongo document: the vector goes to Milvus, and the
    /// document Mongo receives has no `fusion_embedding` key at all.
    #[test]
    fn mongo_document_never_carries_the_embedding() {
        let mut cls = sample_classifications();
        let embedding = cls.fusion_embedding.take();
        let doc = mongify(&cls);

        assert_eq!(embedding, Some(vec![1.0, 2.0, 3.0]));
        assert!(doc.get("fusion_embedding").is_none());
        assert!(doc.get("btsbot").is_some());
        assert_eq!(cls.acai_h, 0.1);
        assert_eq!(cls.btsbot, 0.6);
    }

    #[test]
    fn test_sso_association_populated_when_identified() {
        let sso = ZtfSsoAssociation::from_ipac(Some("9816".to_string()), Some(1.0), Some(18.1));
        assert!(sso.is_sso);
        assert_eq!(sso.designation.as_deref(), Some("9816"));
        assert_eq!(sso.separation_arcsec, Some(1.0));
        assert_eq!(sso.predicted_mag, Some(18.1));
        assert_eq!(sso.source.as_deref(), Some("ipac"));
    }

    #[test]
    fn test_sso_association_absent_when_unidentified() {
        let sso = ZtfSsoAssociation::from_ipac(None, None, None);
        assert!(!sso.is_sso);
        assert!(sso.designation.is_none());
        assert!(sso.separation_arcsec.is_none());
        assert!(
            sso.source.is_none(),
            "source is only set when a match was made"
        );
    }

    fn ceres() -> OrbitalElements {
        OrbitalElements::elliptical(
            2_461_200.5,
            2.7655526,
            0.0796923,
            10.58803,
            80.24863,
            73.29420,
            274.41935,
        )
    }

    // An IPAC designation has to reach the geometry; f32 storage sets the tolerance.
    #[test]
    fn test_geometry_populated_when_elements_are_available() {
        let sso = ZtfSsoAssociation::from_ipac(Some("1".to_string()), Some(0.4), Some(9.2))
            .with_geometry(Some(&ceres()), 2_461_272.5);

        let helio = sso.helio_dist.expect("heliocentric distance");
        let topo = sso.topo_dist.expect("topocentric distance");
        let phase = sso.phase_angle.expect("phase angle");
        assert!(
            (helio - 2.706853).abs() < 1e-3,
            "heliocentric distance was {helio}"
        );
        assert!(
            (topo - 3.168905).abs() < 1e-3,
            "topocentric distance was {topo}"
        );
        assert!((phase - 17.6824).abs() < 0.01, "phase angle was {phase}");
        let tisserand = sso.tisserand_jupiter.expect("Tisserand parameter");
        assert!((tisserand - 3.310).abs() < 1e-3, "T_J was {tisserand}");
    }

    // A default would be indistinguishable from a real measurement downstream.
    #[test]
    fn test_geometry_absent_when_elements_are_missing() {
        let sso = ZtfSsoAssociation::from_ipac(Some("9816".to_string()), Some(1.0), Some(18.1))
            .with_geometry(None, 2_461_272.5);
        assert!(sso.is_sso, "the association itself still stands");
        assert!(sso.helio_dist.is_none());
        assert!(sso.topo_dist.is_none());
        assert!(sso.phase_angle.is_none());
    }

    // IPAC does not write designations the way MPCORB does: guard the join key.
    #[test]
    fn test_ipac_designations_resolve_to_orbit_keys() {
        // Mirrors fetch_orbits: keyed by ssnamenr as the alert carries it.
        let by_key = HashMap::from([("1", ceres())]);
        let orbits: HashMap<String, OrbitalElements> = ["1", "(1)Ceres", "C/2026O1"]
            .into_iter()
            .filter_map(|name| normalize_ztf_ssnamenr(name).map(|key| (name, key)))
            .filter_map(|(name, key)| Some((name.to_string(), *by_key.get(key.as_str())?)))
            .collect();

        for ssnamenr in ["1", "(1)Ceres"] {
            assert!(
                orbits.contains_key(ssnamenr),
                "ssnamenr {ssnamenr} did not resolve to an orbit"
            );
        }
        // A comet resolves to itself; absent here only because this map is Ceres.
        assert_eq!(
            normalize_ztf_ssnamenr("C/2026O1").as_deref(),
            Some("C/2026O1")
        );
        assert!(!orbits.contains_key("C/2026O1"));
    }

    // Upstream uses -999 for "no match"; stored verbatim it reads as a close match.
    #[test]
    fn test_negative_sentinels_are_normalised_to_none() {
        let sso = ZtfSsoAssociation::from_ipac(None, Some(-999.0), Some(-999.0));
        assert!(sso.separation_arcsec.is_none());
        assert!(sso.predicted_mag.is_none());
    }

    // Alerts enriched before `properties.sso` must read back as None, not 500.
    #[test]
    fn test_properties_without_sso_still_deserialize() {
        let legacy = serde_json::json!({
            "rock": false,
            "star": false,
            "near_brightstar": false,
            "stationary": true,
            "photstats": PerBandProperties::default(),
            "multisurvey_photstats": null,
        });

        let props: ZtfAlertProperties =
            serde_json::from_value(legacy).expect("legacy properties must still deserialize");
        assert!(
            props.sso.is_none(),
            "absent means never evaluated, not evaluated-and-negative"
        );
        assert!(
            props.hosted.is_none(),
            "absent means never evaluated for a host, not evaluated-and-hostless"
        );
        assert!(
            props.detection_history.is_none(),
            "detection_history is absent on pre-existing alerts"
        );
        assert!(props.activity.is_none());
    }

    // Or a filter cutting on `hosted == false` silently sweeps in every alert
    // enriched before host association existed.
    #[test]
    fn test_evaluated_hostless_differs_from_unevaluated() {
        let evaluated = serde_json::json!({
            "rock": false,
            "star": false,
            "near_brightstar": false,
            "stationary": true,
            "hosted": false,
            "photstats": PerBandProperties::default(),
            "multisurvey_photstats": null,
        });
        let props: ZtfAlertProperties = serde_json::from_value(evaluated).expect("deserializes");
        assert_eq!(props.hosted, Some(false));
    }

    #[test]
    fn test_partial_sso_block_deserializes() {
        let sso: ZtfSsoAssociation =
            serde_json::from_value(serde_json::json!({"designation": "9816"}))
                .expect("partial sso block must deserialize");
        assert_eq!(sso.designation.as_deref(), Some("9816"));
        assert!(!sso.is_sso);
        assert!(sso.separation_arcsec.is_none());
    }

    // Regression: 12" identifications fell 98.2% to 82.4%; `is_sso` must ignore it.
    #[test]
    fn test_is_sso_is_not_thresholded_on_separation() {
        let far = ZtfSsoAssociation::from_ipac(Some("407033".to_string()), Some(18.0), Some(21.6));
        let rock = 18.0f32 >= 0.0 && 18.0f32 < 12.0 && 21.6f32 >= 0.0;

        assert!(!rock, "the deprecated rock flag drops this object");
        assert!(
            far.is_sso,
            "but it is still an identified solar system object"
        );
        assert_eq!(far.separation_arcsec, Some(18.0));
        assert_eq!(
            far.designation.as_deref(),
            Some("407033"),
            "the grouping key survives, which is what downstream light curves need"
        );
    }

    /// A detection far from the predicted position belongs to something else,
    /// and its brightness would read as a large outburst.
    #[test]
    fn test_misassociated_detections_are_not_scored() {
        let history = HashMap::new();
        let baselines = HashMap::new();
        let candidate = Candidate {
            jd: 2_460_000.0,
            magpsf: 18.0,
            sigmapsf: 0.05,
            fid: 1,
            ..Default::default()
        };

        let near = ZtfSsoAssociation::from_ipac(Some("9816".into()), Some(0.5), Some(18.1))
            .with_geometry(None, candidate.jd);
        assert!(near.separation_arcsec.is_some());

        let far = ZtfSsoAssociation::from_ipac(
            Some("9816".into()),
            Some(MAX_SEPARATION_ARCSEC as f32 + 1.0),
            Some(18.1),
        );
        assert!(outburst_for(&far, &candidate, &history, &baselines).is_none());

        let unmeasured = ZtfSsoAssociation::from_ipac(Some("9816".into()), None, Some(18.1));
        assert!(outburst_for(&unmeasured, &candidate, &history, &baselines).is_none());
    }

    /// Geometry is what lets a point be scaled to the test epoch, so a detection
    /// enriched before geometry existed cannot join the window.
    #[test]
    fn test_history_point_requires_geometry() {
        let complete = doc! {
            "candidate": { "ssnamenr": "9816", "jd": 2_460_000.0, "fid": 1,
                           "magpsf": 18.5, "sigmapsf": 0.04 },
            "properties": { "sso": { "helio_dist": 2.5, "topo_dist": 1.6, "phase_angle": 12.0 } },
        };
        let (name, jd, point) = history_point(&complete).expect("complete document");
        assert_eq!(name, "9816");
        assert_eq!(jd, 2_460_000.0);
        assert_eq!(point.band, 1);
        assert_eq!(point.rh, 2.5);

        let mut without_geometry = complete.clone();
        without_geometry.insert("properties", doc! { "sso": { "helio_dist": 2.5 } });
        assert!(history_point(&without_geometry).is_none());

        let mut unenriched = complete.clone();
        unenriched.insert("properties", doc! {});
        assert!(history_point(&unenriched).is_none());
    }

    /// The geometry fields are f32 in the association but reach BSON as either
    /// double or int depending on the writer, and an integer phase angle is a
    /// value the archive really holds.
    #[test]
    fn test_history_point_accepts_integer_valued_geometry() {
        let doc = doc! {
            "candidate": { "ssnamenr": "9816", "jd": 2_460_000.0, "fid": 2,
                           "magpsf": 18.5, "sigmapsf": 0.04 },
            "properties": { "sso": { "helio_dist": 2.5, "topo_dist": 1.6, "phase_angle": 12i32 } },
        };
        let (_, _, point) = history_point(&doc).expect("integer phase angle");
        assert_eq!(point.phase, 12.0);
    }

    fn ztf_point(jd: f64, band: Band, magpsf: f64, psf_flux: f64, snr: f64) -> ZtfPhotometry {
        ZtfPhotometry {
            jd,
            magpsf: Some(magpsf),
            sigmapsf: Some(0.05),
            diffmaglim: 20.5,
            flux: Some(psf_flux),
            flux_err: 10.0,
            band,
            ra: None,
            dec: None,
            snr_psf: Some(snr),
            programid: 1,
        }
    }

    fn times(lightcurve: &[PhotometryMag]) -> Vec<f64> {
        lightcurve.iter().map(|p| p.time).collect()
    }

    #[test]
    fn test_sbpl_photometry_stops_at_alert_epoch() {
        let prv = [
            ztf_point(10.0, Band::G, 19.0, 1.0, 20.0),
            ztf_point(12.0, Band::R, 18.8, 1.0, 20.0),
        ];
        let fp = [ztf_point(11.5, Band::R, 18.9, 1.0, 20.0)];
        assert_eq!(times(&sbpl_photometry(&prv, &fp, 11.0)), [10.0]);
    }

    /// `magpsf` is the magnitude of `|psfFlux|`, so only the flux says a
    /// detection is below the reference.
    #[test]
    fn test_sbpl_photometry_drops_negative_detections() {
        let prv = [
            ztf_point(10.0, Band::G, 19.0, 1.0, 20.0),
            ztf_point(11.0, Band::G, 19.0, -1.0, 20.0),
        ];
        let fp = [ztf_point(12.0, Band::R, 19.5, -1.0, 8.0)];
        assert_eq!(times(&sbpl_photometry(&prv, &fp, 20.0)), [10.0]);
    }

    /// Forced photometry needs SNR >= 3 to count; alert photometry is already a
    /// detection, as in the enrichment light curve.
    #[test]
    fn test_sbpl_photometry_applies_forced_photometry_snr_cut() {
        let prv = [ztf_point(10.0, Band::G, 20.5, 1.0, 2.0)];
        let fp = [
            ztf_point(11.0, Band::R, 20.5, 1.0, 2.0),
            ztf_point(12.0, Band::I, 19.0, 1.0, 12.0),
        ];
        assert_eq!(times(&sbpl_photometry(&prv, &fp, 20.0)), [10.0, 12.0]);
    }

    #[test]
    fn test_sbpl_photometry_prefers_alert_over_forced_photometry() {
        let prv = [ztf_point(11.0, Band::R, 18.9, 1.0, 30.0)];
        let fp = [
            ztf_point(11.0, Band::R, 19.1, 1.0, 25.0),
            ztf_point(10.0, Band::G, 19.3, 1.0, 20.0),
        ];
        let lightcurve = sbpl_photometry(&prv, &fp, 20.0);
        assert_eq!(times(&lightcurve), [10.0, 11.0]);
        assert_eq!(lightcurve[1].mag, 18.9, "the alert's own copy is kept");
    }

    fn ztf_limit(jd: f64, diffmaglim: f64) -> ZtfPhotometry {
        ZtfPhotometry {
            magpsf: None,
            sigmapsf: None,
            diffmaglim,
            flux: None,
            snr_psf: None,
            ..ztf_point(jd, Band::R, 0.0, 0.0, 0.0)
        }
    }

    #[test]
    fn test_sbpl_t0_min_is_the_last_limit_before_the_first_point() {
        let prv = [ztf_point(10.0, Band::G, 19.0, 1.0, 20.0)];
        let lightcurve = sbpl_photometry(&prv, &[], 20.0);
        let limits = [
            ztf_limit(8.0, 20.5),
            ztf_limit(5.0, 20.5),
            ztf_limit(12.0, 20.5),
        ];
        assert_eq!(sbpl_t0_min(&limits, &lightcurve), Some(8.0));
    }

    #[test]
    fn test_sbpl_t0_min_needs_a_limit_fainter_than_the_first_point() {
        let prv = [ztf_point(10.0, Band::G, 19.0, 1.0, 20.0)];
        let lightcurve = sbpl_photometry(&prv, &[], 20.0);
        let shallow_last = [ztf_limit(5.0, 21.0), ztf_limit(8.0, 18.5)];
        assert_eq!(sbpl_t0_min(&shallow_last, &lightcurve), None);
        assert_eq!(sbpl_t0_min(&[ztf_limit(8.0, 19.0)], &lightcurve), None);
        assert_eq!(sbpl_t0_min(&[ztf_limit(10.0, 21.0)], &lightcurve), None);
        assert_eq!(sbpl_t0_min(&shallow_last[..1], &[]), None);
    }

    #[test]
    fn test_sbpl_within_span_takes_at_most_30_days() {
        let start = 2461000.5;
        let spanning = |days: f64| {
            [
                mag_point(start, Band::G, 19.0),
                mag_point(start + days, Band::R, 19.5),
            ]
        };
        assert!(sbpl_within_span(&[]));
        assert!(sbpl_within_span(&[mag_point(start, Band::G, 19.0)]));
        assert!(sbpl_within_span(&spanning(30.0)));
        assert!(!sbpl_within_span(&spanning(30.1)));
    }

    fn mag_point(time: f64, band: Band, mag: f32) -> PhotometryMag {
        PhotometryMag {
            time,
            mag,
            mag_err: 0.05,
            band,
        }
    }

    #[cfg(feature = "gpu")]
    #[test]
    fn test_sbpl_bands_are_ztf_filters_in_microjansky() {
        let lightcurve = [
            mag_point(1.0, Band::G, 23.9),
            mag_point(2.0, Band::R, 21.4),
            mag_point(3.0, Band::I, 21.4),
            mag_point(4.0, Band::Z, 20.0),
        ];
        let bands = to_sbpl_bands(&lightcurve);
        let mut names: Vec<&str> = bands.keys().map(String::as_str).collect();
        names.sort_unstable();
        assert_eq!(names, ["g", "i", "r"]);

        let close = |got: f64, want: f64| (got - want).abs() < 1e-5 * want;
        assert!(close(bands["g"].fluxes[0], 1.0), "23.9 mag is 1 µJy");
        assert!(close(bands["r"].fluxes[0], 10.0), "2.5 mag brighter is 10x");
        assert_eq!(bands["i"].times, [3.0]);
    }

    /// Skipped and failed fits carry the same keys as a successful one.
    #[cfg(feature = "gpu")]
    #[test]
    fn test_unfitted_sbpl_doc_has_the_fitted_schema() {
        let unfitted = sbpl_fit_doc(&unfitted_sbpl(4, 1));
        let fitted = sbpl_fit_doc(&sbpl_pso::SbplResult {
            alpha1: Some(1.5),
            reduced_chi2: Some(0.8),
            ..unfitted_sbpl(20, 2)
        });
        let keys = |d: &Document| d.keys().cloned().collect::<Vec<_>>();
        assert_eq!(keys(&unfitted), keys(&fitted));
        assert_eq!(unfitted.len(), 17);
        assert!(unfitted.get_f64("sbpl_fit.alpha1").unwrap().is_nan());
        assert_eq!(unfitted.get_i64("sbpl_fit.n_obs").unwrap(), 4);
        assert_eq!(fitted.get_f64("sbpl_fit.alpha1").unwrap(), 1.5);
    }

    #[cfg(feature = "gpu")]
    #[test]
    fn test_sbpl_config_allows_a_rise_or_a_decline_before_the_break() {
        let config = sbpl_pso_config();
        assert_eq!((config.alpha1_min, config.alpha1_max), (-3.0, 10.0));
        assert_eq!((config.alpha2_min, config.alpha2_max), (-10.0, 0.0));
        assert_eq!(config.n_restarts, 10);
        assert_eq!(config.t0_min, None, "set per alert");
    }

    /// A peaked light curve comes out rising, then declining. Checked with
    /// sbpl-pso's CPU path, which shares preparation and bounds with the GPU
    /// one. How closely the fit converges is sbpl-pso's to test, not boom's.
    #[cfg(feature = "gpu")]
    #[test]
    fn test_sbpl_fit_is_peak_shaped() {
        let (t0, tb) = (2_460_000.0, 10.0);
        let mut lightcurve = Vec::new();
        for (band, name) in [(Band::G, "g"), (Band::R, "r")] {
            let nu_scaled = sbpl_pso::band_frequency_hz(name).unwrap() / 1e15;
            for day in (2..40).step_by(3) {
                let t = t0 + day as f64;
                let flux = sbpl_pso::sbpl_model(t, nu_scaled, 2.0, -1.5, -0.5, -0.3, 2.0, tb, t0);
                lightcurve.push(mag_point(
                    t,
                    band.clone(),
                    (23.9 - 2.5 * flux.log10()) as f32,
                ));
            }
        }

        let result = sbpl_pso::fit_sbpl(&to_sbpl_bands(&lightcurve), &sbpl_pso_config())
            .expect("non-empty band map");
        let (alpha1, alpha2) = (result.alpha1.unwrap(), result.alpha2.unwrap());
        assert!(alpha1 > 0.0, "rising before the break, got {alpha1}");
        assert!(alpha2 <= 0.0, "declining after the break, got {alpha2}");
        assert!(result.reduced_chi2.is_some_and(f64::is_finite));
        assert!(
            result.t0.unwrap() <= t0 + 2.0,
            "onset at or before the first point"
        );
    }

    /// A decline that steepens at a break, from an onset just after a deep
    /// non-detection, as a GRB afterglow's does at its jet break. CPU path, as
    /// above.
    #[cfg(feature = "gpu")]
    #[test]
    fn test_sbpl_fit_recovers_a_broken_power_law_decline() {
        let (t0, alpha1, alpha2, beta, logd, loga, tb) =
            (2_460_000.0, -0.5, -1.5, -0.7, -1.0, 1.8, 8.0);
        let mut prv = Vec::new();
        for (band, name, offset) in [(Band::G, "g", 0.1), (Band::R, "r", 0.0)] {
            let nu_scaled = sbpl_pso::band_frequency_hz(name).unwrap() / 1e15;
            for day in [1.5, 3.0, 5.0, 8.0, 11.0, 16.0] {
                let t = t0 + day + offset;
                let flux =
                    sbpl_pso::sbpl_model(t, nu_scaled, alpha1, alpha2, beta, logd, loga, tb, t0);
                prv.push(ztf_point(
                    t,
                    band.clone(),
                    23.9 - 2.5 * flux.log10(),
                    1.0,
                    20.0,
                ));
            }
        }
        let lightcurve = sbpl_photometry(&prv, &[], t0 + 20.0);
        let t0_min = sbpl_t0_min(&[ztf_limit(t0 - 0.5, 21.0)], &lightcurve);
        assert_eq!(t0_min, Some(t0 - 0.5));

        let config = sbpl_pso::PsoConfig {
            t0_min,
            ..sbpl_pso_config()
        };
        let result =
            sbpl_pso::fit_sbpl(&to_sbpl_bands(&lightcurve), &config).expect("non-empty band map");
        let close = |got: Option<f64>, want: f64, tol: f64| (got.unwrap() - want).abs() < tol;
        assert!(close(result.alpha1, alpha1, 0.05), "{result:?}");
        assert!(close(result.alpha2, alpha2, 0.1), "{result:?}");
        let break_day = result.t0.unwrap() + result.tb.unwrap() - t0;
        assert!((break_day - tb).abs() < 0.5, "break at {break_day} d");
        assert!(result.reduced_chi2.unwrap() < 1e-3, "{result:?}");
    }
}
