use std::collections::HashMap;
use std::marker::PhantomData;
use std::sync::LazyLock;

use crate::{
    alert::{
        askap,
        base::{
            find_survey_matches, inline_named_types, mean_position, AlertError, AlertWorker,
            AlertWorkerError, LightcurveJdOnly, ProcessAlertStatus, SchemaCache, XMATCH_SURVEYS,
        },
        decam, lsst, winter, ztf, TimeSeries,
    },
    conf::{self, AppConfig},
    filter::VALID_ZTF_PROGRAMIDS,
    utils::{
        cutouts::CutoutStorage,
        db::{mongify_vec, update_timeseries_op},
        enums::Survey,
        fits::uncompress_image,
        host::{self, HostGalaxyAssociation, HostGalaxyConfig},
        lightcurves::{flux2mag, fluxerr2diffmaglim, Band, ROMAN_ZP_AB_NJY, SNT},
        o11y::logging::as_error,
        spatial::{xmatch, Coordinates},
    },
};
use apache_avro::{from_avro_datum, from_value, types::Value, Schema};
use apache_avro_derive::AvroSchema;
use apache_avro_macros::serdavro;
use constcat::concat;
use flare::Time;
use mongodb::bson::{doc, Bson, Document};
use serde::{Deserialize, Deserializer, Serialize};
use serde_with::{serde_as, skip_serializing_none};
use tracing::{debug, error, instrument, warn};
use utoipa::ToSchema;

pub const STREAM_NAME: &str = "ROMAN";
pub const ROMAN_DEC_RANGE: (f64, f64) = (-90.0, 90.0);
pub const ALERT_AUX_COLLECTION: &str = concat!(STREAM_NAME, "_alerts_aux");

pub const JWST_ALERT_AUX_COLLECTION: &str = "JWST_alerts_aux";

/// Selects one of the surveys whose alerts follow RAPID's schema for the generic workers.
pub trait RapidSurvey: Send + Sync + 'static {
    const SURVEY: Survey;
}

pub struct Roman;
pub struct Jwst;
pub struct ZtfSkydiff;

impl RapidSurvey for Roman {
    const SURVEY: Survey = Survey::Roman;
}
impl RapidSurvey for Jwst {
    const SURVEY: Survey = Survey::Jwst;
}
impl RapidSurvey for ZtfSkydiff {
    const SURVEY: Survey = Survey::ZtfSkydiff;
}

/// Who may see an image of ZTF: everyone (1), its partners (2) or Caltech (3). What does not
/// tell is for the fewest.
fn programid(survey: &Survey, category: Option<&str>) -> Option<i32> {
    let told = category.and_then(|category| category.parse().ok());
    (*survey == Survey::ZtfSkydiff).then(|| {
        told.filter(|id| VALID_ZTF_PROGRAMIDS.contains(id))
            .unwrap_or(3)
    })
}

macro_rules! rapid_schema {
    ($files:literal) => {
        LazyLock::new(|| {
            Schema::parse_str(&inline_named_types(
                include_str!(std::concat!($files, ".alert.avsc")),
                &[
                    include_str!(std::concat!($files, ".diaSource.avsc")),
                    include_str!(std::concat!($files, ".diaObject.avsc")),
                    include_str!(std::concat!($files, ".diaForcedSource.avsc")),
                    include_str!(std::concat!($files, ".ssMatch.avsc")),
                    include_str!(std::concat!($files, ".refMatch.avsc")),
                    include_str!(std::concat!($files, ".nedMatch.avsc")),
                    include_str!(std::concat!($files, ".lvsMatch.avsc")),
                    include_str!(std::concat!($files, ".gaiaMatch.avsc")),
                ],
            ))
            .expect("the bundled RAPID schemas must parse")
        })
    };
}

static ROMAN_SCHEMA_V00_09: LazyLock<Schema> =
    rapid_schema!("../../schemas/roman/00.09/rapid.v00_09");
static ROMAN_SCHEMA_V00_10: LazyLock<Schema> =
    rapid_schema!("../../schemas/roman/00.10/rapid.v00_10");

/// RAPID's 00.10 with the record `stack`, which skydiff adds for detections in stacked images.
static STACK_SCHEMA: LazyLock<Schema> = LazyLock::new(|| {
    let mut schema = serde_json::to_value(&*ROMAN_SCHEMA_V00_10).expect("a schema must be JSON");
    let stack: serde_json::Value = serde_json::from_str(include_str!(
        "../../schemas/roman/00.10/skydiff.v01.stack.avsc"
    ))
    .expect("the bundled stack schema must be JSON");
    schema["fields"]
        .as_array_mut()
        .expect("an alert must be a record")
        .push(serde_json::json!({ "name": "stack", "type": stack }));
    Schema::parse(&schema).expect("the schema of stacked alerts must parse")
});

fn roman_schema(schema_id: u32) -> Option<&'static Schema> {
    match schema_id {
        9 => Some(&*ROMAN_SCHEMA_V00_09),
        10 => Some(&*ROMAN_SCHEMA_V00_10),
        1_000_010 => Some(&*STACK_SCHEMA),
        _ => None,
    }
}

/// A single-epoch detection on a Roman difference image.
#[serde_as]
#[skip_serializing_none]
#[serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, Default, ToSchema)]
#[serde(default)]
pub struct RomanDiaSource {
    /// Unique identifier for this source detection.
    #[serde(rename = "diaSourceId", alias = "candid")]
    pub candid: i64,
    /// RAPID-assigned exposure identifier (a pipeline database serial, not a
    /// Roman SOC identifier; see `observation_id`).
    #[serde(rename = "expId")]
    pub exp_id: i64,
    /// Detector (SCA) number.
    pub detector: i32,
    /// Associated diaObject identifier.
    #[serde(rename = "diaObjectId")]
    #[serde(deserialize_with = "deserialize_optional_id")]
    pub dia_object_id: Option<i64>,
    /// Effective mid-observation time (UTC scale) [MJD].
    #[serde(rename = "midpointMjd")]
    pub midpoint_mjd: f64,
    /// Time the alert was processed (UTC scale) [MJD].
    #[serde(rename = "timeProcessedMjd")]
    pub time_processed_mjd: Option<f64>,
    /// Exposure time [s].
    #[serde(rename = "exposureTime")]
    pub exposure_time: Option<f32>,
    /// Right ascension; ICRS [deg].
    pub ra: f64,
    /// Declination; ICRS [deg].
    pub dec: f64,
    /// x-pixel position on detector [pixels].
    pub x: f32,
    /// y-pixel position on detector [pixels].
    pub y: f32,
    /// Uncertainty in x [pixels].
    #[serde(rename = "xErr")]
    pub x_err: Option<f32>,
    /// Uncertainty in y [pixels].
    #[serde(rename = "yErr")]
    pub y_err: Option<f32>,
    /// Uncertainty in ra [deg].
    #[serde(rename = "raErr")]
    pub ra_err: Option<f32>,
    /// Uncertainty in dec [deg].
    #[serde(rename = "decErr")]
    pub dec_err: Option<f32>,
    /// Filter band this source was observed with.
    pub band: Option<Band>,
    /// PSF flux on the difference image, negative for a negative detection [nJy].
    #[serde(rename = "psfFlux")]
    pub psf_flux: Option<f32>,
    /// Uncertainty in psfFlux [nJy].
    #[serde(rename = "psfFluxErr")]
    pub psf_flux_err: Option<f32>,
    /// Signal-to-noise ratio (psfFlux / psfFluxErr).
    pub snr: Option<f32>,
    /// Source was detected as significantly negative.
    #[serde(rename = "isNegative")]
    pub is_negative: bool,
    /// Aperture flux on difference image (schema stub) [nJy].
    #[serde(rename = "apFlux")]
    pub ap_flux: Option<f32>,
    /// Uncertainty in apFlux (schema stub) [nJy].
    #[serde(rename = "apFluxErr")]
    pub ap_flux_err: Option<f32>,
    /// AB zero point of the image the fluxes were measured on: the magnitude of 1 DN/s [mag].
    #[serde(rename = "zeroPoint")]
    pub zero_point: Option<f32>,
    /// Pixel area map value at the source position, a factor in the fluxes.
    #[serde(rename = "pixelAreaFactor")]
    pub pixel_area_factor: Option<f32>,
    /// Forced PSF flux on science image (schema stub) [nJy].
    #[serde(rename = "scienceFlux")]
    pub science_flux: Option<f32>,
    /// Uncertainty in scienceFlux (schema stub) [nJy].
    #[serde(rename = "scienceFluxErr")]
    pub science_flux_err: Option<f32>,
    /// Forced PSF flux on reference image (schema stub) [nJy].
    #[serde(rename = "refFlux")]
    pub ref_flux: Option<f32>,
    /// Uncertainty in refFlux (schema stub) [nJy].
    #[serde(rename = "refFluxErr")]
    pub ref_flux_err: Option<f32>,
    /// Expected 5-sigma limiting magnitude of the difference image (schema
    /// stub) [mag].
    pub diffimglimmag: Option<f32>,
    /// PSF-fit quality metric.
    #[serde(rename = "psfQfit")]
    pub psf_qfit: Option<f32>,
    /// PSF-fit contamination metric.
    #[serde(rename = "psfCfit")]
    pub psf_cfit: Option<f32>,
    /// Reduced chi^2 of the PSF fit.
    #[serde(rename = "psfRChi2")]
    pub psf_rchi2: Option<f32>,
    /// Number of data points (pixels) used in the PSF fit.
    #[serde(rename = "psfNdata")]
    pub psf_ndata: Option<i32>,
    /// Source sharpness statistic.
    pub sharpness: Option<f32>,
    /// Source roundness statistic (first moment ratio).
    pub roundness1: Option<f32>,
    /// Source roundness statistic (second moment ratio).
    pub roundness2: Option<f32>,
    /// Ratio of the source's windowed long to short width; 1 is round.
    pub elongation: Option<f32>,
    /// Peak pixel value in the difference image footprint.
    pub peak: Option<f32>,
    /// Measure of extendedness (schema stub).
    pub extendedness: Option<f32>,
    /// Reliability score from the real-bogus ML classifier.
    pub reliability: Option<f32>,
    /// Score at or above which the classifier calls a detection real.
    #[serde(rename = "reliabilityThreshold")]
    pub reliability_threshold: Option<f32>,
    /// Version of the reliability classifier.
    #[serde(rename = "reliabilityVersion")]
    pub reliability_version: Option<String>,
    /// Second moment along x.
    pub ixx: Option<f32>,
    /// Second moment along y.
    pub iyy: Option<f32>,
    /// Cross second moment.
    pub ixy: Option<f32>,
    /// Uncertainty in ixx.
    #[serde(rename = "ixxErr")]
    pub ixx_err: Option<f32>,
    /// Uncertainty in iyy.
    #[serde(rename = "iyyErr")]
    pub iyy_err: Option<f32>,
    /// Uncertainty in ixy.
    #[serde(rename = "ixyErr")]
    pub ixy_err: Option<f32>,
    /// Bitmask of PSF-fit failure flags.
    #[serde(rename = "psfFitFlags")]
    pub psf_fit_flags: Option<i64>,
    /// Saturated pixel in the source footprint.
    #[serde(rename = "pixelFlags_saturated")]
    pub pixel_flags_saturated: Option<bool>,
    /// Bad pixel in the source footprint.
    #[serde(rename = "pixelFlags_bad")]
    pub pixel_flags_bad: Option<bool>,
    /// Source footprint touches the edge of the usable region.
    #[serde(rename = "pixelFlags_edge")]
    pub pixel_flags_edge: Option<bool>,
    /// Cosmic ray in the source footprint.
    #[serde(rename = "pixelFlags_cr")]
    pub pixel_flags_cr: Option<bool>,
    /// Centroid measurement failed.
    pub centroid_flag: Option<bool>,
    /// Aperture flux measurement failed (schema stub).
    #[serde(rename = "apFlux_flag")]
    pub ap_flux_flag: Option<bool>,
    /// PSF flux measurement failed.
    #[serde(rename = "psfFlux_flag")]
    pub psf_flux_flag: Option<bool>,
    /// Science flux measurement failed (schema stub).
    #[serde(rename = "scienceFlux_flag")]
    pub science_flux_flag: Option<bool>,
    /// Reference flux measurement failed (schema stub).
    #[serde(rename = "refFlux_flag")]
    pub ref_flux_flag: Option<bool>,
    /// Source is a candidate solar-system object.
    #[serde(rename = "isSSCandidate")]
    pub is_ss_candidate: Option<bool>,
    /// MJD of the earliest exposure of the reference image covering this position (UTC scale).
    #[serde(rename = "firstRefMjd")]
    pub first_ref_mjd: Option<f64>,
    /// MJD of the latest exposure of the reference image covering this position (UTC scale).
    #[serde(rename = "lastRefMjd")]
    pub last_ref_mjd: Option<f64>,
    /// Object first detected at or before lastRefMjd, so the reference may hold its light.
    #[serde(rename = "refMayContainObject")]
    pub ref_may_contain_object: Option<bool>,
    /// RAPID field identifier.
    pub field: i32,
    /// HEALPix index at order 6.
    pub hp6: i32,
    /// HEALPix index at order 9.
    pub hp9: i32,
    /// RAPID processing identifier of the science image.
    pub pid: Option<i64>,
    /// RAPID processing identifier of the difference image.
    #[serde(rename = "diffImageId")]
    pub diff_image_id: Option<i64>,
    /// Roman SOC observation identifier.
    #[serde(rename = "observationId", alias = "observation_id")]
    pub observation_id: Option<String>,
    /// Roman program category (CCS core community survey, COM commissioning), or ZTF's programid.
    #[serde(rename = "programCategory")]
    pub program_category: Option<String>,
    /// Roman observing program number.
    pub program: Option<i32>,
    /// Observing plan number.
    pub plan: Option<i32>,
    /// Pass number within the plan.
    pub pass: Option<i32>,
    /// Segment number within the pass.
    pub segment: Option<i32>,
    /// Observation number within the segment.
    pub observation: Option<i32>,
    /// Visit number within the observation.
    pub visit: Option<i32>,
    /// Exposure number within the visit.
    pub exposure: Option<i32>,
    /// Name of the RAPID survey that produced this source.
    pub survey: Option<String>,
}

impl RomanDiaSource {
    /// `objectId` used throughout the pipeline: `ROMAN-`, `JWST-` or `ZTFSKYDIFF-` + diaObjectId, since bare integers read as LSST ids.
    fn object_id(&self, survey: &Survey) -> Result<String, AlertError> {
        match self.dia_object_id {
            Some(id) => Ok(format!("{survey}-{id}")),
            None => Err(AlertError::MissingObjectId),
        }
    }

    fn psf_photometry(&self) -> Result<(f32, f32, f32, f32), AlertError> {
        let psf_flux = self.psf_flux.ok_or(AlertError::MissingFluxPSF)?.abs();
        let psf_flux_err = self.psf_flux_err.ok_or(AlertError::MissingFluxPSFError)?;

        let (magpsf, sigmapsf) = flux2mag(psf_flux, psf_flux_err, ROMAN_ZP_AB_NJY);
        let diffmaglim = self
            .diffimglimmag
            .unwrap_or_else(|| fluxerr2diffmaglim(psf_flux_err, ROMAN_ZP_AB_NJY));
        let snr_psf = self.snr.unwrap_or(psf_flux / psf_flux_err);

        Ok((magpsf, sigmapsf, diffmaglim, snr_psf))
    }
}

/// The images that a detection was made in together. Times are UTC.
#[serde_as]
#[skip_serializing_none]
#[serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, Default, ToSchema)]
pub struct RomanStack {
    /// Length that the stack stands for, the same in all alerts of a topic [s].
    #[serde(rename = "alertCadence")]
    pub alert_cadence: i32,
    /// Start of the first image [MJD].
    #[serde(rename = "obsStartMjd")]
    pub obs_start_mjd: f64,
    /// End of the last image [MJD].
    #[serde(rename = "obsEndMjd")]
    pub obs_end_mjd: f64,
    /// Mean time of the images, by how much each counts [MJD].
    #[serde(rename = "obsWeightedMidpointMjd")]
    pub obs_weighted_midpoint_mjd: f64,
    /// Exposure time of all images together [s].
    #[serde(rename = "integrationTime")]
    pub integration_time: f32,
    /// Images with the place of this detection.
    #[serde(rename = "nImages")]
    pub n_images: i32,
    /// Names of all images of the stack.
    pub images: Vec<String>,
    /// Reduced chi^2 of the fluxes in the images about their mean.
    pub chi2: f32,
    /// Largest part of the flux from one image.
    #[serde(rename = "strongestShare")]
    pub strongest_share: f32,
    /// Largest signal-to-noise ratio in one image.
    #[serde(rename = "strongestSnr")]
    pub strongest_snr: f32,
    /// Places on detectors that it is at, whose flaws are the same in all images there.
    #[serde(rename = "nPlaces")]
    pub n_places: i32,
    /// Least signal-to-noise ratio left without the images at one of those places.
    #[serde(rename = "restSnr")]
    pub rest_snr: f32,
    /// Difference between the light around the detection and a point source, over the noise.
    pub misfit: f32,
    /// Width along the wider axis over that of a point source.
    pub major: f32,
    /// Width along the other axis over that of a point source.
    pub minor: f32,
    /// Part of the variance that comes from known sources at the same place.
    #[serde(rename = "sourceNoiseShare")]
    pub source_noise_share: f32,
    /// Scatter of blank sky around the detection over the errors of the images.
    #[serde(rename = "skyScatter")]
    pub sky_scatter: f32,
    /// Flux at the same place in the differences of the references themselves, where a flaw of
    /// theirs has the other sign [nJy].
    #[serde(rename = "refDiffFlux")]
    pub ref_diff_flux: Option<f32>,
    /// Uncertainty in refDiffFlux [nJy].
    #[serde(rename = "refDiffFluxErr")]
    pub ref_diff_flux_err: Option<f32>,
}

impl RomanStack {
    /// Days to add to its time. Stacks of two lengths can have the same images, so each length
    /// counts as a moment later.
    pub(super) fn later(&self) -> f64 {
        f64::from(self.alert_cadence) * 1e-12
    }

    /// Whether its images span more than 0.01 day (about 15 minutes).
    pub fn is_long(&self) -> bool {
        self.obs_end_mjd - self.obs_start_mjd > 0.01
    }
}

/// A Roman or JWST detection, or one of skydiff's for ZTF; `jdstarthist`, `ndethist` and `stack` are only set on the triggering one.
#[serde_as]
#[skip_serializing_none]
#[serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, ToSchema)]
pub struct RomanCandidate {
    #[serde(flatten)]
    pub dia_source: RomanDiaSource,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub jd: f64,
    pub magpsf: f32,
    pub sigmapsf: f32,
    pub snr_psf: f32,
    /// Reduced chi^2 of the PSF fit.
    pub chipsf: Option<f32>,
    pub diffmaglim: f32,
    pub isdiffpos: bool,
    pub jdstarthist: Option<f64>,
    pub ndethist: Option<i32>,
    /// Length of the stack, if the detection is not in a single image [s].
    pub cadence: Option<i32>,
    pub stack: Option<RomanStack>,
    /// ZTF only: public (1), partnership (2) or Caltech (3).
    pub programid: Option<i32>,
}

impl RomanCandidate {
    fn new(
        mut dia_source: RomanDiaSource,
        dia_object: Option<RomanDiaObject>,
        survey: &Survey,
    ) -> Result<Self, AlertError> {
        // RAPID reports |psfFlux| and carries the sign in isNegative.
        if dia_source.is_negative {
            dia_source.psf_flux = dia_source.psf_flux.map(|flux| -flux.abs());
        }
        let object_id = dia_source.object_id(survey)?;
        let (magpsf, sigmapsf, diffmaglim, snr_psf) = dia_source.psf_photometry()?;

        let (jdstarthist, ndethist) = match dia_object {
            Some(obj) => (
                obj.first_dia_source_mjd.map(mjd_to_jd),
                Some(obj.n_dia_sources),
            ),
            None => (None, None),
        };

        Ok(RomanCandidate {
            jd: light_curve_jd(dia_source.midpoint_mjd, dia_source.band.as_ref()),
            object_id,
            magpsf,
            sigmapsf,
            snr_psf,
            chipsf: dia_source.psf_rchi2,
            diffmaglim,
            isdiffpos: !dia_source.is_negative,
            jdstarthist,
            ndethist,
            cadence: None,
            stack: None,
            programid: programid(survey, dia_source.program_category.as_deref()),
            dia_source,
        })
    }
}

impl TimeSeries for RomanCandidate {
    fn time(&self) -> f64 {
        self.jd
    }
}

/// Only read for `jdstarthist` and `ndethist`; never stored.
#[serde_as]
#[skip_serializing_none]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, Default, ToSchema)]
#[serde(default)]
pub struct RomanDiaObject {
    /// Unique identifier for this object.
    #[serde(rename = "diaObjectId")]
    pub dia_object_id: i64,
    /// First measured right ascension of the object centroid; ICRS [deg].
    pub ra0: f64,
    /// First measured declination of the object centroid; ICRS [deg].
    pub dec0: f64,
    /// Mean right ascension of the object centroid; ICRS [deg].
    #[serde(alias = "meanRa")]
    pub ra: Option<f64>,
    /// Mean declination of the object centroid; ICRS [deg].
    #[serde(alias = "meanDec")]
    pub dec: Option<f64>,
    /// Standard deviation of associated right ascensions [deg].
    #[serde(rename = "raSigma")]
    pub ra_sigma: Option<f32>,
    /// Standard deviation of associated declinations [deg].
    #[serde(rename = "decSigma")]
    pub dec_sigma: Option<f32>,
    /// Total number of associated diaSources.
    #[serde(rename = "nDiaSources")]
    pub n_dia_sources: i32,
    /// MJD of the earliest associated diaSource (UTC scale).
    #[serde(rename = "firstDiaSourceMjd")]
    pub first_dia_source_mjd: Option<f64>,
    /// MJD of the latest associated diaSource (UTC scale).
    #[serde(rename = "lastDiaSourceMjd")]
    pub last_dia_source_mjd: Option<f64>,
    /// Number of L2 images whose footprint held the object position.
    #[serde(rename = "nCoverage", alias = "nDiaCoverage")]
    pub n_coverage: Option<i32>,
}

/// Forced photometry at the object position on a difference image.
#[serde_as]
#[skip_serializing_none]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, Default, AvroSchema, ToSchema)]
#[serde(default)]
pub struct RomanDiaForcedSource {
    #[serde(rename = "diaForcedSourceId")]
    pub dia_forced_source_id: i64,
    #[serde(rename = "expId")]
    pub exp_id: i64,
    pub detector: i32,
    pub ra: f64,
    pub dec: f64,
    pub band: Option<Band>,
    #[serde(rename = "psfFlux")]
    pub psf_flux: Option<f32>,
    #[serde(rename = "psfFluxErr")]
    pub psf_flux_err: Option<f32>,
    #[serde(rename = "scienceFlux")]
    pub science_flux: Option<f32>,
    #[serde(rename = "scienceFluxErr")]
    pub science_flux_err: Option<f32>,
    #[serde(rename = "zeroPoint")]
    pub zero_point: Option<f32>,
    #[serde(rename = "pixelAreaFactor")]
    pub pixel_area_factor: Option<f32>,
    #[serde(rename = "psfFitFlags")]
    pub psf_fit_flags: Option<i64>,
    /// Effective mid-observation time (UTC scale) [MJD].
    #[serde(rename = "midpointMjd")]
    pub midpoint_mjd: f64,
    /// Time the forced photometry was produced (UTC scale) [MJD].
    #[serde(rename = "timeProcessedMjd")]
    pub time_processed_mjd: f64,
}

#[serde_as]
#[skip_serializing_none]
#[serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, ToSchema)]
pub struct RomanForcedPhot {
    #[serde(flatten)]
    pub dia_forced_source: RomanDiaForcedSource,
    pub jd: f64,
    pub magpsf: Option<f32>,
    pub sigmapsf: Option<f32>,
    pub diffmaglim: f32,
    pub isdiffpos: Option<bool>,
    pub snr_psf: Option<f32>,
    /// Length of the stack, if the flux is not from a single image [s].
    pub cadence: Option<i32>,
    /// The lowest of the alerts it came with, as no flux of skydiff's tells its own.
    pub programid: Option<i32>,
}

impl TryFrom<RomanDiaForcedSource> for RomanForcedPhot {
    type Error = AlertError;
    fn try_from(dia_forced_source: RomanDiaForcedSource) -> Result<Self, Self::Error> {
        let psf_flux_err = dia_forced_source
            .psf_flux_err
            .ok_or(AlertError::MissingFluxPSFError)?;

        let (magpsf, sigmapsf, isdiffpos, snr_psf) = match dia_forced_source.psf_flux {
            Some(psf_flux) => {
                let psf_flux_abs = psf_flux.abs();
                let snr_psf = psf_flux_abs / psf_flux_err;
                if snr_psf > SNT {
                    let (magpsf, sigmapsf) = flux2mag(psf_flux_abs, psf_flux_err, ROMAN_ZP_AB_NJY);
                    (
                        Some(magpsf),
                        Some(sigmapsf),
                        Some(psf_flux > 0.0),
                        Some(snr_psf),
                    )
                } else {
                    (None, None, None, None)
                }
            }
            None => (None, None, None, None),
        };

        Ok(RomanForcedPhot {
            jd: light_curve_jd(
                dia_forced_source.midpoint_mjd,
                dia_forced_source.band.as_ref(),
            ),
            magpsf,
            sigmapsf,
            diffmaglim: fluxerr2diffmaglim(psf_flux_err, ROMAN_ZP_AB_NJY),
            isdiffpos,
            snr_psf,
            cadence: None,
            programid: None,
            dia_forced_source,
        })
    }
}

impl TimeSeries for RomanForcedPhot {
    fn time(&self) -> f64 {
        self.jd
    }
}

/// A known solar-system object matching the source position.
#[serde_as]
#[skip_serializing_none]
#[serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, ToSchema)]
pub struct RomanSsMatch {
    /// MPC designation of the matching object.
    pub designation: String,
    /// Predicted right ascension of the object; ICRS [deg].
    pub ra: f64,
    /// Predicted declination of the object; ICRS [deg].
    pub dec: f64,
    /// Separation between the source and the predicted position [arcsec].
    pub sep: f32,
    /// Position angle of the source relative to the predicted position [deg].
    pub pa: f32,
    /// Predicted V magnitude of the object.
    #[serde(rename = "predVMag")]
    pub pred_v_mag: Option<f32>,
}

#[derive(Debug, PartialEq, Clone, Deserialize, Serialize)]
pub struct RomanRawAvroAlert {
    #[serde(rename(deserialize = "schemaVersion"))]
    pub schema_version: Option<String>,
    #[serde(rename(deserialize = "pipelineVersion"))]
    pub pipeline_version: Option<String>,
    #[serde(rename(deserialize = "diaSourceId"))]
    pub candid: i64,
    #[serde(rename(deserialize = "diaSource"))]
    pub dia_source: RomanDiaSource,
    #[serde(rename = "prvDiaSources")]
    pub prv_dia_sources: Option<Vec<RomanDiaSource>>,
    #[serde(rename = "prvDiaForcedSources")]
    #[serde(deserialize_with = "deserialize_prv_forced_sources")]
    pub fp_hists: Option<Vec<RomanForcedPhot>>,
    #[serde(rename = "diaObject")]
    pub dia_object: Option<RomanDiaObject>,
    #[serde(rename = "ssMatches")]
    pub ss_matches: Option<Vec<RomanSsMatch>>,
    #[serde(rename = "cutoutDifference")]
    #[serde(deserialize_with = "deserialize_cutout")]
    pub cutout_difference: Vec<u8>,
    #[serde(rename = "cutoutScience")]
    #[serde(deserialize_with = "deserialize_cutout")]
    pub cutout_science: Vec<u8>,
    #[serde(rename = "cutoutReference")]
    #[serde(deserialize_with = "deserialize_cutout")]
    pub cutout_reference: Vec<u8>,
    #[serde(default)]
    pub stack: Option<RomanStack>,
}

/// RAPID times are UTC, not TAI like Rubin's.
fn mjd_to_jd(mjd: f64) -> f64 {
    mjd + 2400000.5
}

/// NIRCam takes a short and a long band at once, and a light curve has one point per time:
/// the long one counts as a millisecond later.
fn light_curve_jd(mjd: f64, band: Option<&Band>) -> f64 {
    let wavelength = band.and_then(|band| band.to_string().get(1..4)?.parse::<u32>().ok());
    let later = if wavelength > Some(240) { 1e-8 } else { 0.0 };
    mjd_to_jd(mjd) + later
}

fn deserialize_optional_id<'de, D>(deserializer: D) -> Result<Option<i64>, D::Error>
where
    D: Deserializer<'de>,
{
    match i64::deserialize(deserializer)? {
        0 => Ok(None),
        id => Ok(Some(id)),
    }
}

/// Empty if it is null.
fn deserialize_cutout<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
where
    D: Deserializer<'de>,
{
    let cutout: Option<Vec<u8>> = apache_avro::serde_avro_bytes_opt::deserialize(deserializer)?;
    Ok(cutout.unwrap_or_default())
}

fn deserialize_prv_forced_sources<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<RomanForcedPhot>>, D::Error>
where
    D: Deserializer<'de>,
{
    let forced_sources =
        <Option<Vec<RomanDiaForcedSource>> as Deserialize>::deserialize(deserializer)?;
    match forced_sources {
        None => Ok(None),
        Some(forced_sources) => {
            let forced_phots = forced_sources
                .into_iter()
                .filter(|forced_source| forced_source.psf_flux_err.is_some())
                .map(RomanForcedPhot::try_from)
                .collect::<Result<Vec<RomanForcedPhot>, AlertError>>()
                .map_err(serde::de::Error::custom)?;
            Ok(Some(forced_phots))
        }
    }
}

/// The survey's own list stays empty.
#[serdavro]
#[derive(Debug, Deserialize, Serialize, ToSchema, Default)]
pub struct RomanAliases {
    #[serde(rename = "ZTF", default)]
    pub ztf: Vec<String>,
    #[serde(rename = "LSST", default)]
    pub lsst: Vec<String>,
    #[serde(rename = "DECAM", default)]
    pub decam: Vec<String>,
    #[serde(rename = "WINTER", default)]
    pub winter: Vec<String>,
    #[serde(rename = "ASKAP", default)]
    pub askap: Vec<String>,
    #[serde(rename = "ROMAN", default)]
    pub roman: Vec<String>,
    #[serde(rename = "JWST", default)]
    pub jwst: Vec<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct RomanObject {
    #[serde(rename = "_id")]
    pub object_id: String,
    pub prv_candidates: Vec<RomanCandidate>,
    pub fp_hists: Vec<RomanForcedPhot>,
    /// The same of stacked images, of every length together.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stack_candidates: Vec<RomanCandidate>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stack_fp_hists: Vec<RomanForcedPhot>,
    pub is_sso: bool,
    pub cross_matches: Option<HashMap<String, Vec<Document>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_galaxy: Option<HostGalaxyAssociation>,
    pub aliases: Option<RomanAliases>,
    pub coordinates: Coordinates,
    pub created_at: f64,
    pub updated_at: f64,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct RomanAlert {
    #[serde(rename = "_id")]
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: RomanCandidate,
    pub ss_matches: Vec<RomanSsMatch>,
    pub coordinates: Coordinates,
    pub created_at: f64,
    pub updated_at: f64,
}

#[derive(Deserialize, Serialize)]
struct AlertAuxForUpdate {
    #[serde(default)]
    pub prv_candidates: Vec<LightcurveJdOnly>,
    #[serde(default)]
    pub fp_hists: Vec<LightcurveJdOnly>,
    #[serde(default)]
    pub stack_candidates: Vec<LightcurveJdOnly>,
    #[serde(default)]
    pub stack_fp_hists: Vec<LightcurveJdOnly>,
    #[serde(default)]
    pub aliases: Option<Bson>,
    pub version: Option<i32>,
}

/// What an alert adds to the light curves of its object.
pub(super) struct LightCurve<C, F> {
    pub(super) prv_candidates: Vec<C>,
    pub(super) fp_hists: Vec<F>,
    pub(super) stacked: bool,
}

type RomanLightCurve = LightCurve<RomanCandidate, RomanForcedPhot>;

impl<C, F> LightCurve<C, F> {
    /// Where the aux document has the two.
    pub(super) fn fields(&self) -> [&'static str; 2] {
        if self.stacked {
            ["stack_candidates", "stack_fp_hists"]
        } else {
            ["prv_candidates", "fp_hists"]
        }
    }
}

/// The light curve of an alert's own kind: of single images, or of stacks of the same length.
pub fn own_light_curve(single: impl Into<Bson>, stacked: impl Into<Bson>) -> Document {
    doc! {
        "$cond": {
            "if": { "$gt": ["$candidate.cadence", 0] },
            "then": {
                "$filter": {
                    "input": { "$ifNull": [stacked.into(), []] },
                    "as": "point",
                    "cond": { "$eq": ["$$point.cadence", "$candidate.cadence"] },
                }
            },
            "else": single.into(),
        }
    }
}

pub struct RapidAlertWorker<S: RapidSurvey> {
    xmatch_configs: Vec<conf::CatalogXmatchConfig>,
    host_galaxy_config: HostGalaxyConfig,
    db: mongodb::Database,
    alert_collection: mongodb::Collection<RomanAlert>,
    alert_aux_collection: mongodb::Collection<RomanObject>,
    alert_cutout_storage: CutoutStorage,
    alert_aux_collection_update: mongodb::Collection<AlertAuxForUpdate>,
    ztf_alert_aux_collection: mongodb::Collection<Document>,
    lsst_alert_aux_collection: mongodb::Collection<Document>,
    decam_alert_aux_collection: mongodb::Collection<Document>,
    winter_alert_aux_collection: mongodb::Collection<Document>,
    askap_alert_aux_collection: mongodb::Collection<Document>,
    roman_alert_aux_collection: mongodb::Collection<Document>,
    jwst_alert_aux_collection: mongodb::Collection<Document>,
    schema_cache: SchemaCache,
    _survey: PhantomData<S>,
}

pub type RomanAlertWorker = RapidAlertWorker<Roman>;
pub type JwstAlertWorker = RapidAlertWorker<Jwst>;
pub type ZtfSkydiffAlertWorker = RapidAlertWorker<ZtfSkydiff>;

// RAPID makes fields nullable or required from one schema version to the next
fn as_unions(value: Value) -> Value {
    match value {
        Value::Record(fields) => Value::Record(
            fields
                .into_iter()
                .map(|(name, field)| match as_unions(field) {
                    union @ Value::Union(..) => (name, union),
                    plain => (name, Value::Union(1, Box::new(plain))),
                })
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.into_iter().map(as_unions).collect()),
        Value::Union(index, inner) => Value::Union(index, Box::new(as_unions(*inner))),
        other => other,
    }
}

#[instrument(skip_all, err)]
pub(super) fn decode_roman_alert(
    schema_cache: &mut SchemaCache,
    avro_bytes: &[u8],
) -> Result<RomanRawAvroAlert, AlertError> {
    let value = match avro_bytes {
        [b'O', b'b', b'j', 1, ..] => schema_cache.value_from_avro_bytes(avro_bytes)?,
        [0, a, b, c, d, datum @ ..] => {
            let schema_id = u32::from_be_bytes([*a, *b, *c, *d]);
            let schema = roman_schema(schema_id).ok_or_else(|| {
                AlertError::DecodeError(format!("unsupported RAPID schema id {schema_id}"))
            })?;
            from_avro_datum(schema, &mut &datum[..], None)?
        }
        _ => {
            return Err(AlertError::DecodeError(
                "not a RAPID alert packet".to_string(),
            ))
        }
    };
    let mut alert: RomanRawAvroAlert = from_value(&as_unions(value))?;
    // A stack only has the difference.
    let mut needed = vec![&alert.cutout_difference];
    if alert.stack.is_none() {
        needed.extend([&alert.cutout_science, &alert.cutout_reference]);
    }
    if needed.iter().any(|cutout| cutout.is_empty()) {
        return Err(AlertError::DecodeError("missing cutout".to_string()));
    }
    if let Some(dia_object) = &alert.dia_object {
        let dia_object_id = Some(dia_object.dia_object_id);
        alert.dia_source.dia_object_id = dia_object_id;
        for dia_source in alert.prv_dia_sources.iter_mut().flatten() {
            dia_source.dia_object_id = dia_object_id;
        }
    }
    Ok(alert)
}

impl<S: RapidSurvey> RapidAlertWorker<S> {
    async fn get_survey_matches(&self, ra: f64, dec: f64, known: Option<&Bson>) -> RomanAliases {
        let [ztf, lsst, decam, winter, askap, roman, jwst] = find_survey_matches(
            &S::SURVEY,
            ra,
            dec,
            known,
            [
                (Survey::Ztf, &self.ztf_alert_aux_collection),
                (Survey::Lsst, &self.lsst_alert_aux_collection),
                (Survey::Decam, &self.decam_alert_aux_collection),
                (Survey::Winter, &self.winter_alert_aux_collection),
                (Survey::Askap, &self.askap_alert_aux_collection),
                (Survey::Roman, &self.roman_alert_aux_collection),
                (Survey::Jwst, &self.jwst_alert_aux_collection),
            ],
        )
        .await;
        RomanAliases {
            ztf,
            lsst,
            decam,
            winter,
            askap,
            roman,
            jwst,
        }
    }

    async fn link_survey_counterparts(
        &self,
        object_id: &str,
        aliases: &RomanAliases,
    ) -> Result<(), AlertError> {
        if !XMATCH_SURVEYS.contains(&S::SURVEY) {
            return Ok(());
        }
        self.link_counterparts(
            object_id,
            &S::SURVEY,
            [
                (
                    aliases.ztf.as_slice(),
                    &self.ztf_alert_aux_collection,
                    Survey::Ztf,
                ),
                (
                    aliases.lsst.as_slice(),
                    &self.lsst_alert_aux_collection,
                    Survey::Lsst,
                ),
                (
                    aliases.decam.as_slice(),
                    &self.decam_alert_aux_collection,
                    Survey::Decam,
                ),
                (
                    aliases.winter.as_slice(),
                    &self.winter_alert_aux_collection,
                    Survey::Winter,
                ),
                (
                    aliases.askap.as_slice(),
                    &self.askap_alert_aux_collection,
                    Survey::Askap,
                ),
                (
                    aliases.roman.as_slice(),
                    &self.roman_alert_aux_collection,
                    Survey::Roman,
                ),
                (
                    aliases.jwst.as_slice(),
                    &self.jwst_alert_aux_collection,
                    Survey::Jwst,
                ),
            ],
        )
        .await
    }

    async fn get_existing_aux(
        &self,
        object_id: &str,
    ) -> Result<Option<AlertAuxForUpdate>, AlertError> {
        let result = self
            .alert_aux_collection_update
            .find_one(doc! { "_id": object_id })
            .projection(doc! {
                "prv_candidates.jd": 1,
                "fp_hists.jd": 1,
                "stack_candidates.jd": 1,
                "stack_fp_hists.jd": 1,
                "version": 1,
                "aliases": 1,
            })
            .await
            .inspect_err(as_error!())?;
        Ok(result)
    }

    #[instrument(skip(self, light_curve, survey_matches), err)]
    async fn update_aux_fallback(
        &mut self,
        object_id: &str,
        light_curve: &RomanLightCurve,
        survey_matches: &Option<RomanAliases>,
        now: f64,
    ) -> Result<(), AlertError> {
        let [candidates, forced] = light_curve.fields();
        Self::db_only_aux_update(
            object_id,
            doc! {
                candidates: update_timeseries_op(candidates, "jd", &mongify_vec(&light_curve.prv_candidates)),
                forced: update_timeseries_op(forced, "jd", &mongify_vec(&light_curve.fp_hists)),
            },
            survey_matches,
            now,
            &self.alert_aux_collection,
        )
        .await
    }

    /// A flux in a public alert is public, also if an alert for fewer people had it first.
    #[instrument(skip(self, light_curve), err)]
    async fn lower_programids(
        &self,
        object_id: &str,
        light_curve: &RomanLightCurve,
        programid: Option<i32>,
    ) -> Result<(), AlertError> {
        let Some(programid) = programid.filter(|id| *id < 3) else {
            return Ok(());
        };
        let [_, forced] = light_curve.fields();
        let jds: Vec<f64> = light_curve.fp_hists.iter().map(|p| p.jd).collect();
        self.alert_aux_collection
            .update_one(
                doc! { "_id": object_id },
                doc! { "$set": { format!("{forced}.$[point].programid"): programid } },
            )
            .array_filters([
                doc! { "point.jd": { "$in": jds }, "point.programid": { "$gt": programid } },
            ])
            .await?;
        Ok(())
    }

    #[instrument(skip(self, light_curve, survey_matches, existing_alert_aux))]
    async fn update_aux_inner(
        &mut self,
        object_id: &str,
        light_curve: &RomanLightCurve,
        survey_matches: &Option<RomanAliases>,
        now: f64,
        existing_alert_aux: &AlertAuxForUpdate,
    ) -> Result<(), AlertError> {
        let current_version = existing_alert_aux.version;

        let (existing_candidates, existing_forced) = if light_curve.stacked {
            (
                &existing_alert_aux.stack_candidates,
                &existing_alert_aux.stack_fp_hists,
            )
        } else {
            (
                &existing_alert_aux.prv_candidates,
                &existing_alert_aux.fp_hists,
            )
        };
        let [candidates, forced] = light_curve.fields();

        let prepared_candidates = RomanCandidate::prepare_timeseries_update(
            &light_curve.prv_candidates,
            existing_candidates,
            candidates,
        )?;

        let prepared_forced = RomanForcedPhot::prepare_timeseries_update(
            &light_curve.fp_hists,
            existing_forced,
            forced,
        )?;

        let mut push_updates = Document::new();
        Self::add_to_push_aux_update(&mut push_updates, candidates, prepared_candidates);
        Self::add_to_push_aux_update(&mut push_updates, forced, prepared_forced);

        Self::finalize_aux_update(
            object_id,
            push_updates,
            survey_matches,
            current_version,
            now,
            &self.alert_aux_collection,
            Document::new(),
        )
        .await
    }

    #[instrument(skip(self, light_curve, survey_matches, existing_alert_aux), err)]
    async fn update_aux(
        &mut self,
        object_id: &str,
        light_curve: &RomanLightCurve,
        survey_matches: &Option<RomanAliases>,
        now: f64,
        existing_alert_aux: &AlertAuxForUpdate,
    ) -> Result<(), AlertError> {
        match self
            .update_aux_inner(
                object_id,
                light_curve,
                survey_matches,
                now,
                existing_alert_aux,
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(e) => {
                match &e {
                    AlertError::ConcurrentAuxUpdate(_) => debug!(error = %e),
                    AlertError::InvalidTimeseriesInput(_) => warn!(error = %e),
                    _ => error!(error = %e),
                }
                self.update_aux_fallback(object_id, light_curve, survey_matches, now)
                    .await
            }
        }
    }
}

#[async_trait::async_trait]
impl<S: RapidSurvey> AlertWorker for RapidAlertWorker<S> {
    #[instrument(err)]
    async fn new(config_path: &str) -> Result<Self, AlertWorkerError> {
        let config = AppConfig::from_path(config_path)?;

        let xmatch_configs = config
            .crossmatch
            .get(&S::SURVEY)
            .cloned()
            .unwrap_or_default();

        let db: mongodb::Database = config
            .build_db()
            .await
            .inspect_err(as_error!("failed to create mongo client"))?;

        let alert_collection = db.collection(&format!("{}_alerts", S::SURVEY));
        let alert_aux_collection = db.collection(&format!("{}_alerts_aux", S::SURVEY));
        let alert_cutout_storage = config
            .build_cutout_storage(&S::SURVEY)
            .await
            .inspect_err(as_error!("failed to create cutout storage"))?;
        let alert_aux_collection_update = db.collection(&format!("{}_alerts_aux", S::SURVEY));

        let ztf_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&ztf::ALERT_AUX_COLLECTION);

        let lsst_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&lsst::ALERT_AUX_COLLECTION);

        let decam_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&decam::ALERT_AUX_COLLECTION);

        let winter_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&winter::ALERT_AUX_COLLECTION);

        let askap_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&askap::ALERT_AUX_COLLECTION);

        let roman_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(ALERT_AUX_COLLECTION);

        let jwst_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(JWST_ALERT_AUX_COLLECTION);

        let worker = RapidAlertWorker {
            xmatch_configs,
            host_galaxy_config: config.host_galaxy.for_survey(&S::SURVEY),
            db,
            alert_collection,
            alert_aux_collection,
            alert_cutout_storage,
            alert_aux_collection_update,
            ztf_alert_aux_collection,
            lsst_alert_aux_collection,
            decam_alert_aux_collection,
            winter_alert_aux_collection,
            askap_alert_aux_collection,
            roman_alert_aux_collection,
            jwst_alert_aux_collection,
            schema_cache: SchemaCache::default(),
            _survey: PhantomData,
        };
        Ok(worker)
    }

    fn survey() -> Survey {
        S::SURVEY
    }

    fn output_queue_name(&self) -> String {
        format!("{}_alerts_enrichment_queue", S::SURVEY)
    }

    #[instrument(skip_all, err)]
    async fn process_alert(&mut self, avro_bytes: &[u8]) -> Result<ProcessAlertStatus, AlertError> {
        let now = Time::now().to_jd();
        let avro_alert =
            decode_roman_alert(&mut self.schema_cache, avro_bytes).inspect_err(as_error!())?;

        let stack = avro_alert.stack;
        let cadence = stack.as_ref().map(|stack| stack.alert_cadence);
        let mut candidate =
            RomanCandidate::new(avro_alert.dia_source, avro_alert.dia_object, &S::SURVEY)?;
        let later = stack.as_ref().map_or(0.0, RomanStack::later);
        candidate.cadence = cadence;
        candidate.jd += later;

        let candid = candidate.dia_source.candid;
        let object_id = candidate.object_id.clone();
        let ra = candidate.dia_source.ra;
        let dec = candidate.dia_source.dec;
        let ss_matches = avro_alert.ss_matches.unwrap_or_default();
        let is_sso = !ss_matches.is_empty() || candidate.dia_source.is_ss_candidate == Some(true);

        let mut prv_candidates = avro_alert
            .prv_dia_sources
            .unwrap_or_default()
            .into_iter()
            .filter(|dia_source| dia_source.psf_flux.is_some() && dia_source.psf_flux_err.is_some())
            .map(|dia_source| RomanCandidate::new(dia_source, None, &S::SURVEY))
            .collect::<Result<Vec<_>, _>>()?;
        let mut fp_hists = avro_alert.fp_hists.unwrap_or_default();
        for point in &mut prv_candidates {
            point.cadence = cadence;
            point.jd += later;
        }
        for point in &mut fp_hists {
            point.cadence = cadence;
            point.jd += later;
            point.programid = candidate.programid;
        }
        prv_candidates.push(candidate.clone());
        candidate.stack = stack;

        RomanCandidate::sanitize_timeseries(&mut prv_candidates);
        RomanForcedPhot::sanitize_timeseries(&mut fp_hists);
        let light_curve = LightCurve {
            prv_candidates,
            fp_hists,
            stacked: cadence.is_some(),
        };

        let alert = RomanAlert {
            candid,
            object_id: object_id.clone(),
            candidate,
            ss_matches,
            coordinates: Coordinates::new(ra, dec),
            created_at: now,
            updated_at: now,
        };

        if self
            .check_alert_exists(candid, &self.alert_collection)
            .await
            .inspect_err(as_error!())?
        {
            return Ok(ProcessAlertStatus::Exists(candid));
        }

        let existing_alert_aux = self.get_existing_aux(&object_id).await?;

        let (match_ra, match_dec) = mean_position(
            light_curve
                .prv_candidates
                .iter()
                .map(|p| (p.dia_source.ra, p.dia_source.dec)),
        )
        .unwrap_or((ra, dec));
        let survey_matches = Some(
            self.get_survey_matches(
                match_ra,
                match_dec,
                existing_alert_aux
                    .as_ref()
                    .and_then(|aux| aux.aliases.as_ref())
                    .filter(|_| !is_sso),
            )
            .await,
        );
        if let Some(aliases) = survey_matches.as_ref().filter(|_| !is_sso) {
            self.link_survey_counterparts(&object_id, aliases)
                .await
                .inspect_err(as_error!())?;
        }

        if let Some(existing) = existing_alert_aux {
            self.update_aux(&object_id, &light_curve, &survey_matches, now, &existing)
                .await
                .inspect_err(as_error!())?;
        } else {
            let xmatches = xmatch(
                ra,
                dec,
                &object_id,
                &S::SURVEY,
                &self.xmatch_configs,
                &self.db,
            )
            .await?;
            let host_galaxy = host::associate_with_photometry(
                ra,
                dec,
                &xmatches,
                &self.host_galaxy_config,
                &self.xmatch_configs,
                &S::SURVEY,
                &object_id,
                &self.db,
            )
            .await;
            let mut obj = RomanObject {
                object_id: object_id.clone(),
                prv_candidates: Vec::new(),
                fp_hists: Vec::new(),
                stack_candidates: Vec::new(),
                stack_fp_hists: Vec::new(),
                is_sso,
                cross_matches: Some(xmatches),
                host_galaxy,
                aliases: survey_matches,
                coordinates: Coordinates::new(ra, dec),
                created_at: now,
                updated_at: now,
            };
            let points = (
                light_curve.prv_candidates.clone(),
                light_curve.fp_hists.clone(),
            );
            if light_curve.stacked {
                (obj.stack_candidates, obj.stack_fp_hists) = points;
            } else {
                (obj.prv_candidates, obj.fp_hists) = points;
            }
            let result = self.insert_aux(&obj, &self.alert_aux_collection).await;
            if let Err(AlertError::AlertAuxExists) = result {
                debug!(
                    "Alert aux document for object_id {} already exists. Using fallback update.",
                    object_id
                );
                self.update_aux_fallback(&object_id, &light_curve, &obj.aliases, now)
                    .await
                    .inspect_err(as_error!())?;
            } else {
                result.inspect_err(as_error!())?;
            }
        }

        self.lower_programids(&object_id, &light_curve, alert.candidate.programid)
            .await
            .inspect_err(as_error!())?;

        let uncompress = |cutout: Vec<u8>| match cutout.is_empty() {
            true => Ok(cutout),
            false => uncompress_image(cutout).inspect_err(as_error!()),
        };
        self.format_and_insert_cutouts(
            candid,
            &object_id,
            uncompress(avro_alert.cutout_science)?,
            uncompress(avro_alert.cutout_reference)?,
            uncompress(avro_alert.cutout_difference)?,
            &self.alert_cutout_storage,
        )
        .await
        .inspect_err(as_error!())?;

        let status = self
            .format_and_insert_alert(candid, &alert, &self.alert_collection)
            .await
            .inspect_err(as_error!())?;

        Ok(status)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::{
        enums::Survey,
        testing::{
            assert_update_aux_branches_and_fallback, drop_alert_from_collections,
            roman_alert_worker, AlertRandomizer, AuxBranchSnapshot, AuxUpdateBranchTestAdapter,
        },
    };

    struct PrvLightcurveGen {
        template: RomanCandidate,
        next_candid: i64,
    }

    impl PrvLightcurveGen {
        fn new(template: RomanCandidate, first_candid: i64) -> Self {
            Self {
                template,
                next_candid: first_candid,
            }
        }

        fn at_jd(&mut self, jd: f64) -> RomanCandidate {
            let mut candidate = self.template.clone();
            candidate.jd = jd;
            candidate.dia_source.midpoint_mjd = jd - 2400000.5;
            candidate.dia_source.candid = self.next_candid;
            self.next_candid += 1;
            candidate
        }
    }

    async fn seed_roman_alert(worker: &mut RomanAlertWorker) -> (i64, String, Vec<u8>) {
        let (candid, object_id, _ra, _dec, bytes_content) =
            AlertRandomizer::new_randomized(Survey::Roman).get().await;
        let status = worker.process_alert(&bytes_content).await.unwrap();
        assert_eq!(status, ProcessAlertStatus::Added(candid));
        (candid, format!("ROMAN-{object_id}"), bytes_content)
    }

    async fn load_aux(worker: &RomanAlertWorker, object_id: &str) -> AlertAuxForUpdate {
        worker.get_existing_aux(object_id).await.unwrap().unwrap()
    }

    async fn set_aux_fields(worker: &RomanAlertWorker, object_id: &str, set_doc: Document) {
        worker
            .alert_aux_collection
            .update_one(doc! { "_id": object_id }, doc! { "$set": set_doc })
            .await
            .unwrap();
    }

    async fn apply_update(
        worker: &mut RomanAlertWorker,
        object_id: &str,
        light_curve: RomanLightCurve,
        survey_matches: &Option<RomanAliases>,
        existing_aux: &AlertAuxForUpdate,
    ) {
        worker
            .update_aux(
                object_id,
                &light_curve,
                survey_matches,
                Time::now().to_jd(),
                existing_aux,
            )
            .await
            .unwrap();
    }

    struct RomanAuxBranchAdapter {
        lc_gen: PrvLightcurveGen,
    }

    #[async_trait::async_trait]
    impl AuxUpdateBranchTestAdapter for RomanAuxBranchAdapter {
        type Worker = RomanAlertWorker;
        type ExistingAux = AlertAuxForUpdate;
        type SurveyMatches = Option<RomanAliases>;
        type Updates = RomanLightCurve;

        async fn load_existing(&self, worker: &Self::Worker, object_id: &str) -> Self::ExistingAux {
            load_aux(worker, object_id).await
        }

        fn snapshot(&self, existing_aux: &Self::ExistingAux) -> AuxBranchSnapshot {
            AuxBranchSnapshot {
                series: vec![existing_aux.prv_candidates.clone()],
                version: existing_aux.version,
            }
        }

        fn survey_matches(&self) -> Self::SurveyMatches {
            Some(RomanAliases::default())
        }

        fn empty_updates(&self) -> Self::Updates {
            LightCurve {
                prv_candidates: vec![],
                fp_hists: vec![],
                stacked: false,
            }
        }

        fn updates_at_jds(&mut self, jds: &[f64]) -> Self::Updates {
            assert_eq!(jds.len(), 1);
            LightCurve {
                prv_candidates: vec![self.lc_gen.at_jd(jds[0])],
                fp_hists: vec![],
                stacked: false,
            }
        }

        async fn inject_corrupted_existing(&self, worker: &Self::Worker, object_id: &str) {
            set_aux_fields(
                worker,
                object_id,
                doc! {
                    "prv_candidates": vec![
                        doc! { "jd": 2.0 },
                        doc! { "jd": 1.0 },
                        doc! { "jd": 1.0 },
                    ],
                    "fp_hists": vec![
                        doc! { "jd": 3.0 },
                        doc! { "jd": 2.0 },
                        doc! { "jd": 2.0 },
                    ],
                },
            )
            .await;
        }

        fn expected_repaired_jds(&self) -> Vec<Vec<f64>> {
            vec![vec![1.0, 2.0], vec![2.0, 3.0]]
        }

        async fn inject_non_finite_existing(&self, worker: &Self::Worker, object_id: &str) {
            set_aux_fields(
                worker,
                object_id,
                doc! {
                    "prv_candidates": vec![
                        doc! { "jd": f64::NAN },
                        doc! { "jd": 1.0 },
                    ],
                },
            )
            .await;
        }

        fn expected_non_finite_repaired_jds(&self) -> Vec<Vec<f64>> {
            vec![vec![1.0], vec![2.0, 3.0]]
        }

        async fn apply_update(
            &self,
            worker: &mut Self::Worker,
            object_id: &str,
            updates: Self::Updates,
            survey_matches: &Self::SurveyMatches,
            existing_aux: &Self::ExistingAux,
        ) {
            apply_update(worker, object_id, updates, survey_matches, existing_aux).await;
        }
    }

    #[test]
    fn test_bands_taken_at_once_are_two_points() {
        let point = |band: Band| {
            RomanForcedPhot::try_from(RomanDiaForcedSource {
                band: Some(band),
                psf_flux_err: Some(1.0),
                midpoint_mjd: 60926.33038443287,
                ..Default::default()
            })
            .unwrap()
        };
        let mut points = vec![point(Band::F277W), point(Band::F200W), point(Band::F200W)];
        RomanForcedPhot::sanitize_timeseries(&mut points);
        let bands: Vec<_> = points.iter().map(|p| &p.dia_forced_source.band).collect();
        assert_eq!(bands, [&Some(Band::F200W), &Some(Band::F277W)]);
        assert!(points[1].jd - points[0].jd < 2e-8);
    }

    #[tokio::test]
    async fn test_roman_alert_from_avro_bytes() {
        let mut schema_cache = SchemaCache::default();

        let (candid, object_id, ra, dec, bytes_content) =
            AlertRandomizer::new_randomized(Survey::Roman).get().await;
        let object_id = format!("ROMAN-{object_id}");
        let alert = decode_roman_alert(&mut schema_cache, &bytes_content);
        assert!(alert.is_ok(), "{:?}", alert.err());

        let alert = alert.unwrap();
        assert_eq!(alert.candid, candid);
        assert_eq!(alert.schema_version.as_deref(), Some("00.10"));

        assert_eq!(alert.dia_source.band.clone().unwrap(), Band::F146);
        assert_eq!(alert.dia_source.diff_image_id, Some(336663));

        let prv_candidates = alert
            .prv_dia_sources
            .clone()
            .unwrap()
            .into_iter()
            .map(|dia_source| RomanCandidate::new(dia_source, None, &Survey::Roman))
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(prv_candidates.len(), 27);
        assert!(prv_candidates.iter().all(|pc| pc.object_id == object_id));

        let candidate =
            RomanCandidate::new(alert.dia_source, alert.dia_object, &Survey::Roman).unwrap();
        assert_eq!(candidate.object_id, object_id);
        assert!((candidate.dia_source.ra - ra).abs() < 1e-6);
        assert!((candidate.dia_source.dec - dec).abs() < 1e-6);
        assert!((candidate.jd - 2461679.80210648).abs() < 1e-6);
        assert!((candidate.magpsf - 24.825713).abs() < 1e-4);
        assert!((candidate.sigmapsf - 0.050215).abs() < 1e-5);
        assert!((candidate.snr_psf - 21.621889).abs() < 1e-5);
        assert!((candidate.diffmaglim - 26.415522).abs() < 1e-4);
        assert_eq!(candidate.isdiffpos, true);
        assert_eq!(candidate.ndethist, Some(28));
        assert!((candidate.jdstarthist.unwrap() - 2461679.80210648).abs() < 1e-6);
        assert!(candidate.dia_source.ap_flux.is_none());
        assert!(candidate.dia_source.science_flux.is_none());

        assert!(alert.fp_hists.is_none());
        assert!(alert.ss_matches.is_none());

        assert_eq!(alert.cutout_science.len(), 34560);
        assert_eq!(alert.cutout_reference.len(), 34560);
        assert_eq!(alert.cutout_difference.len(), 34560);
    }

    #[test]
    fn test_roman_alert_from_kafka_packet() {
        let mut schema_cache = SchemaCache::default();
        for (schema_id, path) in [
            (9u32, "tests/data/alerts/roman/alert_v00_09.avro"),
            (10, "tests/data/alerts/roman/alert.avro"),
            (1_000_010, "tests/data/alerts/roman/stack.avro"),
        ] {
            let payload = std::fs::read(path).unwrap();
            let value = apache_avro::Reader::new(&payload[..])
                .unwrap()
                .next()
                .unwrap()
                .unwrap();
            let mut packet = vec![0];
            packet.extend_from_slice(&schema_id.to_be_bytes());
            packet.extend(
                apache_avro::to_avro_datum(roman_schema(schema_id).unwrap(), value).unwrap(),
            );
            let from_file = decode_roman_alert(&mut schema_cache, &payload).unwrap();
            assert_eq!(
                decode_roman_alert(&mut schema_cache, &packet).unwrap(),
                from_file
            );
            let (object, stacked) = match schema_id {
                1_000_010 => (8001902000097763, true),
                _ => (49841446, false),
            };
            assert_eq!(from_file.dia_source.dia_object_id, Some(object));
            assert_eq!(from_file.stack.is_some(), stacked);

            packet[4] = 11;
            assert!(decode_roman_alert(&mut schema_cache, &packet).is_err());
        }
    }

    #[test]
    fn test_uncompress_cutout() {
        let payload = std::fs::read("tests/data/alerts/roman/alert.avro").unwrap();
        let alert = decode_roman_alert(&mut SchemaCache::default(), &payload).unwrap();

        let plain = uncompress_image(alert.cutout_science).unwrap();
        assert!(plain.starts_with(b"SIMPLE  =                    T"));
        assert_eq!(&plain[240..270], b"NAXIS1  =                  129");
        assert_eq!(plain.len(), 83520);
        assert_eq!(uncompress_image(plain.clone()).unwrap(), plain);
    }

    #[tokio::test]
    async fn test_update_aux_branches_and_fallback() {
        let mut worker = roman_alert_worker().await;

        let (candid, object_id, bytes_content) = seed_roman_alert(&mut worker).await;
        let parsed_alert = decode_roman_alert(&mut worker.schema_cache, &bytes_content).unwrap();
        let base_prv =
            RomanCandidate::new(parsed_alert.dia_source.clone(), None, &Survey::Roman).unwrap();
        let mut adapter = RomanAuxBranchAdapter {
            lc_gen: PrvLightcurveGen::new(base_prv, candid + 1),
        };

        assert_update_aux_branches_and_fallback(&mut worker, &object_id, &mut adapter).await;

        drop_alert_from_collections(candid, &Survey::Roman)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_process_alert_cutout_stored_and_retrievable() {
        let mut worker = roman_alert_worker().await;
        let (candid, _object_id, bytes_content) = seed_roman_alert(&mut worker).await;

        let parsed_alert = decode_roman_alert(&mut worker.schema_cache, &bytes_content).unwrap();

        let stored = worker
            .alert_cutout_storage
            .retrieve_cutouts(candid, false)
            .await
            .expect("cutout should be retrievable after process_alert");

        assert_eq!(stored.candid, candid);
        assert_eq!(
            stored.cutout_science,
            uncompress_image(parsed_alert.cutout_science).unwrap()
        );
        assert_eq!(
            stored.cutout_template,
            uncompress_image(parsed_alert.cutout_reference).unwrap()
        );
        assert_eq!(
            stored.cutout_difference,
            uncompress_image(parsed_alert.cutout_difference).unwrap()
        );

        drop_alert_from_collections(candid, &Survey::Roman)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_process_alert_cutout_deduplication() {
        let mut worker = roman_alert_worker().await;
        let (candid, _object_id, _ra, _dec, bytes_content) =
            AlertRandomizer::new_randomized(Survey::Roman).get().await;

        let first = worker.process_alert(&bytes_content).await.unwrap();
        assert_eq!(first, ProcessAlertStatus::Added(candid));

        let second = worker.process_alert(&bytes_content).await.unwrap();
        assert_eq!(second, ProcessAlertStatus::Exists(candid));

        drop_alert_from_collections(candid, &Survey::Roman)
            .await
            .unwrap();
    }
}
