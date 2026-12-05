use crate::{
    alert::{
        askap,
        base::{
            AlertError, AlertWorker, AlertWorkerError, LightcurveJdOnly, ProcessAlertStatus,
            SchemaRegistry,
        },
        decam, roman, winter, ztf, TimeSeries,
    },
    conf::{self, AppConfig, BoomConfigError},
    utils::{
        cutouts::CutoutStorage,
        db::{mongify_vec, update_timeseries_op},
        enums::Survey,
        host::{self, HostGalaxyAssociation, HostGalaxyConfig},
        lightcurves::{flux2mag, fluxerr2diffmaglim, Band, LSST_ZP_AB_NJY, SNT},
        o11y::logging::as_error,
        spatial::{xmatch, Coordinates},
    },
};
use apache_avro_macros::serdavro;
use constcat::concat;
use flare::Time;
use hifitime::Epoch;
use mongodb::bson::{doc, Document};
use serde::{Deserialize, Deserializer, Serialize};
use serde_with::{serde_as, skip_serializing_none};
use std::collections::HashMap;
use tracing::{debug, error, instrument, warn};
use utoipa::ToSchema;

pub const STREAM_NAME: &str = "LSST";
pub const LSST_DEC_RANGE: (f64, f64) = (-90.0, 33.5);
pub const LSST_POSITION_UNCERTAINTY: f64 = 0.1; // arcsec
pub const ALERT_COLLECTION: &str = concat!(STREAM_NAME, "_alerts");
pub const ALERT_AUX_COLLECTION: &str = concat!(STREAM_NAME, "_alerts_aux");

pub const LSST_ZTF_XMATCH_RADIUS: f64 =
    (LSST_POSITION_UNCERTAINTY.max(ztf::ZTF_POSITION_UNCERTAINTY) / 3600.0_f64).to_radians();
pub const LSST_DECAM_XMATCH_RADIUS: f64 =
    (LSST_POSITION_UNCERTAINTY.max(decam::DECAM_POSITION_UNCERTAINTY) / 3600.0_f64).to_radians();
pub const LSST_WINTER_XMATCH_RADIUS: f64 =
    (LSST_POSITION_UNCERTAINTY.max(winter::WINTER_POSITION_UNCERTAINTY) / 3600.0_f64).to_radians();
pub const LSST_ASKAP_XMATCH_RADIUS: f64 =
    (LSST_POSITION_UNCERTAINTY.max(askap::ASKAP_POSITION_UNCERTAINTY) / 3600.0_f64).to_radians();
pub const LSST_ROMAN_XMATCH_RADIUS: f64 =
    (LSST_POSITION_UNCERTAINTY.max(roman::ROMAN_POSITION_UNCERTAINTY) / 3600.0_f64).to_radians();

pub const LSST_SCHEMA_REGISTRY_URL: &str =
    "https://rubin-alert-schemas.slac.stanford.edu/schema-registry";
pub const LSST_SCHEMA_REGISTRY_GITHUB_FALLBACK_URL: &str =
    "https://github.com/lsst/alert_packet/tree/main/python/lsst/alert/packet/schema";

/// Serde-with adapter that accepts both an Avro union (nullable field) and a plain Avro value
/// (non-optional field), deserializing both into `Option<T>`. This preserves backwards
/// compatibility when an Avro schema makes a previously-optional field mandatory, while our
/// Rust structs keep the field as `Option<T>`.
///
/// Wire-format cases handled:
///   Union(Null)   → visit_unit  → None
///   Union(Int(n)) → visit_i32   → Some(n)   (v10: field was nullable)
///   Int(n)        → visit_i32   → Some(n)   (v11: field is non-optional)
struct FlexibleOption;

struct FlexibleOptionVisitor<T>(std::marker::PhantomData<T>);

impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for FlexibleOptionVisitor<T> {
    type Value = Option<T>;

    fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("an optional or plain Avro value")
    }

    fn visit_unit<E: serde::de::Error>(self) -> Result<Option<T>, E> {
        Ok(None)
    }

    fn visit_none<E: serde::de::Error>(self) -> Result<Option<T>, E> {
        Ok(None)
    }

    fn visit_some<D: Deserializer<'de>>(self, de: D) -> Result<Option<T>, D::Error> {
        T::deserialize(de).map(Some)
    }

    fn visit_i32<E: serde::de::Error>(self, v: i32) -> Result<Option<T>, E> {
        T::deserialize(serde::de::value::I32Deserializer::<E>::new(v)).map(Some)
    }

    fn visit_bool<E: serde::de::Error>(self, v: bool) -> Result<Option<T>, E> {
        T::deserialize(serde::de::value::BoolDeserializer::<E>::new(v)).map(Some)
    }

    fn visit_str<E: serde::de::Error>(self, v: &str) -> Result<Option<T>, E> {
        T::deserialize(serde::de::value::StrDeserializer::<E>::new(v)).map(Some)
    }
}

impl<'de, T: Deserialize<'de>> serde_with::DeserializeAs<'de, Option<T>> for FlexibleOption {
    fn deserialize_as<D: Deserializer<'de>>(de: D) -> Result<Option<T>, D::Error> {
        de.deserialize_any(FlexibleOptionVisitor(std::marker::PhantomData))
    }
}

#[serde_as]
#[skip_serializing_none]
#[serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, Default, ToSchema)]
#[serde(default)]
pub struct DiaSource {
    /// Unique identifier of this DiaSource.
    #[serde(rename = "diaSourceId", alias = "candid")]
    pub candid: i64,
    /// Id of the visit where this diaSource was measured.
    pub visit: i64,
    /// Id of the detector where this diaSource was measured. Datatype short instead of byte because of DB concerns about unsigned bytes.
    pub detector: i32,
    /// Id of the diaObject this source was associated with, if any. If not, it is set to NULL (each diaSource will be associated with either a diaObject or ssObject).
    #[serde(rename = "diaObjectId")]
    #[serde(deserialize_with = "deserialize_optional_id")]
    pub dia_object_id: Option<i64>,
    /// Id of the ssObject this source was associated with, if any. If not, it is set to NULL (each diaSource will be associated with either a diaObject or ssObject).
    #[serde(rename = "ssObjectId")]
    #[serde(deserialize_with = "deserialize_optional_id")]
    pub ss_object_id: Option<i64>,
    /// Id of the parent diaSource this diaSource has been deblended from, if any.
    #[serde(rename = "parentDiaSourceId")]
    pub parent_dia_source_id: Option<i64>,
    /// Effective mid-visit time for this diaSource, expressed as Modified Julian Date, International Atomic Time [d].
    #[serde(rename = "midpointMjdTai")]
    pub midpoint_mjd_tai: f64,
    /// Effective exposure time for this diaSource [s].
    #[serde(rename = "exposureTime")]
    pub exposure_time: Option<f32>,
    /// Right ascension coordinate of the center of this diaSource [deg].
    pub ra: f64,
    /// Angular error of Right Ascension (dRA*cos(Dec)) [deg].
    #[serde(rename = "raErr")]
    pub ra_err: Option<f32>,
    /// Declination coordinate of the center of this diaSource [deg].
    pub dec: f64,
    /// Angular error of dec [deg].
    #[serde(rename = "decErr")]
    pub dec_err: Option<f32>,
    /// General centroid algorithm failure flag; set if anything went wrong when fitting the centroid. Another centroid flag field should also be set to provide more information.
    pub centroid_flag: Option<bool>,
    /// Flux in a 12 pixel radius aperture on the difference image [nJy].
    #[serde(rename = "apFlux")]
    pub ap_flux: Option<f32>,
    /// Estimated uncertainty of apFlux [nJy].
    #[serde(rename = "apFluxErr")]
    pub ap_flux_err: Option<f32>,
    /// General aperture flux algorithm failure flag; set if anything went wrong when measuring aperture fluxes. Another apFlux flag field should also be set to provide more information.
    #[serde(rename = "apFlux_flag")]
    pub ap_flux_flag: Option<bool>,
    /// The source is closer to the edge of the measurement image than the aperture radius.
    #[serde(rename = "apFlux_flag_apertureTruncated")]
    pub ap_flux_flag_aperture_truncated: Option<bool>,
    /// The original peak on the PSF-convolved detection difference image was negative.
    #[serde(rename = "isNegative")]
    pub is_negative: Option<bool>,
    /// The signal-to-noise ratio at which this source was detected in the difference image.
    pub snr: Option<f32>,
    /// Flux for Point Source model. Note this actually measures the flux difference between the template and the visit image [nJy].
    #[serde(rename = "psfFlux")]
    pub psf_flux: Option<f32>,
    /// Uncertainty of psfFlux [nJy].
    #[serde(rename = "psfFluxErr")]
    pub psf_flux_err: Option<f32>,
    /// Chi^2 statistic of the point source model fit.
    #[serde(rename = "psfChi2")]
    pub psf_chi2: Option<f32>,
    /// The number of data points (pixels) used to fit the point source model.
    #[serde(rename = "psfNdata")]
    #[serde_as(deserialize_as = "FlexibleOption")]
    pub psf_ndata: Option<i32>,
    /// Failure to derive linear least-squares fit of psf model. Another psfFlux flag field should also be set to provide more information.
    #[serde(rename = "psfFlux_flag")]
    pub psf_flux_flag: Option<bool>,
    /// Object was too close to the edge of the image to use the full PSF model.
    #[serde(rename = "psfFlux_flag_edge")]
    pub psf_flux_flag_edge: Option<bool>,
    /// Not enough non-rejected pixels in data to attempt the fit.
    #[serde(rename = "psfFlux_flag_noGoodPixels")]
    pub psf_flux_flag_no_good_pixels: Option<bool>,
    /// Flux for a trailed source model. Note this actually measures the flux difference between the template and the visit image [nJy].
    #[serde(rename = "trailFlux")]
    pub trail_flux: Option<f32>,
    /// Uncertainty of trailFlux [nJy].
    #[serde(rename = "trailFluxErr")]
    pub trail_flux_err: Option<f32>,
    /// Right ascension coordinate of centroid for trailed source model [deg].
    #[serde(rename = "trailRa")]
    pub trail_ra: Option<f64>,
    /// Angular error of trailRa (dRA*cos(Dec)) [deg].
    #[serde(rename = "trailRaErr")]
    pub trail_ra_err: Option<f32>,
    /// Declination coordinate of centroid for trailed source model [deg].
    #[serde(rename = "trailDec")]
    pub trail_dec: Option<f64>,
    /// Angular error of trailDec [deg].
    #[serde(rename = "trailDecErr")]
    pub trail_dec_err: Option<f32>,
    /// Maximum likelihood fit of trail length [arcsec].
    #[serde(rename = "trailLength")]
    pub trail_length: Option<f32>,
    /// Uncertainty of trailLength [arcsec].
    #[serde(rename = "trailLengthErr")]
    pub trail_length_err: Option<f32>,
    /// Maximum likelihood fit of the angle between the meridian through the centroid and the trail direction (bearing) [deg].
    #[serde(rename = "trailAngle")]
    pub trail_angle: Option<f32>,
    /// Uncertainty of trailAngle [deg].
    #[serde(rename = "trailAngleErr")]
    pub trail_angle_err: Option<f32>,
    /// Chi^2 statistic of the trailed source model fit.
    #[serde(rename = "trailChi2")]
    pub trail_chi2: Option<f32>,
    /// The number of data points (pixels) used to fit the trailed source model.
    #[serde(rename = "trailNdata")]
    #[serde_as(deserialize_as = "FlexibleOption")]
    pub trail_ndata: Option<i32>,
    /// This flag is set if a trailed source extends onto or past edge pixels.
    pub trail_flag_edge: Option<bool>,
    /// The trailed source fitting algorithm failed.
    pub trail_flag: Option<bool>,
    /// Integer key indicating which algorithm was used to measure trailed source. 1=SDSSShape, 2=HSMShape.
    #[serde(rename = "trailAlgorithm")]
    pub trail_algorithm: Option<i32>,
    /// Forced photometry flux for a point source model measured on the visit image centered at DiaSource position [nJy].
    #[serde(rename = "scienceFlux")]
    pub science_flux: Option<f32>,
    /// Estimated uncertainty of scienceFlux [nJy].
    #[serde(rename = "scienceFluxErr")]
    pub science_flux_err: Option<f32>,
    /// Forced PSF photometry on science image failed. Another forced_PsfFlux flag field should also be set to provide more information.
    #[serde(rename = "forced_PsfFlux_flag")]
    pub forced_psf_flux_flag: Option<bool>,
    /// Forced PSF flux on science image was too close to the edge of the image to use the full PSF model.
    #[serde(rename = "forced_PsfFlux_flag_edge")]
    pub forced_psf_flux_flag_edge: Option<bool>,
    /// Forced PSF flux not enough non-rejected pixels in data to attempt the fit.
    #[serde(rename = "forced_PsfFlux_flag_noGoodPixels")]
    pub forced_psf_flux_flag_no_good_pixels: Option<bool>,
    /// Forced photometry flux for a point source model measured on the template image centered at the DiaObject position [nJy].
    #[serde(rename = "templateFlux")]
    pub template_flux: Option<f32>,
    /// Uncertainty of templateFlux [nJy].
    #[serde(rename = "templateFluxErr")]
    pub template_flux_err: Option<f32>,
    /// General source shape algorithm failure flag; set if anything went wrong when measuring the shape. Another shape flag field should also be set to provide more information.
    pub shape_flag: Option<bool>,
    /// No pixels were useable for computing shape measurement.
    pub shape_flag_no_pixels: Option<bool>,
    /// Center not contained in footprint bounding box.
    pub shape_flag_not_contained: Option<bool>,
    /// This source is a parent source; we should only be measuring on deblended children in difference imaging.
    pub shape_flag_parent_source: Option<bool>,
    /// A measure of extendedness, computed by comparing an object's moment-based traced radius to the PSF moments. extendedness = 1 implies a high degree of confidence that the source is extended. extendedness = 0 implies a high degree of confidence that the source is point-like.
    pub extendedness: Option<f32>,
    /// Probability (0-1) that the diaSource is astrophysical, derived from a machine learning model.
    pub reliability: Option<f32>,
    /// Version of the reliability model.
    #[serde(rename = "reliabilityVersion")]
    pub reliability_version: Option<String>,
    /// Filter band this source was observed with.
    pub band: Option<Band>,
    /// Source well fit by a dipole.
    #[serde(rename = "isDipole")]
    pub is_dipole: Option<bool>,
    /// General pixel flags failure; set if anything went wrong when setting pixels flags from this footprint's mask. This implies that some pixelFlags for this source may be incorrectly set to False.
    #[serde(rename = "pixelFlags")]
    pub pixel_flags: Option<bool>,
    /// Bad pixel in the DiaSource footprint.
    #[serde(rename = "pixelFlags_bad")]
    pub pixel_flags_bad: Option<bool>,
    /// Cosmic ray in the DiaSource footprint.
    #[serde(rename = "pixelFlags_cr")]
    pub pixel_flags_cr: Option<bool>,
    /// Cosmic ray in the 3x3 region around the centroid.
    #[serde(rename = "pixelFlags_crCenter")]
    pub pixel_flags_cr_center: Option<bool>,
    /// Some of the source footprint is outside usable exposure region (masked EDGE or centroid off image).
    #[serde(rename = "pixelFlags_edge")]
    pub pixel_flags_edge: Option<bool>,
    /// NO_DATA pixel in the source footprint.
    #[serde(rename = "pixelFlags_nodata")]
    pub pixel_flags_nodata: Option<bool>,
    /// NO_DATA pixel in the 3x3 region around the centroid.
    #[serde(rename = "pixelFlags_nodataCenter")]
    pub pixel_flags_nodata_center: Option<bool>,
    /// Interpolated pixel in the DiaSource footprint.
    #[serde(rename = "pixelFlags_interpolated")]
    pub pixel_flags_interpolated: Option<bool>,
    /// Interpolated pixel in the 3x3 region around the centroid.
    #[serde(rename = "pixelFlags_interpolatedCenter")]
    pub pixel_flags_interpolated_center: Option<bool>,
    /// DiaSource center is off image.
    #[serde(rename = "pixelFlags_offimage")]
    pub pixel_flags_offimage: Option<bool>,
    /// Saturated pixel in the DiaSource footprint.
    #[serde(rename = "pixelFlags_saturated")]
    pub pixel_flags_saturated: Option<bool>,
    /// Saturated pixel in the 3x3 region around the centroid.
    #[serde(rename = "pixelFlags_saturatedCenter")]
    pub pixel_flags_saturated_center: Option<bool>,
    /// The diaSource footprint includes pixels on a predicted diffraction spike of a bright star.
    #[serde(rename = "pixelFlags_spike")]
    pub pixel_flags_spike: Option<bool>,
    /// DiaSource's footprint includes pixels masked as SUSPECT that are approaching the saturation threshold.
    #[serde(rename = "pixelFlags_suspect")]
    pub pixel_flags_suspect: Option<bool>,
    /// The 3x3 region around the centroid of the DiaSource includes pixels masked as SUSPECT that are approaching the saturation threshold
    #[serde(rename = "pixelFlags_suspectCenter")]
    pub pixel_flags_suspect_center: Option<bool>,
    /// Streak in the DiaSource footprint.
    #[serde(rename = "pixelFlags_streak")]
    pub pixel_flags_streak: Option<bool>,
    /// Streak in the 3x3 region around the centroid.
    #[serde(rename = "pixelFlags_streakCenter")]
    pub pixel_flags_streak_center: Option<bool>,
    /// A pixel in the diaSource footprint contains at least one pixel modified by injecting fake sources.
    #[serde(rename = "pixelFlags_injected")]
    pub pixel_flags_injected: Option<bool>,
    /// A pixel in the 3x3 region around the centroid contains at least one pixel modified by injecting fake sources.
    #[serde(rename = "pixelFlags_injectedCenter")]
    pub pixel_flags_injected_center: Option<bool>,
    /// A pixel in the diaSource footprint contains at least one pixel modified by injecting fake sources into the template.
    #[serde(rename = "pixelFlags_injected_template")]
    pub pixel_flags_injected_template: Option<bool>,
    /// A pixel in the 3x3 region around the centroid contains at least one pixel modified by injecting fake sources into the template.
    #[serde(rename = "pixelFlags_injected_templateCenter")]
    pub pixel_flags_injected_template_center: Option<bool>,
    /// This flag is set if the source is likely part of a glint trail from an artifical satellite.
    pub glint_trail: Option<bool>,
    /// Weighted mean of the mid-exposure times of the template input images that cover the diaSource centroid, expressed as Modified Julian Date, International Atomic Time. Each input is weighted by its share of the template there, estimated from the coadd weights [d].
    #[serde(rename = "templateMjdMean")]
    pub template_mjd_mean: Option<f64>,
    /// Earliest mid-exposure time of the template input images that cover the diaSource centroid, expressed as Modified Julian Date, International Atomic Time [d].
    #[serde(rename = "templateMjdMin")]
    pub template_mjd_min: Option<f64>,
    /// Latest mid-exposure time of the template input images that cover the diaSource centroid, expressed as Modified Julian Date, International Atomic Time [d].
    #[serde(rename = "templateMjdMax")]
    pub template_mjd_max: Option<f64>,
    /// Name of the instrument whose observations were coadded to make the template, or UNKNOWN if it is not known.
    #[serde(rename = "templateInstrument")]
    #[serde_as(deserialize_as = "FlexibleOption")]
    pub template_instrument: Option<String>,
    /// Version of the template. It is 1 if the template is from a different instrument than the diaSource, and 0 otherwise.
    #[serde(rename = "templateVersion")]
    #[serde_as(deserialize_as = "FlexibleOption")]
    pub template_version: Option<i32>,
    /// Set if the template instrument is known and differs from the instrument that observed the diaSource.
    #[serde(rename = "mixedInstruments")]
    #[serde_as(deserialize_as = "FlexibleOption")]
    pub mixed_instruments: Option<bool>,
}

#[serde_as]
#[skip_serializing_none]
#[serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, ToSchema)]
pub struct LsstCandidate {
    #[serde(flatten)]
    pub dia_source: DiaSource,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub jd: f64,
    pub magpsf: f32,
    pub sigmapsf: f32,
    pub snr_psf: Option<f32>,
    pub chipsf: Option<f32>,
    pub diffmaglim: f32,
    pub isdiffpos: bool,
    pub magap: f32,
    pub sigmagap: f32,
    pub snr_ap: Option<f32>,
    pub jdstarthist: Option<f64>,
    pub ndethist: Option<i32>,
    pub observation_reason: Option<String>,
    pub target_name: Option<String>,
}

impl LsstCandidate {
    pub(crate) fn new(
        dia_source: DiaSource,
        dia_object: Option<DiaObject>,
        observation_reason: Option<String>,
        target_name: Option<String>,
    ) -> Result<Self, AlertError> {
        let jd = Epoch::from_mjd_tai(dia_source.midpoint_mjd_tai).to_jde_utc_days();
        let psf_flux = dia_source.psf_flux.ok_or(AlertError::MissingFluxPSF)?;
        let psf_flux_err = dia_source.psf_flux_err.ok_or(AlertError::MissingFluxPSF)?;

        let ap_flux = dia_source.ap_flux.ok_or(AlertError::MissingFluxAperture)?;
        let ap_flux_err = dia_source
            .ap_flux_err
            .ok_or(AlertError::MissingFluxAperture)?;

        // instead of converting all the nJy values to Jy, we just add 2.5 * log10(1e9) = 22.5
        // to the zeropoint

        let psf_flux_abs = psf_flux.abs();
        let ap_flux_abs = ap_flux.abs();

        let (magpsf, sigmapsf) = flux2mag(psf_flux_abs, psf_flux_err, LSST_ZP_AB_NJY);
        let diffmaglim = fluxerr2diffmaglim(psf_flux_err, LSST_ZP_AB_NJY);

        // chipsf is the psf_chi2 / psf_ndata, if measured successfully, otherwise None
        let chipsf = match (dia_source.psf_chi2, dia_source.psf_ndata) {
            (Some(chi2), Some(ndata)) if ndata > 0 => Some(chi2 / ndata as f32),
            _ => None,
        };

        let (magap, sigmagap) = flux2mag(ap_flux_abs, ap_flux_err, LSST_ZP_AB_NJY);

        // if dia_object_id is defined, we use the dia_object_id as object_id
        // if dia_object_id is undefined but ss_object_id is defined, use "sso{ss_object_id}" as object_id
        // if none are defined, throw an error
        let object_id = match (
            dia_source.dia_object_id.clone(),
            dia_source.ss_object_id.clone(),
        ) {
            (Some(dia_id), _) => dia_id.to_string(),
            (None, Some(ss_id)) => format!("sso{}", ss_id),
            (None, None) => return Err(AlertError::MissingObjectId),
        };

        let (jdstarthist, ndethist) = match dia_object {
            Some(obj) => {
                let jdstarthist = obj
                    .first_dia_source_mjd_tai
                    .filter(|mjd| *mjd > 0.0)
                    .map(|mjd| Epoch::from_mjd_tai(mjd).to_jde_utc_days());
                (jdstarthist, Some(obj.n_dia_sources))
            }
            None => (None, None),
        };

        Ok(LsstCandidate {
            dia_source,
            object_id,
            jd,
            magpsf,
            sigmapsf,
            snr_psf: Some(psf_flux_abs / psf_flux_err),
            chipsf,
            diffmaglim,
            isdiffpos: psf_flux > 0.0,
            magap,
            sigmagap,
            snr_ap: Some(ap_flux_abs / ap_flux_err),
            jdstarthist,
            ndethist,
            observation_reason,
            target_name,
        })
    }
}

#[serde_as]
#[skip_serializing_none]
#[serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, ToSchema)]
/// LSST difference-image analysis (DIA) candidate representing an astrophysical source
/// detected in a single-epoch difference image. Unlike `LsstCandidate`, this does not
/// include historical information from the associated `DiaObject` (e.g., `jdstarthist`, ndethist`).
pub struct LsstPrvCandidate {
    #[serde(flatten)]
    pub dia_source: DiaSource,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub jd: f64,
    pub magpsf: f32,
    pub sigmapsf: f32,
    pub snr_psf: Option<f32>,
    pub chipsf: Option<f32>,
    pub diffmaglim: f32,
    pub isdiffpos: bool,
    pub magap: f32,
    pub sigmagap: f32,
    pub snr_ap: Option<f32>,
}

impl TryFrom<DiaSource> for LsstPrvCandidate {
    type Error = AlertError;
    fn try_from(dia_source: DiaSource) -> Result<Self, Self::Error> {
        let jd = Epoch::from_mjd_tai(dia_source.midpoint_mjd_tai).to_jde_utc_days();
        let psf_flux = dia_source.psf_flux.ok_or(AlertError::MissingFluxPSF)?;
        let psf_flux_err = dia_source.psf_flux_err.ok_or(AlertError::MissingFluxPSF)?;

        let ap_flux = dia_source.ap_flux.ok_or(AlertError::MissingFluxAperture)?;
        let ap_flux_err = dia_source
            .ap_flux_err
            .ok_or(AlertError::MissingFluxAperture)?;

        // instead of converting all the nJy values to Jy, we just add 2.5 * log10(1e9) = 22.5
        // to the zeropoint

        let psf_flux_abs = psf_flux.abs();
        let ap_flux_abs = ap_flux.abs();

        let (magpsf, sigmapsf) = flux2mag(psf_flux_abs, psf_flux_err, LSST_ZP_AB_NJY);
        let diffmaglim = fluxerr2diffmaglim(psf_flux_err, LSST_ZP_AB_NJY);

        // chipsf is the psf_chi2 / psf_ndata, if measured successfully, otherwise None
        let chipsf = match (dia_source.psf_chi2, dia_source.psf_ndata) {
            (Some(chi2), Some(ndata)) if ndata > 0 => Some(chi2 / ndata as f32),
            _ => None,
        };

        let (magap, sigmagap) = flux2mag(ap_flux_abs, ap_flux_err, LSST_ZP_AB_NJY);

        // if dia_object_id is defined, we use the dia_object_id as object_id
        // if dia_object_id is undefined but ss_object_id is defined, use "sso{ss_object_id}" as object_id
        // if none are defined, throw an error
        let object_id = match (
            dia_source.dia_object_id.clone(),
            dia_source.ss_object_id.clone(),
        ) {
            (Some(dia_id), _) => dia_id.to_string(),
            (None, Some(ss_id)) => format!("sso{}", ss_id),
            (None, None) => return Err(AlertError::MissingObjectId),
        };

        Ok(LsstPrvCandidate {
            dia_source,
            object_id,
            jd,
            magpsf,
            sigmapsf,
            snr_psf: Some(psf_flux_abs / psf_flux_err),
            chipsf,
            diffmaglim,
            isdiffpos: psf_flux > 0.0,
            magap,
            sigmagap,
            snr_ap: Some(ap_flux_abs / ap_flux_err),
        })
    }
}

impl TryFrom<LsstCandidate> for LsstPrvCandidate {
    type Error = AlertError;
    fn try_from(candidate: LsstCandidate) -> Result<Self, Self::Error> {
        Ok(LsstPrvCandidate {
            dia_source: candidate.dia_source,
            object_id: candidate.object_id,
            jd: candidate.jd,
            magpsf: candidate.magpsf,
            sigmapsf: candidate.sigmapsf,
            snr_psf: candidate.snr_psf,
            chipsf: candidate.chipsf,
            diffmaglim: candidate.diffmaglim,
            isdiffpos: candidate.isdiffpos,
            magap: candidate.magap,
            sigmagap: candidate.sigmagap,
            snr_ap: candidate.snr_ap,
        })
    }
}

impl TimeSeries for LsstPrvCandidate {
    fn time(&self) -> f64 {
        self.jd
    }
}

#[serde_as]
#[skip_serializing_none]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, ToSchema)]
/// LSST difference-image analysis (DIA) object representing an astrophysical source
/// aggregated from multiple `DiaSource` detections.
///
/// A `DiaObject` captures the object-level state (position, variability, and other
/// summary properties) inferred from the time series of associated `DiaSource`
/// measurements, where each `DiaSource` corresponds to a single-epoch detection
/// in a difference image.
pub struct DiaObject {
    /// Unique identifier of this DiaObject.
    #[serde(rename = "diaObjectId")]
    pub dia_object_id: i64,
    /// Processing time when validity of this diaObject starts, expressed as Modified Julian Date, International Atomic Time.
    #[serde(rename = "validityStartMjdTai")]
    pub validity_start_mjd_tai: f64,
    /// Right ascension coordinate of the position of the object [deg].
    pub ra: f64,
    /// Angular error of Right Ascension (dRA*cos(Dec)) [deg].
    #[serde(rename = "raErr")]
    pub ra_err: Option<f32>,
    /// Declination coordinate of the position of the object [deg].
    pub dec: f64,
    /// Angular error of dec [deg].
    #[serde(rename = "decErr")]
    pub dec_err: Option<f32>,
    /// Weighted mean point-source model magnitude for u filter [nJy].
    #[serde(rename = "u_psfFluxMean")]
    pub u_psf_flux_mean: Option<f32>,
    /// Standard error of u_psfFluxMean [nJy].
    #[serde(rename = "u_psfFluxMeanErr")]
    pub u_psf_flux_mean_err: Option<f32>,
    /// Chi^2 statistic for the scatter of u_psfFlux around u_psfFluxMean.
    #[serde(rename = "u_psfFluxChi2")]
    pub u_psf_flux_chi2: Option<f32>,
    /// The number of u-band data points.
    #[serde(rename = "u_psfFluxNdata")]
    #[serde_as(deserialize_as = "FlexibleOption")]
    pub u_psf_flux_ndata: Option<i32>,
    /// Weighted mean forced photometry flux for u filter [nJy].
    #[serde(rename = "u_fpFluxMean")]
    pub u_fp_flux_mean: Option<f32>,
    /// Standard error of u_fpFluxMean [nJy].
    #[serde(rename = "u_fpFluxMeanErr")]
    pub u_fp_flux_mean_err: Option<f32>,
    /// Weighted mean point-source model magnitude for g filter [nJy].
    #[serde(rename = "g_psfFluxMean")]
    pub g_psf_flux_mean: Option<f32>,
    /// Standard error of g_psfFluxMean [nJy].
    #[serde(rename = "g_psfFluxMeanErr")]
    pub g_psf_flux_mean_err: Option<f32>,
    /// Chi^2 statistic for the scatter of g_psfFlux around g_psfFluxMean.
    #[serde(rename = "g_psfFluxChi2")]
    pub g_psf_flux_chi2: Option<f32>,
    /// The number of g-band data points.
    #[serde(rename = "g_psfFluxNdata")]
    #[serde_as(deserialize_as = "FlexibleOption")]
    pub g_psf_flux_ndata: Option<i32>,
    /// Weighted mean forced photometry flux for g filter [nJy].
    #[serde(rename = "g_fpFluxMean")]
    pub g_fp_flux_mean: Option<f32>,
    /// Standard error of g_fpFluxMean [nJy].
    #[serde(rename = "g_fpFluxMeanErr")]
    pub g_fp_flux_mean_err: Option<f32>,
    /// Weighted mean point-source model magnitude for r filter [nJy].
    #[serde(rename = "r_psfFluxMean")]
    pub r_psf_flux_mean: Option<f32>,
    /// Standard error of r_psfFluxMean [nJy].
    #[serde(rename = "r_psfFluxMeanErr")]
    pub r_psf_flux_mean_err: Option<f32>,
    /// Chi^2 statistic for the scatter of r_psfFlux around r_psfFluxMean.
    #[serde(rename = "r_psfFluxChi2")]
    pub r_psf_flux_chi2: Option<f32>,
    /// The number of r-band data points.
    #[serde(rename = "r_psfFluxNdata")]
    #[serde_as(deserialize_as = "FlexibleOption")]
    pub r_psf_flux_ndata: Option<i32>,
    /// Weighted mean forced photometry flux for r filter [nJy].
    #[serde(rename = "r_fpFluxMean")]
    pub r_fp_flux_mean: Option<f32>,
    /// Standard error of r_fpFluxMean [nJy].
    #[serde(rename = "r_fpFluxMeanErr")]
    pub r_fp_flux_mean_err: Option<f32>,
    /// Weighted mean point-source model magnitude for i filter [nJy].
    #[serde(rename = "i_psfFluxMean")]
    pub i_psf_flux_mean: Option<f32>,
    /// Standard error of i_psfFluxMean [nJy].
    #[serde(rename = "i_psfFluxMeanErr")]
    pub i_psf_flux_mean_err: Option<f32>,
    /// Chi^2 statistic for the scatter of i_psfFlux around i_psfFluxMean.
    #[serde(rename = "i_psfFluxChi2")]
    pub i_psf_flux_chi2: Option<f32>,
    /// The number of i-band data points.
    #[serde(rename = "i_psfFluxNdata")]
    #[serde_as(deserialize_as = "FlexibleOption")]
    pub i_psf_flux_ndata: Option<i32>,
    /// Weighted mean forced photometry flux for i filter [nJy].
    #[serde(rename = "i_fpFluxMean")]
    pub i_fp_flux_mean: Option<f32>,
    /// Standard error of i_fpFluxMean [nJy].
    #[serde(rename = "i_fpFluxMeanErr")]
    pub i_fp_flux_mean_err: Option<f32>,
    /// Weighted mean point-source model magnitude for z filter [nJy].
    #[serde(rename = "z_psfFluxMean")]
    pub z_psf_flux_mean: Option<f32>,
    /// Standard error of z_psfFluxMean [nJy].
    #[serde(rename = "z_psfFluxMeanErr")]
    pub z_psf_flux_mean_err: Option<f32>,
    /// Chi^2 statistic for the scatter of z_psfFlux around z_psfFluxMean.
    #[serde(rename = "z_psfFluxChi2")]
    pub z_psf_flux_chi2: Option<f32>,
    /// The number of z-band data points.
    #[serde(rename = "z_psfFluxNdata")]
    #[serde_as(deserialize_as = "FlexibleOption")]
    pub z_psf_flux_ndata: Option<i32>,
    /// Weighted mean forced photometry flux for z filter [nJy].
    #[serde(rename = "z_fpFluxMean")]
    pub z_fp_flux_mean: Option<f32>,
    /// Standard error of z_fpFluxMean [nJy].
    #[serde(rename = "z_fpFluxMeanErr")]
    pub z_fp_flux_mean_err: Option<f32>,
    /// Weighted mean point-source model magnitude for y filter [nJy].
    #[serde(rename = "y_psfFluxMean")]
    pub y_psf_flux_mean: Option<f32>,
    /// Standard error of y_psfFluxMean [nJy].
    #[serde(rename = "y_psfFluxMeanErr")]
    pub y_psf_flux_mean_err: Option<f32>,
    /// Chi^2 statistic for the scatter of y_psfFlux around y_psfFluxMean.
    #[serde(rename = "y_psfFluxChi2")]
    pub y_psf_flux_chi2: Option<f32>,
    /// The number of y-band data points.
    #[serde(rename = "y_psfFluxNdata")]
    #[serde_as(deserialize_as = "FlexibleOption")]
    pub y_psf_flux_ndata: Option<i32>,
    /// Weighted mean forced photometry flux for y filter [nJy].
    #[serde(rename = "y_fpFluxMean")]
    pub y_fp_flux_mean: Option<f32>,
    /// Standard error of y_fpFluxMean [nJy].
    #[serde(rename = "y_fpFluxMeanErr")]
    pub y_fp_flux_mean_err: Option<f32>,
    /// Mean of the u band flux errors [nJy].
    #[serde(rename = "u_psfFluxErrMean")]
    pub u_psf_flux_err_mean: Option<f32>,
    /// Mean of the g band flux errors [nJy].
    #[serde(rename = "g_psfFluxErrMean")]
    pub g_psf_flux_err_mean: Option<f32>,
    /// Mean of the r band flux errors [nJy].
    #[serde(rename = "r_psfFluxErrMean")]
    pub r_psf_flux_err_mean: Option<f32>,
    /// Mean of the i band flux errors [nJy].
    #[serde(rename = "i_psfFluxErrMean")]
    pub i_psf_flux_err_mean: Option<f32>,
    /// Mean of the z band flux errors [nJy].
    #[serde(rename = "z_psfFluxErrMean")]
    pub z_psf_flux_err_mean: Option<f32>,
    /// Mean of the y band flux errors [nJy].
    #[serde(rename = "y_psfFluxErrMean")]
    pub y_psf_flux_err_mean: Option<f32>,
    /// Weighted mean forced photometry flux for u filter [nJy].
    #[serde(rename = "u_scienceFluxMean")]
    pub u_science_flux_mean: Option<f32>,
    /// Standard error of u_scienceFluxMean [nJy].
    #[serde(rename = "u_scienceFluxMeanErr")]
    pub u_science_flux_mean_err: Option<f32>,
    /// Weighted mean forced photometry flux for g filter [nJy].
    #[serde(rename = "g_scienceFluxMean")]
    pub g_science_flux_mean: Option<f32>,
    /// Standard error of g_scienceFluxMean [nJy].
    #[serde(rename = "g_scienceFluxMeanErr")]
    pub g_science_flux_mean_err: Option<f32>,
    /// Weighted mean forced photometry flux for r filter [nJy].
    #[serde(rename = "r_scienceFluxMean")]
    pub r_science_flux_mean: Option<f32>,
    /// Standard error of r_scienceFluxMean [nJy].
    #[serde(rename = "r_scienceFluxMeanErr")]
    pub r_science_flux_mean_err: Option<f32>,
    /// Weighted mean forced photometry flux for i filter [nJy].
    #[serde(rename = "i_scienceFluxMean")]
    pub i_science_flux_mean: Option<f32>,
    /// Standard error of i_scienceFluxMean [nJy].
    #[serde(rename = "i_scienceFluxMeanErr")]
    pub i_science_flux_mean_err: Option<f32>,
    /// Weighted mean forced photometry flux for z filter [nJy].
    #[serde(rename = "z_scienceFluxMean")]
    pub z_science_flux_mean: Option<f32>,
    /// Standard error of z_scienceFluxMean [nJy].
    #[serde(rename = "z_scienceFluxMeanErr")]
    pub z_science_flux_mean_err: Option<f32>,
    /// Weighted mean forced photometry flux for y filter [nJy].
    #[serde(rename = "y_scienceFluxMean")]
    pub y_science_flux_mean: Option<f32>,
    /// Standard error of y_scienceFluxMean [nJy].
    #[serde(rename = "y_scienceFluxMeanErr")]
    pub y_science_flux_mean_err: Option<f32>,
    /// Time of the first diaSource, expressed as Modified Julian Date, International Atomic Time.
    #[serde(rename = "firstDiaSourceMjdTai")]
    pub first_dia_source_mjd_tai: Option<f64>,
    /// Time of the most recent non-forced DIASource for this object, expressed as Modified Julian Date, International Atomic Time.
    #[serde(rename = "lastDiaSourceMjdTai")]
    pub last_dia_source_mjd_tai: Option<f64>,
    /// Number of DiaSources associated with this DiaObject within the last 12 months.
    #[serde(rename = "nDiaSources")]
    pub n_dia_sources: i32,
}

#[serde_as]
#[skip_serializing_none]
#[serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, Default, ToSchema)]
#[serde(default)]
pub struct DiaForcedSource {
    /// Unique id.
    #[serde(rename = "diaForcedSourceId")]
    pub dia_forced_source_id: i64,
    /// Id of the DiaObject that this DiaForcedSource was associated with.
    #[serde(rename = "diaObjectId")]
    pub dia_object_id: i64,
    /// Right ascension coordinate of the position of the DiaObject [deg].
    pub ra: f64,
    /// Declination coordinate of the position of the DiaObject [deg].
    pub dec: f64,
    /// Id of the visit where this forcedSource was measured.
    pub visit: i64,
    /// Id of the detector where this forcedSource was measured. Datatype short instead of byte because of DB concerns about unsigned bytes.
    pub detector: i32,
    /// Point Source model flux [nJy].
    #[serde(rename = "psfFlux")]
    pub psf_flux: Option<f32>,
    /// Uncertainty of psfFlux [nJy].
    #[serde(rename = "psfFluxErr")]
    pub psf_flux_err: Option<f32>,
    /// Effective mid-visit time for this diaForcedSource, expressed as Modified Julian Date, International Atomic Time [d].
    #[serde(rename = "midpointMjdTai")]
    pub midpoint_mjd_tai: f64,
    /// Forced photometry flux for a point source model measured on the visit image centered at the DiaObject position [nJy].
    #[serde(rename = "scienceFlux")]
    pub science_flux: Option<f32>,
    /// Uncertainty of scienceFlux [nJy].
    #[serde(rename = "scienceFluxErr")]
    pub science_flux_err: Option<f32>,
    /// Filter band this source was observed with.
    pub band: Option<Band>,
}

#[serde_as]
#[skip_serializing_none]
#[serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, ToSchema)]
pub struct LsstForcedPhot {
    #[serde(flatten)]
    pub dia_forced_source: DiaForcedSource,
    pub jd: f64,
    pub magpsf: Option<f32>,
    pub sigmapsf: Option<f32>,
    pub diffmaglim: f32,
    pub isdiffpos: Option<bool>,
    pub snr_psf: Option<f32>,
}

impl TryFrom<DiaForcedSource> for LsstForcedPhot {
    type Error = AlertError;
    fn try_from(dia_forced_source: DiaForcedSource) -> Result<Self, Self::Error> {
        let jd = Epoch::from_mjd_tai(dia_forced_source.midpoint_mjd_tai).to_jde_utc_days();
        let psf_flux_err = dia_forced_source
            .psf_flux_err
            .ok_or(AlertError::MissingFluxPSF)?;

        // for now, we only consider positive detections (flux positive) as detections
        // may revisit this later
        let (magpsf, sigmapsf, isdiffpos, snr_psf) = match dia_forced_source.psf_flux {
            Some(psf_flux) => {
                let psf_flux_abs = psf_flux.abs();
                let snr_psf = psf_flux_abs / psf_flux_err;
                if snr_psf > SNT {
                    let (magpsf, sigmapsf) = flux2mag(psf_flux_abs, psf_flux_err, LSST_ZP_AB_NJY);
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
            _ => (None, None, None, None),
        };

        let diffmaglim = fluxerr2diffmaglim(psf_flux_err, LSST_ZP_AB_NJY);

        Ok(LsstForcedPhot {
            dia_forced_source,
            jd,
            magpsf,
            sigmapsf,
            diffmaglim,
            isdiffpos,
            snr_psf,
        })
    }
}

impl TimeSeries for LsstForcedPhot {
    fn time(&self) -> f64 {
        self.jd
    }
}

/// Rubin's per-detection Solar System ephemeris and designation record (`ssSource`), present
/// only when a diaSource was linked to a known Solar System object (ssObject) instead of a
/// diaObject. `mpc_orbits` (the orbital elements record) is intentionally not parsed here yet.
#[serde_as]
#[skip_serializing_none]
#[serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, Default, ToSchema)]
#[serde(default)]
pub struct SsSource {
    /// Unique identifier of the observation (matching DiaSource.diaSourceId).
    #[serde(rename = "diaSourceId")]
    pub dia_source_id: i64,
    /// Unique LSST identifier of the Solar System object.
    #[serde(rename = "ssObjectId")]
    pub ss_object_id: i64,
    /// The unpacked primary provisional designation for this object.
    pub designation: Option<String>,
    /// Ecliptic longitude, converted from the observed coordinates.
    #[serde(rename = "eclLambda")]
    pub ecl_lambda: f64,
    /// Ecliptic latitude, converted from the observed coordinates.
    #[serde(rename = "eclBeta")]
    pub ecl_beta: f64,
    /// Galactic longitude, converted from the observed coordinates.
    #[serde(rename = "galLon")]
    pub gal_lon: f64,
    /// Galactic latitude, converted from the observed coordinates.
    #[serde(rename = "galLat")]
    pub gal_lat: f64,
    /// Solar elongation of the object at the time of observation.
    pub elongation: Option<f32>,
    /// Phase angle between the Sun, object, and observer.
    #[serde(rename = "phaseAngle")]
    pub phase_angle: Option<f32>,
    /// Topocentric distance (delta) at light-emission time.
    #[serde(rename = "topoRange")]
    pub topo_range: Option<f32>,
    /// Topocentric radial (line-of-sight) velocity (deldot); positive values indicate motion away from the observer.
    #[serde(rename = "topoRangeRate")]
    pub topo_range_rate: Option<f32>,
    /// Heliocentric distance (r) at light-emission time.
    #[serde(rename = "helioRange")]
    pub helio_range: Option<f32>,
    /// Heliocentric radial velocity (rdot); positive values indicate motion away from the Sun.
    #[serde(rename = "helioRangeRate")]
    pub helio_range_rate: Option<f32>,
    /// Predicted ICRS right ascension from the orbit in mpc_orbits.
    #[serde(rename = "ephRa")]
    pub eph_ra: Option<f64>,
    /// Predicted ICRS declination from the orbit in mpc_orbits.
    #[serde(rename = "ephDec")]
    pub eph_dec: Option<f64>,
    /// Predicted magnitude in V band, computed from mpc_orbits data including the mpc_orbits-provided (H, G) estimates
    #[serde(rename = "ephVmag")]
    pub eph_vmag: Option<f32>,
    /// Total predicted on-sky angular rate of motion.
    #[serde(rename = "ephRate")]
    pub eph_rate: Option<f32>,
    /// Predicted on-sky angular rate in the R.A. direction (includes the cos(dec) factor).
    #[serde(rename = "ephRateRa")]
    pub eph_rate_ra: Option<f32>,
    /// Predicted on-sky angular rate in the declination direction.
    #[serde(rename = "ephRateDec")]
    pub eph_rate_dec: Option<f32>,
    /// Total observed versus predicted angular separation on the sky.
    #[serde(rename = "ephOffset")]
    pub eph_offset: Option<f32>,
    /// Offset between observed and predicted position in the R.A. direction (includes cos(dec) term).
    #[serde(rename = "ephOffsetRa")]
    pub eph_offset_ra: Option<f64>,
    /// Offset between observed and predicted position in declination.
    #[serde(rename = "ephOffsetDec")]
    pub eph_offset_dec: Option<f64>,
    /// Offset between observed and predicted position in the along-track direction on the sky.
    #[serde(rename = "ephOffsetAlongTrack")]
    pub eph_offset_along_track: Option<f32>,
    /// Offset between observed and predicted position in the cross-track direction on the sky.
    #[serde(rename = "ephOffsetCrossTrack")]
    pub eph_offset_cross_track: Option<f32>,
    /// Cartesian heliocentric X coordinate at light-emission time (ICRS).
    pub helio_x: Option<f32>,
    /// Cartesian heliocentric Y coordinate at light-emission time (ICRS).
    pub helio_y: Option<f32>,
    /// Cartesian heliocentric Z coordinate at light-emission time (ICRS).
    pub helio_z: Option<f32>,
    /// Cartesian heliocentric X velocity at light-emission time (ICRS).
    pub helio_vx: Option<f32>,
    /// Cartesian heliocentric Y velocity at light-emission time (ICRS).
    pub helio_vy: Option<f32>,
    /// Cartesian heliocentric Z velocity at light-emission time (ICRS).
    pub helio_vz: Option<f32>,
    /// The magnitude of the heliocentric velocity vector, sqrt(vx*vx + vy*vy + vz*vz).
    pub helio_vtot: Option<f32>,
    /// Cartesian topocentric X coordinate at light-emission time (ICRS).
    pub topo_x: Option<f32>,
    /// Cartesian topocentric Y coordinate at light-emission time (ICRS).
    pub topo_y: Option<f32>,
    /// Cartesian topocentric Z coordinate at light-emission time (ICRS).
    pub topo_z: Option<f32>,
    /// Cartesian topocentric X velocity at light-emission time (ICRS).
    pub topo_vx: Option<f32>,
    /// Cartesian topocentric Y velocity at light-emission time (ICRS).
    pub topo_vy: Option<f32>,
    /// Cartesian topocentric Z velocity at light-emission time (ICRS).
    pub topo_vz: Option<f32>,
    /// The magnitude of the topocentric velocity vector, sqrt(vx*vx + vy*vy + vz*vz).
    pub topo_vtot: Option<f32>,
    /// The rank of the diaSourceId-identified source in terms of its closeness to the predicted SSO position. If diaSourceId is the nearest DiaSource to this SSO prediction, diaSourceDistanceRank=1 would be set. If it is the second nearest, it would be 2, etc.
    #[serde(rename = "diaDistanceRank")]
    pub dia_distance_rank: Option<i32>,
}

/// Rubin Avro alert schema v11.2 (minus the `mpc_orbits` orbital-elements record, which we do
/// not use here yet)
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize)]
pub struct LsstRawAvroAlert {
    #[serde(rename(deserialize = "diaSourceId"))]
    pub candid: i64,
    pub observation_reason: Option<String>,
    pub target_name: Option<String>,
    #[serde(rename(deserialize = "diaSource"))]
    pub dia_source: DiaSource,
    #[serde(rename = "prvDiaSources")]
    #[serde(deserialize_with = "deserialize_prv_candidates")]
    pub prv_candidates: Option<Vec<LsstPrvCandidate>>,
    #[serde(rename = "prvDiaForcedSources")]
    #[serde(deserialize_with = "deserialize_prv_forced_sources")]
    pub fp_hists: Option<Vec<LsstForcedPhot>>,
    #[serde(rename = "diaObject")]
    pub dia_object: Option<DiaObject>,
    #[serde(rename = "ssSource")]
    pub ss_source: Option<SsSource>,
    #[serde(rename = "cutoutDifference")]
    #[serde(deserialize_with = "deserialize_cutout")]
    pub cutout_difference: Vec<u8>,
    #[serde(rename = "cutoutScience")]
    #[serde(deserialize_with = "deserialize_cutout")]
    pub cutout_science: Vec<u8>,
    #[serde(rename = "cutoutTemplate")]
    #[serde(deserialize_with = "deserialize_cutout")]
    pub cutout_template: Vec<u8>,
}

fn deserialize_optional_id<'de, D>(deserializer: D) -> Result<Option<i64>, D::Error>
where
    D: Deserializer<'de>,
{
    match <Option<i64> as Deserialize>::deserialize(deserializer)? {
        Some(0) | None => Ok(None),
        Some(i) => Ok(Some(i)),
    }
}

pub fn deserialize_cutout<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
where
    D: Deserializer<'de>,
{
    let cutout: Option<Vec<u8>> = apache_avro::serde_avro_bytes_opt::deserialize(deserializer)?;
    // if cutout is None, return an error
    match cutout {
        None => Err(serde::de::Error::custom("Missing cutout data")),
        Some(cutout) => Ok(cutout),
    }
}

fn deserialize_prv_candidates<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<LsstPrvCandidate>>, D::Error>
where
    D: Deserializer<'de>,
{
    let dia_sources = <Vec<DiaSource> as Deserialize>::deserialize(deserializer)?;
    let candidates = dia_sources
        .into_iter()
        .filter(|dia_source| dia_source.psf_flux.is_none_or(f32::is_finite))
        .map(LsstPrvCandidate::try_from)
        .collect::<Result<Vec<LsstPrvCandidate>, AlertError>>()
        .map_err(serde::de::Error::custom)?;
    Ok(Some(candidates))
}

fn deserialize_prv_forced_sources<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<LsstForcedPhot>>, D::Error>
where
    D: Deserializer<'de>,
{
    let dia_forced_sources = <Vec<DiaForcedSource> as Deserialize>::deserialize(deserializer)?;
    let forced_phots = dia_forced_sources
        .into_iter()
        .map(LsstForcedPhot::try_from)
        .collect::<Result<Vec<LsstForcedPhot>, AlertError>>()
        .map_err(serde::de::Error::custom)?;
    Ok(Some(forced_phots))
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize, ToSchema, Default)]
pub struct LsstAliases {
    #[serde(rename = "ZTF", default)]
    pub ztf: Vec<String>,
    #[serde(rename = "DECAM", default)]
    pub decam: Vec<String>,
    #[serde(rename = "WINTER", default)]
    pub winter: Vec<String>,
    #[serde(rename = "ASKAP", default)]
    pub askap: Vec<String>,
    #[serde(rename = "ROMAN", default)]
    pub roman: Vec<String>,
}

#[skip_serializing_none]
#[derive(Debug, Deserialize, Serialize)]
pub struct LsstObject {
    #[serde(rename = "_id")]
    pub object_id: String,
    pub prv_candidates: Vec<LsstPrvCandidate>,
    pub fp_hists: Vec<LsstForcedPhot>,
    pub is_sso: bool,
    /// The MPC provisional/permanent designation for this Solar System object, if any.
    /// Persists regardless of whether a ZTF cross-match is ever found.
    pub designation: Option<String>,
    pub cross_matches: Option<HashMap<String, Vec<Document>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_galaxy: Option<HostGalaxyAssociation>,
    pub aliases: Option<LsstAliases>,
    pub coordinates: Coordinates,
    pub created_at: f64,
    pub updated_at: f64,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct LsstAlert {
    #[serde(rename = "_id")]
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    #[serde(rename = "ssObjectId")]
    pub ss_object_id: Option<String>,
    pub ss_source: Option<SsSource>,
    pub candidate: LsstCandidate,
    pub coordinates: Coordinates,
    pub created_at: f64,
    pub updated_at: f64,
}

#[skip_serializing_none]
#[derive(Deserialize, Serialize)]
struct AlertAuxForUpdate {
    #[serde(default)]
    pub prv_candidates: Vec<LightcurveJdOnly>,
    #[serde(default)]
    pub fp_hists: Vec<LightcurveJdOnly>,
    pub version: Option<i32>,
}

fn detection_history(
    prv_candidates: &[LsstPrvCandidate],
    existing_aux: Option<&AlertAuxForUpdate>,
    jd: f64,
) -> (Option<f64>, i32) {
    let stored = existing_aux
        .into_iter()
        .flat_map(|aux| aux.prv_candidates.iter().map(|pc| pc.jd));
    let mut jds: Vec<f64> = prv_candidates
        .iter()
        .map(|pc| pc.jd)
        .chain(stored)
        .filter(|pc_jd| pc_jd.is_finite() && *pc_jd <= jd)
        .collect();
    jds.sort_by(f64::total_cmp);
    jds.dedup();
    (jds.first().copied(), jds.len() as i32)
}

pub struct LsstAlertWorker {
    schema_registry: SchemaRegistry,
    xmatch_configs: Vec<conf::CatalogXmatchConfig>,
    host_galaxy_config: HostGalaxyConfig,
    db: mongodb::Database,
    alert_collection: mongodb::Collection<LsstAlert>,
    alert_aux_collection: mongodb::Collection<LsstObject>,
    alert_cutout_storage: CutoutStorage,
    alert_aux_collection_update: mongodb::Collection<AlertAuxForUpdate>,
    ztf_alert_aux_collection: mongodb::Collection<Document>,
    decam_alert_aux_collection: mongodb::Collection<Document>,
    winter_alert_aux_collection: mongodb::Collection<Document>,
    askap_alert_aux_collection: mongodb::Collection<Document>,
    roman_alert_aux_collection: mongodb::Collection<Document>,
}

impl LsstAlertWorker {
    #[instrument(skip(self), err)]
    async fn get_survey_matches(&self, ra: f64, dec: f64) -> Result<LsstAliases, AlertError> {
        let (ztf, decam, winter, askap, roman) = tokio::try_join!(
            self.get_matches(
                ra,
                dec,
                ztf::ZTF_DEC_RANGE,
                LSST_ZTF_XMATCH_RADIUS,
                &self.ztf_alert_aux_collection,
            ),
            self.get_matches(
                ra,
                dec,
                decam::DECAM_DEC_RANGE,
                LSST_DECAM_XMATCH_RADIUS,
                &self.decam_alert_aux_collection,
            ),
            self.get_matches(
                ra,
                dec,
                winter::WINTER_DEC_RANGE,
                LSST_WINTER_XMATCH_RADIUS,
                &self.winter_alert_aux_collection,
            ),
            self.get_matches(
                ra,
                dec,
                askap::ASKAP_DEC_RANGE,
                LSST_ASKAP_XMATCH_RADIUS,
                &self.askap_alert_aux_collection,
            ),
            self.get_matches(
                ra,
                dec,
                roman::ROMAN_DEC_RANGE,
                LSST_ROMAN_XMATCH_RADIUS,
                &self.roman_alert_aux_collection,
            ),
        )?;
        Ok(LsstAliases {
            ztf,
            decam,
            winter,
            askap,
            roman,
        })
    }

    async fn link_lsst_counterparts(
        &self,
        object_id: &str,
        aliases: &LsstAliases,
    ) -> Result<(), AlertError> {
        self.link_counterparts(
            object_id,
            &Survey::Lsst,
            [
                (
                    aliases.ztf.as_slice(),
                    &self.ztf_alert_aux_collection,
                    Survey::Ztf,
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
            .projection(doc! { "prv_candidates.jd": 1, "fp_hists.jd": 1, "version": 1 })
            .await
            .inspect_err(as_error!())?;
        Ok(result)
    }

    /// Designation is sticky: once an MPC association has been made for an object, a later
    /// alert with no designation is never allowed to clear it (that alert may simply lack the
    /// association for unrelated reasons, e.g. a transient gap in Rubin's own pipeline). Only a
    /// `Some` designation is ever written here.
    #[instrument(skip(self, prv_candidates, fp_hists, survey_matches), err)]
    async fn update_aux_fallback(
        &mut self,
        object_id: &str,
        prv_candidates: &Vec<LsstPrvCandidate>,
        fp_hists: &Vec<LsstForcedPhot>,
        survey_matches: &Option<LsstAliases>,
        now: f64,
        designation: Option<&str>,
    ) -> Result<(), AlertError> {
        let mut lc_set_update = doc! {
            "prv_candidates": update_timeseries_op("prv_candidates", "jd", &mongify_vec(prv_candidates)),
            "fp_hists": update_timeseries_op("fp_hists", "jd", &mongify_vec(fp_hists)),
        };
        if let Some(designation) = designation {
            lc_set_update.insert("designation", designation);
        }
        Self::db_only_aux_update(
            object_id,
            lc_set_update,
            survey_matches,
            now,
            &self.alert_aux_collection,
        )
        .await
    }

    /// See `update_aux_fallback` for why designation is only ever set, never cleared.
    #[instrument(skip(self, prv_candidates, fp_hists, survey_matches, existing_alert_aux))]
    async fn update_aux_inner(
        &mut self,
        object_id: &str,
        prv_candidates: &Vec<LsstPrvCandidate>,
        fp_hists: &Vec<LsstForcedPhot>,
        survey_matches: &Option<LsstAliases>,
        now: f64,
        existing_alert_aux: &AlertAuxForUpdate,
        designation: Option<&str>,
    ) -> Result<(), AlertError> {
        let current_version = existing_alert_aux.version;

        let prepared_prv_candidates = LsstPrvCandidate::prepare_timeseries_update(
            prv_candidates,
            &existing_alert_aux.prv_candidates,
            "prv_candidates",
        )?;

        let prepared_fp_hists = LsstForcedPhot::prepare_timeseries_update(
            fp_hists,
            &existing_alert_aux.fp_hists,
            "fp_hists",
        )?;

        let mut push_updates = Document::new();
        Self::add_to_push_aux_update(&mut push_updates, "prv_candidates", prepared_prv_candidates);
        Self::add_to_push_aux_update(&mut push_updates, "fp_hists", prepared_fp_hists);

        let mut extra_set = Document::new();
        if let Some(designation) = designation {
            extra_set.insert("designation", designation);
        }

        Self::finalize_aux_update(
            object_id,
            push_updates,
            survey_matches,
            current_version,
            now,
            &self.alert_aux_collection,
            extra_set,
        )
        .await
    }

    #[instrument(
        skip(self, prv_candidates, fp_hists, survey_matches, existing_alert_aux),
        err
    )]
    async fn update_aux(
        &mut self,
        object_id: &str,
        prv_candidates: &Vec<LsstPrvCandidate>,
        fp_hists: &Vec<LsstForcedPhot>,
        survey_matches: &Option<LsstAliases>,
        now: f64,
        existing_alert_aux: &AlertAuxForUpdate,
        designation: Option<&str>,
    ) -> Result<(), AlertError> {
        match self
            .update_aux_inner(
                object_id,
                prv_candidates,
                fp_hists,
                survey_matches,
                now,
                existing_alert_aux,
                designation,
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(e) => {
                // if we get a concurrent modification error or an error preparing the lightcurves update,
                // we fallback to a full in-DB update, safe against concurrency and "self-healing", but less efficient
                match &e {
                    AlertError::ConcurrentAuxUpdate(_) => debug!(error = %e),
                    AlertError::InvalidTimeseriesInput(_) => warn!(error = %e),
                    _ => error!(error = %e),
                }
                self.update_aux_fallback(
                    object_id,
                    prv_candidates,
                    fp_hists,
                    survey_matches,
                    now,
                    designation,
                )
                .await
            }
        }
    }
}

#[async_trait::async_trait]
impl AlertWorker for LsstAlertWorker {
    #[instrument(err)]
    async fn new(config_path: &str) -> Result<LsstAlertWorker, AlertWorkerError> {
        let config = AppConfig::from_path(config_path)?;

        let xmatch_configs = config
            .crossmatch
            .get(&Survey::Lsst)
            .cloned()
            .unwrap_or_default();

        let kafka_consumer_config = config
            .kafka
            .consumer
            .get(&Survey::Lsst)
            .cloned()
            .ok_or_else(|| {
                AlertWorkerError::from(BoomConfigError::MissingKeyError(
                    "kafka.consumer.lsst".to_string(),
                ))
            })?;

        let schema_registry_url = match kafka_consumer_config.schema_registry {
            Some(ref url) => url.as_ref(),
            None => LSST_SCHEMA_REGISTRY_URL,
        };
        let github_fallback_url = match kafka_consumer_config.schema_github_fallback_url {
            Some(ref url) => url.as_ref(),
            None => LSST_SCHEMA_REGISTRY_GITHUB_FALLBACK_URL,
        };

        let db: mongodb::Database = config
            .build_db()
            .await
            .inspect_err(as_error!("failed to create mongo client"))?;

        // Warns rather than fails: a crossmatch catalog that is configured but
        // empty produces zero matches on every alert, which is
        // indistinguishable from a genuine non-match.
        crate::catalogs::warn_on_empty_crossmatch_catalogs(&db, &xmatch_configs).await;

        let alert_collection = db.collection(&ALERT_COLLECTION);
        let alert_aux_collection = db.collection(&ALERT_AUX_COLLECTION);
        let alert_cutout_storage = config
            .build_cutout_storage(&Survey::Lsst)
            .await
            .inspect_err(as_error!("failed to create cutout storage"))?;
        let alert_aux_collection_update = db.collection(&ALERT_AUX_COLLECTION);

        let ztf_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&ztf::ALERT_AUX_COLLECTION);

        let decam_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&decam::ALERT_AUX_COLLECTION);

        let winter_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&winter::ALERT_AUX_COLLECTION);

        let askap_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&askap::ALERT_AUX_COLLECTION);

        let roman_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&roman::ALERT_AUX_COLLECTION);

        let worker = LsstAlertWorker {
            schema_registry: SchemaRegistry::new(
                Survey::Lsst,
                schema_registry_url,
                Some(github_fallback_url.to_string()),
            ),
            xmatch_configs,
            host_galaxy_config: config.host_galaxy.clone(),
            db,
            alert_collection,
            alert_aux_collection,
            alert_cutout_storage,
            alert_aux_collection_update,
            ztf_alert_aux_collection,
            decam_alert_aux_collection,
            winter_alert_aux_collection,
            askap_alert_aux_collection,
            roman_alert_aux_collection,
        };
        Ok(worker)
    }

    fn survey() -> Survey {
        Survey::Lsst
    }

    fn output_queue_name(&self) -> String {
        format!("{}_alerts_enrichment_queue", LsstAlertWorker::survey())
    }

    #[instrument(skip_all, err)]
    async fn process_alert(&mut self, avro_bytes: &[u8]) -> Result<ProcessAlertStatus, AlertError> {
        let now = Time::now().to_jd();
        let mut avro_alert: LsstRawAvroAlert = self
            .schema_registry
            .alert_from_avro_bytes(avro_bytes)
            .await
            .inspect_err(as_error!())?;

        let mut candidate = LsstCandidate::new(
            avro_alert.dia_source,
            avro_alert.dia_object,
            avro_alert.observation_reason,
            avro_alert.target_name,
        )?;

        let candid = candidate.dia_source.candid;
        let object_id = candidate.object_id.clone();
        let ss_object_id = candidate.dia_source.ss_object_id.map(|id| id.to_string());
        let ra = candidate.dia_source.ra;
        let dec = candidate.dia_source.dec;

        let ss_source = avro_alert.ss_source.take();
        let designation = ss_source.as_ref().and_then(|s| s.designation.clone());

        let mut prv_candidates = avro_alert.prv_candidates.take().unwrap_or_default();
        let mut fp_hists = avro_alert.fp_hists.take().unwrap_or_default();

        // Add the current candidate as the last point in the prv_candidates, if it's not already there (based on jd)
        if !prv_candidates.iter().any(|pc| pc.jd == candidate.jd) {
            prv_candidates.push(LsstPrvCandidate::try_from(candidate.clone())?);
        }

        // Sort and deduplicate time series data by jd
        LsstPrvCandidate::sanitize_timeseries(&mut prv_candidates);
        LsstForcedPhot::sanitize_timeseries(&mut fp_hists);

        let existing_alert_aux = self.get_existing_aux(&object_id).await?;

        // Rubin's nDiaSources and firstDiaSourceMjdTai only cover the last 12 months
        let (first_jd, ndethist) =
            detection_history(&prv_candidates, existing_alert_aux.as_ref(), candidate.jd);
        candidate.jdstarthist = candidate
            .jdstarthist
            .into_iter()
            .chain(first_jd)
            .reduce(f64::min);
        candidate.ndethist = Some(ndethist);

        let alert = LsstAlert {
            candid,
            object_id: object_id.clone(),
            ss_object_id: ss_object_id.clone(),
            ss_source,
            candidate,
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

        let survey_matches = Some(
            self.get_survey_matches(ra, dec)
                .await
                .inspect_err(as_error!())?,
        );
        if let Some(aliases) = survey_matches.as_ref().filter(|_| ss_object_id.is_none()) {
            self.link_lsst_counterparts(&object_id, aliases)
                .await
                .inspect_err(as_error!())?;
        }

        // The designation is only known once a diaSource is linked to an ssObject; keep it
        // current independent of whichever branch below runs, and regardless of any ZTF
        // cross-match (an LSST-only or ZTF-only ssObject is a normal outcome). It's sticky:
        // once set, a later alert with no designation never clears it (see update_aux_fallback),
        // so this only ever folds a `Some` designation into the same write as the
        // lightcurve/aliases update, in every branch below (fresh insert, versioned update, and
        // both DB-only fallbacks) instead of issuing a separate round trip.
        if let Some(existing) = existing_alert_aux {
            self.update_aux(
                &object_id,
                &prv_candidates,
                &fp_hists,
                &survey_matches,
                now,
                &existing,
                designation.as_deref(),
            )
            .await
            .inspect_err(as_error!())?;
        } else {
            let xmatches = xmatch(
                ra,
                dec,
                &object_id,
                &Survey::Lsst,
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
                &Survey::Lsst,
                &object_id,
                &self.db,
            )
            .await;
            let obj = LsstObject {
                object_id: object_id.clone(),
                prv_candidates,
                fp_hists,
                is_sso: ss_object_id.is_some(),
                designation: designation.clone(),
                cross_matches: Some(xmatches),
                host_galaxy,
                aliases: survey_matches,
                coordinates: Coordinates::new(ra, dec),
                created_at: now,
                updated_at: now,
            };
            let result = self.insert_aux(&obj, &self.alert_aux_collection).await;
            if let Err(AlertError::AlertAuxExists) = result {
                debug!(
                    "Alert aux document for object_id {} already exists. Using fallback update.",
                    object_id
                );
                self.update_aux_fallback(
                    &object_id,
                    &obj.prv_candidates,
                    &obj.fp_hists,
                    &obj.aliases,
                    now,
                    designation.as_deref(),
                )
                .await
                .inspect_err(as_error!())?;
            } else {
                result.inspect_err(as_error!())?;
            }
        }

        self.format_and_insert_cutouts(
            candid,
            &object_id,
            avro_alert.cutout_science,
            avro_alert.cutout_template,
            avro_alert.cutout_difference,
            &self.alert_cutout_storage,
        )
        .await
        .inspect_err(as_error!())?;

        // Inserted last: an alert in the database implies its aux and cutouts are there too.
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
            lsst_alert_worker, AlertRandomizer, AuxBranchSnapshot, AuxUpdateBranchTestAdapter,
        },
    };

    struct PrvLightcurveGen {
        template: LsstPrvCandidate,
        next_candid: i64,
    }

    impl PrvLightcurveGen {
        fn new(template: LsstPrvCandidate, first_candid: i64) -> Self {
            Self {
                template,
                next_candid: first_candid,
            }
        }

        fn at_jd(&mut self, jd: f64) -> LsstPrvCandidate {
            let mut candidate = self.template.clone();
            candidate.jd = jd;
            candidate.dia_source.candid = self.next_candid;
            self.next_candid += 1;
            candidate
        }
    }

    async fn seed_lsst_alert(worker: &mut LsstAlertWorker) -> (i64, String, Vec<u8>) {
        let (candid, object_id, _ra, _dec, bytes_content) =
            AlertRandomizer::new_randomized(Survey::Lsst).get().await;
        let status = worker.process_alert(&bytes_content).await.unwrap();
        assert_eq!(status, ProcessAlertStatus::Added(candid));
        (candid, object_id, bytes_content)
    }

    async fn load_aux(worker: &LsstAlertWorker, object_id: &str) -> AlertAuxForUpdate {
        worker.get_existing_aux(object_id).await.unwrap().unwrap()
    }

    async fn set_aux_fields(worker: &LsstAlertWorker, object_id: &str, set_doc: Document) {
        worker
            .alert_aux_collection
            .update_one(doc! { "_id": object_id }, doc! { "$set": set_doc })
            .await
            .unwrap();
    }

    async fn apply_update(
        worker: &mut LsstAlertWorker,
        object_id: &str,
        prv_candidates: Vec<LsstPrvCandidate>,
        fp_hists: Vec<LsstForcedPhot>,
        survey_matches: &Option<LsstAliases>,
        existing_aux: &AlertAuxForUpdate,
    ) {
        worker
            .update_aux(
                object_id,
                &prv_candidates,
                &fp_hists,
                survey_matches,
                Time::now().to_jd(),
                existing_aux,
                None,
            )
            .await
            .unwrap();
    }

    struct LsstAuxBranchAdapter {
        lc_gen: PrvLightcurveGen,
    }

    #[async_trait::async_trait]
    impl AuxUpdateBranchTestAdapter for LsstAuxBranchAdapter {
        type Worker = LsstAlertWorker;
        type ExistingAux = AlertAuxForUpdate;
        type SurveyMatches = Option<LsstAliases>;
        type Updates = (Vec<LsstPrvCandidate>, Vec<LsstForcedPhot>);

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
            Some(LsstAliases::default())
        }

        fn empty_updates(&self) -> Self::Updates {
            (vec![], vec![])
        }

        fn updates_at_jds(&mut self, jds: &[f64]) -> Self::Updates {
            assert_eq!(jds.len(), 1);
            (vec![self.lc_gen.at_jd(jds[0])], vec![])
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
            let (prv_candidates, fp_hists) = updates;
            apply_update(
                worker,
                object_id,
                prv_candidates,
                fp_hists,
                survey_matches,
                existing_aux,
            )
            .await;
        }
    }

    #[tokio::test]
    async fn test_lsst_alert_from_avro_bytes() {
        let mut alert_worker = lsst_alert_worker().await;

        let (candid, object_id, ra, dec, bytes_content) =
            AlertRandomizer::new_randomized(Survey::Lsst).get().await;
        let alert = alert_worker
            .schema_registry
            .alert_from_avro_bytes(&bytes_content)
            .await;
        assert!(alert.is_ok());

        // validate the alert
        let alert: LsstRawAvroAlert = alert.unwrap();
        assert_eq!(alert.candid, candid);
        let candidate = LsstCandidate::new(
            alert.dia_source,
            alert.dia_object,
            alert.observation_reason,
            alert.target_name,
        )
        .unwrap();
        assert_eq!(candidate.object_id, object_id);
        assert!((candidate.dia_source.ra - ra).abs() < 1e-6);
        assert!((candidate.dia_source.dec - dec).abs() < 1e-6);
        assert!((candidate.jd - 2460961.732664).abs() < 1e-6);
        assert!((candidate.magpsf - 23.674994).abs() < 1e-6);
        assert!((candidate.sigmapsf - 0.217043).abs() < 1e-6);
        assert!((candidate.diffmaglim - 23.675514).abs() < 1e-5);
        assert!((candidate.snr_psf.unwrap() - 5.002406).abs() < 1e-6);
        assert_eq!(candidate.isdiffpos, false);
        assert_eq!(candidate.dia_source.band.unwrap(), Band::R);
        assert!((candidate.dia_source.snr.unwrap() - 5.0520844).abs() < 1e-6);
        assert!(
            (candidate.snr_psf.unwrap()
                - candidate.dia_source.psf_flux.unwrap().abs()
                    / candidate.dia_source.psf_flux_err.unwrap())
            .abs()
                < 1e-6
        );
        assert!(
            (candidate.snr_ap.unwrap()
                - candidate.dia_source.ap_flux.unwrap().abs()
                    / candidate.dia_source.ap_flux_err.unwrap())
            .abs()
                < 1e-6
        );
        assert!((candidate.dia_source.psf_chi2.unwrap() - 1710.2283).abs() < 1e-4);
        assert!((candidate.dia_source.psf_ndata.unwrap() as f32 - 1681_f32).abs() < 1e-4);
        assert!(
            (candidate.chipsf.unwrap()
                - candidate.dia_source.psf_chi2.unwrap()
                    / candidate.dia_source.psf_ndata.unwrap() as f32)
                .abs()
                < 1e-6
        );
        assert!(candidate.dia_source.ap_flux.unwrap() < 0.0);

        // TODO: check prv_candidates and forced photometry once we have alerts
        //       where they aren't empty
        // TODO: check non detections once these are available in the schema

        // the real fixture alert is not a Solar System object, so ssSource should
        // deserialize cleanly as None rather than erroring out
        assert!(alert.ss_source.is_none());
    }

    #[test]
    fn test_ss_source_from_avro_value() {
        use apache_avro::{from_value, types::Value};

        let value = Value::Record(vec![
            ("diaSourceId".to_string(), Value::Long(123456789)),
            ("ssObjectId".to_string(), Value::Long(987654321)),
            (
                "designation".to_string(),
                Value::Union(1, Box::new(Value::String("2008 AB".to_string()))),
            ),
            ("eclLambda".to_string(), Value::Double(10.0)),
            ("eclBeta".to_string(), Value::Double(20.0)),
            ("galLon".to_string(), Value::Double(30.0)),
            ("galLat".to_string(), Value::Double(40.0)),
            (
                "elongation".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "phaseAngle".to_string(),
                Value::Union(1, Box::new(Value::Float(12.5))),
            ),
            (
                "topoRange".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "topoRangeRate".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "helioRange".to_string(),
                Value::Union(1, Box::new(Value::Float(2.5))),
            ),
            (
                "helioRangeRate".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "ephRa".to_string(),
                Value::Union(1, Box::new(Value::Double(100.0))),
            ),
            (
                "ephDec".to_string(),
                Value::Union(1, Box::new(Value::Double(5.0))),
            ),
            (
                "ephVmag".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "ephRate".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "ephRateRa".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "ephRateDec".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "ephOffset".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "ephOffsetRa".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "ephOffsetDec".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "ephOffsetAlongTrack".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "ephOffsetCrossTrack".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "helio_x".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "helio_y".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "helio_z".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "helio_vx".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "helio_vy".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "helio_vz".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "helio_vtot".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            ("topo_x".to_string(), Value::Union(0, Box::new(Value::Null))),
            ("topo_y".to_string(), Value::Union(0, Box::new(Value::Null))),
            ("topo_z".to_string(), Value::Union(0, Box::new(Value::Null))),
            (
                "topo_vx".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "topo_vy".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "topo_vz".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "topo_vtot".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "diaDistanceRank".to_string(),
                Value::Union(1, Box::new(Value::Int(1))),
            ),
        ]);

        let ss_source: SsSource = from_value(&value).expect("failed to deserialize SsSource");
        assert_eq!(ss_source.dia_source_id, 123456789);
        assert_eq!(ss_source.ss_object_id, 987654321);
        assert_eq!(ss_source.designation, Some("2008 AB".to_string()));
        assert_eq!(ss_source.ecl_lambda, 10.0);
        assert_eq!(ss_source.phase_angle, Some(12.5));
        assert_eq!(ss_source.eph_ra, Some(100.0));
        assert_eq!(ss_source.eph_dec, Some(5.0));
        assert_eq!(ss_source.helio_range, Some(2.5));
        assert_eq!(ss_source.topo_range, None);
        assert_eq!(ss_source.dia_distance_rank, Some(1));
    }

    #[test]
    fn test_dia_source_v11_1_fields_from_avro_value() {
        use apache_avro::{from_value, types::Value};

        let value = Value::Record(vec![
            ("diaSourceId".to_string(), Value::Long(123456789)),
            (
                "exposureTime".to_string(),
                Value::Union(1, Box::new(Value::Float(30.0))),
            ),
            (
                "trail_flag".to_string(),
                Value::Union(1, Box::new(Value::Boolean(true))),
            ),
            (
                "trailAlgorithm".to_string(),
                Value::Union(1, Box::new(Value::Int(2))),
            ),
            (
                "reliabilityVersion".to_string(),
                Value::Union(1, Box::new(Value::String("0.3".to_string()))),
            ),
        ]);

        let dia_source: DiaSource = from_value(&value).expect("failed to deserialize DiaSource");
        assert_eq!(dia_source.exposure_time, Some(30.0));
        assert_eq!(dia_source.trail_flag, Some(true));
        assert_eq!(dia_source.trail_algorithm, Some(2));
        assert_eq!(dia_source.reliability_version, Some("0.3".to_string()));
        assert_eq!(dia_source.template_instrument, None);
        assert_eq!(dia_source.mixed_instruments, None);
    }

    #[test]
    fn test_dia_source_v11_2_fields_from_avro_value() {
        use apache_avro::{from_value, types::Value};

        let value = Value::Record(vec![
            ("diaSourceId".to_string(), Value::Long(123456789)),
            (
                "pixelFlags_spike".to_string(),
                Value::Union(1, Box::new(Value::Boolean(true))),
            ),
            (
                "templateMjdMean".to_string(),
                Value::Union(1, Box::new(Value::Double(56000.5))),
            ),
            (
                "templateMjdMin".to_string(),
                Value::Union(1, Box::new(Value::Double(55000.0))),
            ),
            (
                "templateMjdMax".to_string(),
                Value::Union(0, Box::new(Value::Null)),
            ),
            (
                "templateInstrument".to_string(),
                Value::String("DECam".to_string()),
            ),
            ("templateVersion".to_string(), Value::Int(1)),
            ("mixedInstruments".to_string(), Value::Boolean(true)),
        ]);

        let dia_source: DiaSource = from_value(&value).expect("failed to deserialize DiaSource");
        assert_eq!(dia_source.pixel_flags_spike, Some(true));
        assert_eq!(dia_source.template_mjd_mean, Some(56000.5));
        assert_eq!(dia_source.template_mjd_min, Some(55000.0));
        assert_eq!(dia_source.template_mjd_max, None);
        assert_eq!(dia_source.template_instrument, Some("DECam".to_string()));
        assert_eq!(dia_source.template_version, Some(1));
        assert_eq!(dia_source.mixed_instruments, Some(true));
    }

    #[tokio::test]
    async fn test_update_aux_branches_and_fallback() {
        let mut worker = lsst_alert_worker().await;

        let (candid, object_id, bytes_content) = seed_lsst_alert(&mut worker).await;
        let parsed_alert: LsstRawAvroAlert = worker
            .schema_registry
            .alert_from_avro_bytes(&bytes_content)
            .await
            .unwrap();
        let base_prv = LsstPrvCandidate::try_from(parsed_alert.dia_source.clone()).unwrap();
        let mut adapter = LsstAuxBranchAdapter {
            lc_gen: PrvLightcurveGen::new(base_prv, candid + 1),
        };

        assert_update_aux_branches_and_fallback(&mut worker, &object_id, &mut adapter).await;

        drop_alert_from_collections(candid, &Survey::Lsst)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_process_alert_cutout_stored_and_retrievable() {
        let mut worker = lsst_alert_worker().await;
        let (candid, object_id, bytes_content) = seed_lsst_alert(&mut worker).await;

        let parsed_alert: LsstRawAvroAlert = worker
            .schema_registry
            .alert_from_avro_bytes(&bytes_content)
            .await
            .unwrap();

        let stored = worker
            .alert_cutout_storage
            .retrieve_cutouts(candid, false)
            .await
            .expect("cutout should be retrievable after process_alert");

        assert_eq!(stored.candid, candid);
        assert_eq!(stored.cutout_science, parsed_alert.cutout_science);
        assert_eq!(stored.cutout_template, parsed_alert.cutout_template);
        assert_eq!(stored.cutout_difference, parsed_alert.cutout_difference);

        drop_alert_from_collections(candid, &Survey::Lsst)
            .await
            .unwrap();
        let _ = object_id;
    }

    #[tokio::test]
    async fn test_process_alert_cutout_deduplication() {
        let mut worker = lsst_alert_worker().await;
        let (candid, _object_id, _ra, _dec, bytes_content) =
            AlertRandomizer::new_randomized(Survey::Lsst).get().await;

        let first = worker.process_alert(&bytes_content).await.unwrap();
        assert_eq!(first, ProcessAlertStatus::Added(candid));

        let second = worker.process_alert(&bytes_content).await.unwrap();
        assert_eq!(second, ProcessAlertStatus::Exists(candid));

        drop_alert_from_collections(candid, &Survey::Lsst)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_update_aux_folds_in_designation() {
        let mut worker = lsst_alert_worker().await;
        let (candid, object_id, _bytes_content) = seed_lsst_alert(&mut worker).await;

        let existing_aux = load_aux(&worker, &object_id).await;
        worker
            .update_aux(
                &object_id,
                &vec![],
                &vec![],
                &Some(LsstAliases::default()),
                Time::now().to_jd(),
                &existing_aux,
                Some("2008 AB"),
            )
            .await
            .unwrap();

        let aux = worker
            .alert_aux_collection
            .find_one(doc! { "_id": &object_id })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(aux.designation, Some("2008 AB".to_string()));

        drop_alert_from_collections(candid, &Survey::Lsst)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_update_aux_preserves_designation_when_absent() {
        let mut worker = lsst_alert_worker().await;
        let (candid, object_id, _bytes_content) = seed_lsst_alert(&mut worker).await;
        set_aux_fields(&worker, &object_id, doc! { "designation": "2008 AB" }).await;

        let existing_aux = load_aux(&worker, &object_id).await;
        worker
            .update_aux(
                &object_id,
                &vec![],
                &vec![],
                &Some(LsstAliases::default()),
                Time::now().to_jd(),
                &existing_aux,
                None,
            )
            .await
            .unwrap();

        let aux = worker
            .alert_aux_collection
            .find_one(doc! { "_id": &object_id })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(aux.designation, Some("2008 AB".to_string()));

        drop_alert_from_collections(candid, &Survey::Lsst)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_update_aux_fallback_folds_in_designation() {
        let mut worker = lsst_alert_worker().await;
        let (candid, object_id, _bytes_content) = seed_lsst_alert(&mut worker).await;

        worker
            .update_aux_fallback(
                &object_id,
                &vec![],
                &vec![],
                &Some(LsstAliases::default()),
                Time::now().to_jd(),
                Some("2010 XY"),
            )
            .await
            .unwrap();

        let aux = worker
            .alert_aux_collection
            .find_one(doc! { "_id": &object_id })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(aux.designation, Some("2010 XY".to_string()));

        drop_alert_from_collections(candid, &Survey::Lsst)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_update_aux_fallback_preserves_designation_when_absent() {
        let mut worker = lsst_alert_worker().await;
        let (candid, object_id, _bytes_content) = seed_lsst_alert(&mut worker).await;
        set_aux_fields(&worker, &object_id, doc! { "designation": "2010 XY" }).await;

        worker
            .update_aux_fallback(
                &object_id,
                &vec![],
                &vec![],
                &Some(LsstAliases::default()),
                Time::now().to_jd(),
                None,
            )
            .await
            .unwrap();

        let aux = worker
            .alert_aux_collection
            .find_one(doc! { "_id": &object_id })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(aux.designation, Some("2010 XY".to_string()));

        drop_alert_from_collections(candid, &Survey::Lsst)
            .await
            .unwrap();
    }
}
