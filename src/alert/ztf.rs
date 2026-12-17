use crate::{
    alert::{
        base::{AlertError, AlertWorker, AlertWorkerError, ProcessAlertStatus, SchemaCache},
        decam, lsst, LightcurveJdOnly, TimeSeries,
    },
    clickhouse::{photometry, schema::ZTF_TABLES, PhotometryWriter},
    conf::{self, AppConfig},
    utils::{
        cutouts::CutoutStorage,
        db::{mongify_vec, update_timeseries_op},
        enums::Survey,
        host::{self, HostGalaxyAssociation, HostGalaxyConfig},
        lightcurves::{diffmaglim2fluxerr, flux2mag, mag2flux, Band, SNT, ZTF_ZP},
        o11y::logging::as_error,
        spatial::{xmatch, Coordinates},
    },
};
use apache_avro_derive::AvroSchema;
use apache_avro_macros::serdavro;
use constcat::concat;
use flare::Time;
use mongodb::bson::{doc, Document};
use serde::{Deserialize, Deserializer, Serialize};
use serde_with::{serde_as, skip_serializing_none};
use std::{
    collections::{HashMap, HashSet},
    ops::RangeInclusive,
};
use tracing::{debug, error, instrument, warn};
use utoipa::ToSchema;

pub const STREAM_NAME: &str = "ZTF";
pub const ZTF_DEC_RANGE: (f64, f64) = (-30.0, 90.0);
const ZTF_DIFFMAGLIM_RANGE: RangeInclusive<f32> = 10.0..=30.0;
// Position uncertainty in arcsec (median FHWM from https://www.ztf.caltech.edu/ztf-camera.html)
pub const ZTF_POSITION_UNCERTAINTY: f64 = 2.;
pub const ALERT_COLLECTION: &str = concat!(STREAM_NAME, "_alerts");
pub const ALERT_AUX_COLLECTION: &str = concat!(STREAM_NAME, "_alerts_aux");

pub const ZTF_LSST_XMATCH_RADIUS: f64 =
    (ZTF_POSITION_UNCERTAINTY.max(lsst::LSST_POSITION_UNCERTAINTY) / 3600.0_f64).to_radians();
pub const ZTF_DECAM_XMATCH_RADIUS: f64 =
    (ZTF_POSITION_UNCERTAINTY.max(decam::DECAM_POSITION_UNCERTAINTY) / 3600.0_f64).to_radians();

fn fid2band(fid: i32) -> Result<Band, AlertError> {
    match fid {
        1 => Ok(Band::G),
        2 => Ok(Band::R),
        3 => Ok(Band::I),
        _ => Err(AlertError::UnknownFid(fid)),
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Deserialize, Serialize)]
pub struct Cutout {
    #[serde(rename = "fileName")]
    pub file_name: String,
    #[serde(rename = "stampData")]
    #[serde(with = "apache_avro::serde_avro_bytes")]
    pub stamp_data: Vec<u8>,
}

#[serde_as]
#[skip_serializing_none]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, Default, AvroSchema, ToSchema)]
#[serde(default)]
pub struct PrvCandidate {
    /// Observation Julian date at start of exposure [days].
    pub jd: f64,
    /// Filter ID (1=g; 2=R; 3=i).
    pub fid: i32,
    /// Processing ID for image.
    pub pid: i64,
    /// Expected 5-sigma mag limit in difference image based on global noise estimate [mag].
    pub diffmaglim: Option<f32>,
    /// Principal investigator attached to program ID.
    pub programpi: Option<String>,
    /// Program ID: encodes either public, collab, or caltech mode.
    pub programid: i32,
    /// Candidate ID from operations DB.
    pub candid: Option<i64>,
    /// True when the difference is positive, the source brighter than the reference.
    #[serde(deserialize_with = "deserialize_isdiffpos_option")]
    pub isdiffpos: Option<bool>,
    /// Night ID.
    pub nid: Option<i32>,
    /// Readout channel ID [00 .. 63].
    pub rcid: Option<i32>,
    /// ZTF field ID.
    pub field: Option<i32>,
    /// Right Ascension of candidate; J2000 [deg].
    pub ra: Option<f64>,
    /// Declination of candidate; J2000 [deg].
    pub dec: Option<f64>,
    /// Magnitude from PSF-fit photometry [mag].
    pub magpsf: Option<f32>,
    /// 1-sigma uncertainty in magpsf [mag].
    pub sigmapsf: Option<f32>,
    /// Reduced chi-square for PSF-fit.
    pub chipsf: Option<f32>,
    /// Aperture mag using 14 pixel diameter aperture [mag].
    pub magap: Option<f32>,
    /// 1-sigma uncertainty in magap [mag].
    pub sigmagap: Option<f32>,
    /// Distance to nearest source in reference image PSF-catalog [pixels].
    pub distnr: Option<f32>,
    /// Magnitude of nearest source in reference image PSF-catalog [mag].
    pub magnr: Option<f32>,
    /// 1-sigma uncertainty in magnr [mag].
    pub sigmagnr: Option<f32>,
    /// DAOPhot chi parameter of nearest source in reference image PSF-catalog.
    pub chinr: Option<f32>,
    /// DAOPhot sharp parameter of nearest source in reference image PSF-catalog.
    pub sharpnr: Option<f32>,
    /// Local sky background estimate [DN].
    pub sky: Option<f32>,
    /// Full Width Half Max assuming a Gaussian core, from SExtractor [pixels].
    pub fwhm: Option<f32>,
    /// Distance to nearest edge in image [pixels].
    pub mindtoedge: Option<f32>,
    /// Ratio: difffwhm / fwhm.
    pub seeratio: Option<f32>,
    /// Windowed profile RMS afloat major axis from SExtractor [pixels].
    pub aimage: Option<f32>,
    /// Windowed profile RMS afloat minor axis from SExtractor [pixels].
    pub bimage: Option<f32>,
    /// Ratio: aimage / bimage.
    pub elong: Option<f32>,
    /// Number of negative pixels in a 5 x 5 pixel stamp.
    pub nneg: Option<i32>,
    /// Number of prior-tagged bad pixels in a 5 x 5 pixel stamp.
    pub nbad: Option<i32>,
    /// RealBogus quality score; range is 0 to 1 where closer to 1 is more reliable.
    pub rb: Option<f32>,
    /// Distance to nearest known solar system object if exists within 30 arcsec [arcsec].
    pub ssdistnr: Option<f32>,
    /// Magnitude of nearest known solar system object if exists within 30 arcsec (usually V-band
    /// from MPC archive) [mag].
    pub ssmagnr: Option<f32>,
    /// Name of nearest known solar system object if exists within 30 arcsec (from MPC archive).
    #[serde(deserialize_with = "deserialize_ssnamenr")]
    pub ssnamenr: Option<String>,
    /// Right Ascension of nearest source in reference image PSF-catalog; J2000 [deg].
    pub ranr: Option<f64>,
    /// Declination of nearest source in reference image PSF-catalog; J2000 [deg].
    pub decnr: Option<f64>,
    /// Peak-pixel signal-to-noise ratio in point source matched-filtered detection image.
    pub scorr: Option<f64>,
    /// Magnitude zero point for photometry estimates [mag].
    pub magzpsci: Option<f32>,
}

#[serde_as]
#[skip_serializing_none]
#[serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, ToSchema)]
pub struct ZtfPrvCandidate {
    #[serde(flatten)]
    pub prv_candidate: PrvCandidate,
    #[serde(rename = "psfFlux")]
    pub psf_flux: Option<f32>,
    #[serde(rename = "psfFluxErr")]
    pub psf_flux_err: Option<f32>,
    pub snr_psf: Option<f32>,
    #[serde(rename = "apFlux")]
    pub ap_flux: Option<f32>,
    #[serde(rename = "apFluxErr")]
    pub ap_flux_err: Option<f32>,
    pub snr_ap: Option<f32>,
    pub band: Band,
    // Deep real-bogus, kept from the candidate (packet prv_candidates carry only
    // legacy `rb`). `default` so pre-existing aux docs still deserialize.
    #[serde(default)]
    pub drb: Option<f32>,
}

/// The fields of a `ZtfPrvCandidate` that ClickHouse stores; it computes the
/// fluxes, SNRs and band.
#[skip_serializing_none]
#[derive(Serialize)]
pub struct StoredPrvCandidate<'a> {
    #[serde(flatten)]
    pub prv_candidate: &'a PrvCandidate,
    pub drb: Option<f32>,
}

impl ZtfPrvCandidate {
    pub fn stored(&self) -> StoredPrvCandidate<'_> {
        StoredPrvCandidate {
            prv_candidate: &self.prv_candidate,
            drb: self.drb,
        }
    }
}

impl TimeSeries for ZtfPrvCandidate {
    fn time(&self) -> f64 {
        self.prv_candidate.jd
    }
}

impl TryFrom<PrvCandidate> for ZtfPrvCandidate {
    type Error = AlertError;
    fn try_from(prv_candidate: PrvCandidate) -> Result<Self, Self::Error> {
        let magpsf = prv_candidate.magpsf;
        let sigmapsf = prv_candidate.sigmapsf;
        let isdiffpos = prv_candidate.isdiffpos;
        let diffmaglim = prv_candidate.diffmaglim;
        let band = fid2band(prv_candidate.fid)?;

        let (psf_flux, psf_flux_err, snr_psf) = match (magpsf, sigmapsf, isdiffpos, diffmaglim) {
            (Some(mag), Some(sigmag), Some(isdiff), _) => {
                let (flux, flux_err) = mag2flux(mag, sigmag, ZTF_ZP);
                let snr = flux / flux_err;
                (
                    Some(if isdiff { flux } else { -flux }),
                    Some(flux_err),
                    Some(snr),
                )
            }
            (None, None, None, Some(diffmaglim)) => {
                let flux_err = diffmaglim2fluxerr(diffmaglim, ZTF_ZP);
                if !ZTF_DIFFMAGLIM_RANGE.contains(&diffmaglim) || !flux_err.is_finite() {
                    return Err(AlertError::InvalidDiffmaglim(diffmaglim));
                }
                (None, Some(flux_err), None)
            }
            _ => {
                return Err(AlertError::MissingDiffmaglim);
            }
        };

        let (ap_flux, ap_flux_err, snr_ap) =
            match (prv_candidate.magap, prv_candidate.sigmagap, isdiffpos) {
                (Some(magap), Some(sigmagap), Some(isdiff)) => {
                    let (flux, flux_err) = mag2flux(magap, sigmagap, ZTF_ZP);
                    let snr = flux / flux_err;
                    (
                        Some(if isdiff { flux } else { -flux }),
                        Some(flux_err),
                        Some(snr),
                    )
                }
                _ => (None, None, None),
            };

        Ok(ZtfPrvCandidate {
            prv_candidate,
            psf_flux,
            psf_flux_err,
            snr_psf,
            ap_flux,
            ap_flux_err,
            snr_ap,
            band,
            drb: None, // packet prv_candidates don't carry drb
        })
    }
}

pub fn deserialize_prv_candidates<'de, D>(
    deserializer: D,
) -> Result<Option<Vec<ZtfPrvCandidate>>, D::Error>
where
    D: Deserializer<'de>,
{
    let prv_candidates = <Option<Vec<PrvCandidate>> as Deserialize>::deserialize(deserializer)?;
    match prv_candidates {
        Some(prv_candidates) => {
            let ztf_prv_candidates = prv_candidates
                .into_iter()
                .filter_map(|pc| {
                    ZtfPrvCandidate::try_from(pc)
                        .map_err(|e| {
                            warn!("Failed to convert PrvCandidate to ZtfPrvCandidate: {}", e);
                        })
                        .ok()
                })
                .collect();
            Ok(Some(ztf_prv_candidates))
        }
        None => Ok(None),
    }
}

pub fn deserialize_prv_candidate<'de, D>(deserializer: D) -> Result<ZtfPrvCandidate, D::Error>
where
    D: Deserializer<'de>,
{
    let prv_candidate: PrvCandidate = PrvCandidate::deserialize(deserializer)?;
    ZtfPrvCandidate::try_from(prv_candidate).map_err(serde::de::Error::custom)
}

/// avro alert schema
#[serde_as]
#[skip_serializing_none]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, Default, AvroSchema, ToSchema)]
#[serde(default)]
pub struct FpHist {
    /// ZTF field ID.
    pub field: Option<i32>,
    /// Readout channel ID [00 .. 63].
    pub rcid: Option<i32>,
    /// Filter ID (1=g; 2=R; 3=i).
    pub fid: i32,
    /// Processing ID for image.
    pub pid: i64,
    /// Processing ID for reference image to facilitate archive retrieval.
    pub rfid: i64,
    /// Magnitude zero point for photometry estimates [mag].
    pub magzpsci: Option<f32>,
    /// Magnitude zero point uncertainty (in magzpsci) [mag].
    pub magzpsciunc: Option<f32>,
    /// RMS (deviation from average) in all differences between instrumental photometry and matched
    /// photometric calibrators from science image processing [mag].
    pub magzpscirms: Option<f32>,
    /// Integration time of camera exposure [sec].
    pub exptime: Option<f32>,
    /// Expected 5-sigma mag limit in difference image based on global noise estimate [mag].
    pub diffmaglim: Option<f32>,
    /// Program ID: encodes either public, collab, or caltech mode.
    pub programid: i32,
    /// Observation Julian date at start of exposure [days].
    pub jd: f64,
    /// Forced difference image PSF-fit flux [DN].
    #[serde(deserialize_with = "deserialize_missing_flux")]
    pub forcediffimflux: Option<f32>,
    /// 1-sigma uncertainty in forcediffimflux [DN].
    #[serde(deserialize_with = "deserialize_missing_flux")]
    pub forcediffimfluxunc: Option<f32>,
    /// Forced photometry processing status codes (0 => no warnings); see documentation.
    pub procstatus: Option<String>,
    /// Distance to nearest source in reference image PSF-catalog [arcsec].
    pub distnr: Option<f32>,
    /// Magnitude of nearest source in reference image PSF-catalog [mag].
    pub magnr: Option<f32>,
    /// 1-sigma uncertainty in magnr [mag].
    pub sigmagnr: Option<f32>,
    /// DAOPhot chi parameter of nearest source in reference image PSF-catalog.
    pub chinr: Option<f32>,
    /// DAOPhot sharp parameter of nearest source in reference image PSF-catalog.
    pub sharpnr: Option<f32>,
}

// we want a custom deserializer for forcediffimflux, to avoid NaN values and -9999.0
fn deserialize_missing_flux<'de, D>(deserializer: D) -> Result<Option<f32>, D::Error>
where
    D: Deserializer<'de>,
{
    let value: Option<f32> = Option::deserialize(deserializer)?;
    Ok(value.filter(|&x| x != -99999.0 && !x.is_nan()))
}

#[serde_as]
#[skip_serializing_none]
#[serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, ToSchema)]
pub struct ZtfForcedPhot {
    #[serde(flatten)]
    pub fp_hist: FpHist,
    pub magpsf: Option<f32>,
    pub sigmapsf: Option<f32>,
    #[serde(rename = "psfFlux")]
    pub psf_flux: Option<f32>,
    #[serde(rename = "psfFluxErr")]
    pub psf_flux_err: Option<f32>,
    pub isdiffpos: Option<bool>,
    pub snr_psf: Option<f32>,
    pub band: Band,
}

impl TryFrom<FpHist> for ZtfForcedPhot {
    type Error = AlertError;
    fn try_from(fp_hist: FpHist) -> Result<Self, Self::Error> {
        let psf_flux_err = fp_hist
            .forcediffimfluxunc
            .ok_or(AlertError::MissingFluxPSF)?;

        let band = fid2band(fp_hist.fid)?;
        let magzpsci = fp_hist.magzpsci.ok_or(AlertError::MissingMagZPSci)?;
        let zp_scaling_factor = 10f64.powf((ZTF_ZP as f64 - magzpsci as f64) / 2.5);

        let (magpsf, sigmapsf, isdiffpos, snr_psf, psf_flux) = match fp_hist.forcediffimflux {
            Some(psf_flux) => {
                let psf_flux_abs = psf_flux.abs();
                if (psf_flux_abs / psf_flux_err) > SNT {
                    let (magpsf, sigmapsf) = flux2mag(psf_flux_abs, psf_flux_err, magzpsci);
                    (
                        Some(magpsf),
                        Some(sigmapsf),
                        Some(psf_flux > 0.0),
                        Some(psf_flux_abs / psf_flux_err),
                        Some((psf_flux as f64 * zp_scaling_factor) as f32),
                    )
                } else {
                    (
                        None,
                        None,
                        None,
                        None,
                        Some((psf_flux as f64 * zp_scaling_factor) as f32),
                    )
                }
            }
            _ => (None, None, None, None, None),
        };

        let psf_flux_err = (psf_flux_err as f64 * zp_scaling_factor) as f32;
        if !psf_flux_err.is_finite() || !psf_flux.is_none_or(f32::is_finite) {
            return Err(AlertError::NonFiniteFluxPSF);
        }

        Ok(ZtfForcedPhot {
            fp_hist,
            magpsf,
            sigmapsf,
            psf_flux,
            psf_flux_err: Some(psf_flux_err),
            isdiffpos,
            snr_psf,
            band,
        })
    }
}

impl ZtfForcedPhot {
    /// The fields ClickHouse stores; it computes the magnitudes, fluxes, SNR and band.
    pub fn stored(&self) -> &FpHist {
        &self.fp_hist
    }
}

impl TimeSeries for ZtfForcedPhot {
    fn time(&self) -> f64 {
        self.fp_hist.jd
    }
}

/// avro alert schema
#[serde_as]
#[skip_serializing_none]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, Default, AvroSchema, ToSchema)]
#[serde(default)]
pub struct Candidate {
    /// Observation Julian date at start of exposure [days].
    pub jd: f64,
    /// Filter ID (1=g; 2=R; 3=i).
    pub fid: i32,
    /// Processing ID for science image to facilitate archive retrieval.
    pub pid: i64,
    /// Expected 5-sigma mag limit in difference image based on global noise estimate [mag].
    pub diffmaglim: Option<f32>,
    /// Principal investigator attached to program ID.
    pub programpi: Option<String>,
    /// Program ID: encodes either public, collab, or caltech mode.
    pub programid: i32,
    /// Whether the exposure was a Target of Opportunity, as WINTER reports it.
    #[serde(deserialize_with = "deserialize_tooflag")]
    pub tooflag: bool,
    /// Candidate ID from operations DB.
    pub candid: i64,
    /// True when the difference is positive, the source brighter than the reference.
    #[serde(deserialize_with = "deserialize_isdiffpos")]
    pub isdiffpos: bool,
    /// Night ID.
    pub nid: Option<i32>,
    /// Readout channel ID [00 .. 63].
    pub rcid: Option<i32>,
    /// ZTF field ID.
    pub field: Option<i32>,
    /// Right Ascension of candidate; J2000 [deg].
    pub ra: f64,
    /// Declination of candidate; J2000 [deg].
    pub dec: f64,
    /// Magnitude from PSF-fit photometry [mag].
    pub magpsf: f32,
    /// 1-sigma uncertainty in magpsf [mag].
    pub sigmapsf: f32,
    /// Reduced chi-square for PSF-fit.
    pub chipsf: Option<f32>,
    /// Aperture mag using 14 pixel diameter aperture [mag].
    pub magap: Option<f32>,
    /// 1-sigma uncertainty in magap [mag].
    pub sigmagap: Option<f32>,
    /// Distance to nearest source in reference image PSF-catalog [pixels].
    pub distnr: Option<f32>,
    /// Magnitude of nearest source in reference image PSF-catalog [mag].
    pub magnr: Option<f32>,
    /// 1-sigma uncertainty in magnr [mag].
    pub sigmagnr: Option<f32>,
    /// DAOPhot chi parameter of nearest source in reference image PSF-catalog.
    pub chinr: Option<f32>,
    /// DAOPhot sharp parameter of nearest source in reference image PSF-catalog.
    pub sharpnr: Option<f32>,
    /// Local sky background estimate [DN].
    pub sky: Option<f32>,
    /// Full Width Half Max assuming a Gaussian core, from SExtractor [pixels].
    pub fwhm: Option<f32>,
    /// Star/Galaxy classification score from SExtractor.
    pub classtar: Option<f32>,
    /// Distance to nearest edge in image [pixels].
    pub mindtoedge: Option<f32>,
    /// Ratio: difffwhm / fwhm.
    pub seeratio: Option<f32>,
    /// Windowed profile RMS afloat major axis from SExtractor [pixels].
    pub aimage: Option<f32>,
    /// Windowed profile RMS afloat minor axis from SExtractor [pixels].
    pub bimage: Option<f32>,
    /// Ratio: aimage / bimage.
    pub elong: Option<f32>,
    /// Number of negative pixels in a 5 x 5 pixel stamp.
    pub nneg: Option<i32>,
    /// Number of prior-tagged bad pixels in a 5 x 5 pixel stamp.
    pub nbad: Option<i32>,
    /// RealBogus quality score from Random Forest classifier; range is 0 to 1 where closer to 1 is
    /// more reliable.
    pub rb: Option<f32>,
    /// Distance to nearest known solar system object if exists within 30 arcsec [arcsec].
    pub ssdistnr: Option<f32>,
    /// Magnitude of nearest known solar system object if exists within 30 arcsec (usually V-band
    /// from MPC archive) [mag].
    pub ssmagnr: Option<f32>,
    /// Name of nearest known solar system object if exists within 30 arcsec (from MPC archive).
    #[serde(deserialize_with = "deserialize_ssnamenr")]
    pub ssnamenr: Option<String>,
    /// Right Ascension of nearest source in reference image PSF-catalog; J2000 [deg].
    pub ranr: f64,
    /// Declination of nearest source in reference image PSF-catalog; J2000 [deg].
    pub decnr: f64,
    /// g-band PSF-fit magnitude of closest source from PS1 catalog; if exists within 30 arcsec
    /// [mag].
    pub sgmag1: Option<f32>,
    /// r-band PSF-fit magnitude of closest source from PS1 catalog; if exists within 30 arcsec
    /// [mag].
    pub srmag1: Option<f32>,
    /// i-band PSF-fit magnitude of closest source from PS1 catalog; if exists within 30 arcsec
    /// [mag].
    pub simag1: Option<f32>,
    /// z-band PSF-fit magnitude of closest source from PS1 catalog; if exists within 30 arcsec
    /// [mag].
    pub szmag1: Option<f32>,
    /// Star/Galaxy score of closest source from PS1 catalog; if exists within 30 arcsec:
    /// 0 <= sgscore <= 1 where closer to 1 implies higher likelihood of being a star.
    pub sgscore1: Option<f32>,
    /// Distance to closest source from PS1 catalog; if exists within 30 arcsec [arcsec].
    pub distpsnr1: Option<f32>,
    /// IPAC's count of earlier detections within 1.5" on the same field and readout
    /// channel, which differs from `properties.detection_history.n_pos`.
    pub ndethist: i32,
    /// Number of times input candidate position fell on any field and readout-channel going back to
    /// beginning of survey.
    pub ncovhist: i32,
    /// Earliest Julian date of epoch corresponding to ndethist [days].
    pub jdstarthist: Option<f64>,
    /// Peak-pixel signal-to-noise ratio in point source matched-filtered detection image.
    pub scorr: Option<f64>,
    /// g-band PSF-fit magnitude of second closest source from PS1 catalog; if exists within 30
    /// arcsec [mag].
    pub sgmag2: Option<f32>,
    /// r-band PSF-fit magnitude of second closest source from PS1 catalog; if exists within 30
    /// arcsec [mag].
    pub srmag2: Option<f32>,
    /// i-band PSF-fit magnitude of second closest source from PS1 catalog; if exists within 30
    /// arcsec [mag].
    pub simag2: Option<f32>,
    /// z-band PSF-fit magnitude of second closest source from PS1 catalog; if exists within 30
    /// arcsec [mag].
    pub szmag2: Option<f32>,
    /// Star/Galaxy score of second closest source from PS1 catalog; if exists within 30 arcsec:
    /// 0 <= sgscore <= 1 where closer to 1 implies higher likelihood of being a star.
    pub sgscore2: Option<f32>,
    /// Distance to second closest source from PS1 catalog; if exists within 30 arcsec [arcsec].
    pub distpsnr2: Option<f32>,
    /// g-band PSF-fit magnitude of third closest source from PS1 catalog; if exists within 30
    /// arcsec [mag].
    pub sgmag3: Option<f32>,
    /// r-band PSF-fit magnitude of third closest source from PS1 catalog; if exists within 30
    /// arcsec [mag].
    pub srmag3: Option<f32>,
    /// i-band PSF-fit magnitude of third closest source from PS1 catalog; if exists within 30
    /// arcsec [mag].
    pub simag3: Option<f32>,
    /// z-band PSF-fit magnitude of third closest source from PS1 catalog; if exists within 30
    /// arcsec [mag].
    pub szmag3: Option<f32>,
    /// Star/Galaxy score of third closest source from PS1 catalog; if exists within 30 arcsec:
    /// 0 <= sgscore <= 1 where closer to 1 implies higher likelihood of being a star.
    pub sgscore3: Option<f32>,
    /// Distance to third closest source from PS1 catalog; if exists within 30 arcsec [arcsec].
    pub distpsnr3: Option<f32>,
    /// Number of source matches from PS1 catalog falling within 30 arcsec.
    pub nmtchps: i32,
    /// Processing ID for reference image to facilitate archive retrieval.
    #[serde(deserialize_with = "deserialize_some")]
    pub rfid: Option<i64>,
    /// Observation Julian date of earliest exposure used to generate reference image [days].
    #[serde(deserialize_with = "deserialize_some")]
    pub jdstartref: Option<f64>,
    /// Observation Julian date of latest exposure used to generate reference image [days].
    #[serde(deserialize_with = "deserialize_some")]
    pub jdendref: Option<f64>,
    /// Number of frames (epochal images) used to generate reference image.
    #[serde(deserialize_with = "deserialize_some")]
    pub nframesref: Option<i32>,
    /// Ratio: D/stddev(D) on event position where D = difference image.
    pub dsnrms: Option<f32>,
    /// Ratio: S/stddev(S) on event position where S = image of convolution: D (x) PSF(D).
    pub ssnrms: Option<f32>,
    /// Difference of statistics: dsnrms - ssnrms.
    pub dsdiff: Option<f32>,
    /// Magnitude zero point for photometry estimates [mag].
    pub magzpsci: Option<f32>,
    /// Magnitude zero point uncertainty (in magzpsci) [mag].
    pub magzpsciunc: Option<f32>,
    /// RMS (deviation from average) in all differences between instrumental photometry and matched
    /// photometric calibrators from science image processing [mag].
    pub magzpscirms: Option<f32>,
    /// Magnitude zero point from median of all differences between instrumental photometry and
    /// matched photometric calibrators from science image processing [mag].
    pub zpmed: Option<f32>,
    /// Integration time of camera exposure [sec].
    pub exptime: Option<f32>,
    /// Deep-learning real/bogus score, 1 for real: the usual realness cut.
    pub drb: Option<f32>,

    /// Color coefficient from linear fit from photometric calibration of science image.
    pub clrcoeff: Option<f32>,
    /// Color coefficient uncertainty from linear fit (corresponding to clrcoeff).
    pub clrcounc: Option<f32>,
    /// Distance to closest source from Gaia DR1 catalog irrespective of magnitude; if exists within
    /// 90 arcsec [arcsec].
    pub neargaia: Option<f32>,
    /// Gaia (G-band) magnitude of closest source from Gaia DR1 catalog irrespective of magnitude;
    /// if exists within 90 arcsec [mag].
    pub maggaia: Option<f32>,
    /// Distance to closest source from Gaia DR1 catalog brighter than magnitude 14; if exists
    /// within 90 arcsec [arcsec].
    pub neargaiabright: Option<f32>,
    /// Gaia (G-band) magnitude of closest source from Gaia DR1 catalog brighter than magnitude 14;
    /// if exists within 90 arcsec [mag].
    pub maggaiabright: Option<f32>,
}

fn deserialize_isdiffpos_option<'de, D>(deserializer: D) -> Result<Option<bool>, D::Error>
where
    D: Deserializer<'de>,
{
    let value: serde_json::Value = Deserialize::deserialize(deserializer)?;
    match value {
        serde_json::Value::String(s) => {
            // if s is in t, T, true, True, "1"
            if s.eq_ignore_ascii_case("t")
                || s.eq_ignore_ascii_case("true")
                || s.eq_ignore_ascii_case("1")
            {
                Ok(Some(true))
            } else {
                Ok(Some(false))
            }
        }
        serde_json::Value::Number(n) => Ok(Some(
            n.as_i64().ok_or(serde::de::Error::custom(
                "Failed to convert isdiffpos to i64",
            ))? == 1,
        )),
        serde_json::Value::Bool(b) => Ok(Some(b)),
        _ => Ok(None),
    }
}

/// IPAC sends `["null", "int"]`; WINTER reports a boolean, so coerce to that.
///
/// A null means the exposure carried no ToO marking, which reads as not a ToO.
fn deserialize_tooflag<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    let value: serde_json::Value = Deserialize::deserialize(deserializer)?;
    Ok(match value {
        serde_json::Value::Number(n) => n.as_i64() == Some(1),
        serde_json::Value::Bool(b) => b,
        serde_json::Value::String(s) => {
            s == "1" || s.eq_ignore_ascii_case("t") || s.eq_ignore_ascii_case("true")
        }
        _ => false,
    })
}

fn deserialize_isdiffpos<'de, D>(deserializer: D) -> Result<bool, D::Error>
where
    D: Deserializer<'de>,
{
    deserialize_isdiffpos_option(deserializer).map(|x| x.unwrap())
}

pub fn deserialize_fp_hists<'de, D>(deserializer: D) -> Result<Option<Vec<ZtfForcedPhot>>, D::Error>
where
    D: Deserializer<'de>,
{
    let fp_hists = <Vec<FpHist> as Deserialize>::deserialize(deserializer)?
        .into_iter()
        .filter_map(|fp| ZtfForcedPhot::try_from(fp).ok())
        .collect();

    Ok(Some(fp_hists))
}

/// Plain in the IPAC schema, but missing from alerts stored before BOOM kept them.
fn deserialize_some<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    T::deserialize(deserializer).map(Some)
}

fn deserialize_ssnamenr<'de, D>(deserializer: D) -> Result<Option<String>, D::Error>
where
    D: Deserializer<'de>,
{
    // if the value is null, "null", "", return None
    let value: Option<String> = Deserialize::deserialize(deserializer)?;
    Ok(value.filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("null")))
}

#[serde_as]
#[skip_serializing_none]
#[serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, ToSchema)]
pub struct ZtfCandidate {
    #[serde(flatten)]
    pub candidate: Candidate,
    #[serde(rename = "psfFlux")]
    pub psf_flux: f32,
    #[serde(rename = "psfFluxErr")]
    pub psf_flux_err: f32,
    pub snr_psf: Option<f32>,
    #[serde(rename = "apFlux")]
    pub ap_flux: Option<f32>,
    #[serde(rename = "apFluxErr")]
    pub ap_flux_err: Option<f32>,
    pub snr_ap: Option<f32>,
    pub band: Band,
}

impl TryFrom<Candidate> for ZtfCandidate {
    type Error = AlertError;
    fn try_from(candidate: Candidate) -> Result<Self, Self::Error> {
        // here we add the flux, flux_err, snr fields
        let magpsf = candidate.magpsf;
        let sigmapsf = candidate.sigmapsf;
        let isdiffpos = candidate.isdiffpos;
        let band = fid2band(candidate.fid)?;

        let (psf_flux, psf_flux_err) = mag2flux(magpsf, sigmapsf, ZTF_ZP);
        let (ap_flux, ap_flux_err, snr_ap) = match (candidate.magap, candidate.sigmagap) {
            (Some(magap), Some(sigmagap)) => {
                let (flux, flux_err) = mag2flux(magap, sigmagap, ZTF_ZP);
                (Some(flux), Some(flux_err), Some(flux / flux_err))
            }
            _ => (None, None, None),
        };

        Ok(ZtfCandidate {
            candidate,
            psf_flux: if isdiffpos { psf_flux } else { -psf_flux },
            psf_flux_err,
            snr_psf: Some(psf_flux / psf_flux_err),
            ap_flux: ap_flux.map(|flux| if isdiffpos { flux } else { -flux }),
            ap_flux_err,
            snr_ap,
            band,
        })
    }
}

impl TryFrom<&ZtfCandidate> for ZtfPrvCandidate {
    type Error = AlertError;
    fn try_from(ztf_candidate: &ZtfCandidate) -> Result<Self, Self::Error> {
        Ok(ZtfPrvCandidate {
            prv_candidate: PrvCandidate {
                jd: ztf_candidate.candidate.jd,
                fid: ztf_candidate.candidate.fid,
                pid: ztf_candidate.candidate.pid,
                diffmaglim: ztf_candidate.candidate.diffmaglim,
                programpi: ztf_candidate.candidate.programpi.clone(),
                programid: ztf_candidate.candidate.programid,
                candid: Some(ztf_candidate.candidate.candid),
                isdiffpos: Some(ztf_candidate.candidate.isdiffpos),
                nid: ztf_candidate.candidate.nid,
                rcid: ztf_candidate.candidate.rcid,
                field: ztf_candidate.candidate.field,
                ra: Some(ztf_candidate.candidate.ra),
                dec: Some(ztf_candidate.candidate.dec),
                magpsf: Some(ztf_candidate.candidate.magpsf),
                sigmapsf: Some(ztf_candidate.candidate.sigmapsf),
                chipsf: ztf_candidate.candidate.chipsf,
                magap: ztf_candidate.candidate.magap,
                sigmagap: ztf_candidate.candidate.sigmagap,
                distnr: ztf_candidate.candidate.distnr,
                magnr: ztf_candidate.candidate.magnr,
                sigmagnr: ztf_candidate.candidate.sigmagnr,
                chinr: ztf_candidate.candidate.chinr,
                sharpnr: ztf_candidate.candidate.sharpnr,
                sky: ztf_candidate.candidate.sky,
                fwhm: ztf_candidate.candidate.fwhm,
                mindtoedge: ztf_candidate.candidate.mindtoedge,
                seeratio: ztf_candidate.candidate.seeratio,
                aimage: ztf_candidate.candidate.aimage,
                bimage: ztf_candidate.candidate.bimage,
                elong: ztf_candidate.candidate.elong,
                nneg: ztf_candidate.candidate.nneg,
                nbad: ztf_candidate.candidate.nbad,
                rb: ztf_candidate.candidate.rb,
                ssdistnr: ztf_candidate.candidate.ssdistnr,
                ssmagnr: ztf_candidate.candidate.ssmagnr,
                ssnamenr: ztf_candidate.candidate.ssnamenr.clone(),
                ranr: Some(ztf_candidate.candidate.ranr),
                decnr: Some(ztf_candidate.candidate.decnr),
                scorr: ztf_candidate.candidate.scorr,
                magzpsci: ztf_candidate.candidate.magzpsci,
            },
            psf_flux: Some(ztf_candidate.psf_flux),
            psf_flux_err: Some(ztf_candidate.psf_flux_err),
            snr_psf: ztf_candidate.snr_psf,
            ap_flux: ztf_candidate.ap_flux,
            ap_flux_err: ztf_candidate.ap_flux_err,
            snr_ap: ztf_candidate.snr_ap,
            band: ztf_candidate.band.clone(),
            drb: ztf_candidate.candidate.drb,
        })
    }
}

pub fn deserialize_candidate<'de, D>(deserializer: D) -> Result<ZtfCandidate, D::Error>
where
    D: Deserializer<'de>,
{
    let candidate: Candidate = Candidate::deserialize(deserializer)?;
    ZtfCandidate::try_from(candidate).map_err(serde::de::Error::custom)
}

#[derive(Debug, PartialEq, Clone, Deserialize, Serialize)]
pub struct ZtfRawAvroAlert {
    pub schemavsn: String,
    pub publisher: String,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candid: i64,
    #[serde(deserialize_with = "deserialize_candidate")]
    pub candidate: ZtfCandidate,
    #[serde(deserialize_with = "deserialize_prv_candidates")]
    pub prv_candidates: Option<Vec<ZtfPrvCandidate>>,
    // Absent from schemas before 4.0 (alerts up to mid-2023).
    #[serde(default, deserialize_with = "deserialize_fp_hists")]
    pub fp_hists: Option<Vec<ZtfForcedPhot>>,
    #[serde(
        rename = "cutoutScience",
        deserialize_with = "deserialize_cutout_as_bytes"
    )]
    pub cutout_science: Vec<u8>,
    #[serde(
        rename = "cutoutTemplate",
        deserialize_with = "deserialize_cutout_as_bytes"
    )]
    pub cutout_template: Vec<u8>,
    #[serde(
        rename = "cutoutDifference",
        deserialize_with = "deserialize_cutout_as_bytes"
    )]
    pub cutout_difference: Vec<u8>,
}

pub fn deserialize_cutout_as_bytes<'de, D>(deserializer: D) -> Result<Vec<u8>, D::Error>
where
    D: Deserializer<'de>,
{
    let cutout: Option<Cutout> = Option::deserialize(deserializer)?;
    // if cutout is None, return an error
    match cutout {
        None => Err(serde::de::Error::custom("Missing cutout data")),
        Some(cutout) => Ok(cutout.stamp_data),
    }
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize, ToSchema, Default)]
pub struct ZtfAliases {
    #[serde(rename = "LSST")]
    pub lsst: Vec<String>,
    #[serde(rename = "DECAM")]
    pub decam: Vec<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct ZtfObject {
    #[serde(rename = "_id")]
    pub object_id: String,
    pub prv_candidates: Vec<ZtfPrvCandidate>,
    #[serde(default)]
    pub prv_nondetections: Vec<ZtfPrvCandidate>,
    pub fp_hists: Vec<ZtfForcedPhot>,
    pub cross_matches: Option<HashMap<String, Vec<Document>>>,
    /// `None` when host association is disabled in the config.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_galaxy: Option<HostGalaxyAssociation>,
    pub aliases: Option<ZtfAliases>,
    pub coordinates: Coordinates,
    pub created_at: f64,
    pub updated_at: f64,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct ZtfAlert {
    #[serde(rename = "_id")]
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: ZtfCandidate,
    pub coordinates: Coordinates,
    pub created_at: f64,
    pub updated_at: f64,
}

#[derive(Deserialize, Serialize)]
struct AlertAuxForUpdate {
    #[serde(default)]
    pub prv_candidates: Vec<LightcurveJdOnly>,
    #[serde(default)]
    pub prv_nondetections: Vec<LightcurveJdOnly>,
    #[serde(default)]
    pub fp_hists: Vec<LightcurveJdOnly>,
    pub version: Option<i32>,
}

pub struct ZtfAlertWorker {
    xmatch_configs: Vec<conf::CatalogXmatchConfig>,
    host_galaxy_config: HostGalaxyConfig,
    db: mongodb::Database,
    alert_collection: mongodb::Collection<ZtfAlert>,
    alert_aux_collection: mongodb::Collection<ZtfObject>,
    alert_cutout_storage: CutoutStorage,
    alert_aux_collection_update: mongodb::Collection<AlertAuxForUpdate>,
    schema_cache: SchemaCache,
    lsst_alert_aux_collection: mongodb::Collection<Document>,
    decam_alert_aux_collection: mongodb::Collection<Document>,
    /// `None` when ClickHouse is not configured.
    photometry: Option<PhotometryWriter>,
}

/// The points [`ZtfAlertWorker::upsert_aux`] added to aux.
#[derive(Debug, PartialEq)]
pub enum AuxPointsAdded {
    /// Possibly all of them: the object was new, or the fallback update merged
    /// in the database without saying which points were new.
    All,
    /// Those with these `jd`s (as bits), per series: prv_candidates,
    /// prv_nondetections, fp_hists.
    Only([HashSet<u64>; 3]),
}

impl AuxPointsAdded {
    fn keep<T: TimeSeries>(&self, series: usize, points: Vec<T>) -> Vec<T> {
        match self {
            Self::All => points,
            Self::Only(jds) => points
                .into_iter()
                .filter(|p| jds[series].contains(&p.time().to_bits()))
                .collect(),
        }
    }
}

/// The `jd`s of the points a prepared update pushes.
fn pushed_jds(prepared: &(Vec<Document>, bool)) -> HashSet<u64> {
    prepared
        .0
        .iter()
        .filter_map(|point| point.get_f64("jd").ok())
        .map(f64::to_bits)
        .collect()
}

/// An object's ClickHouse rows for each of [`ZTF_TABLES`], in that order.
pub fn photometry_rows(
    object_id: &str,
    version: u64,
    prv_candidates: &[ZtfPrvCandidate],
    prv_nondetections: &[ZtfPrvCandidate],
    fp_hists: &[ZtfForcedPhot],
) -> Result<Vec<Vec<u8>>, serde_json::Error> {
    Ok(vec![
        photometry::encode_rows(
            object_id,
            version,
            prv_candidates.iter().map(ZtfPrvCandidate::stored),
        )?,
        photometry::encode_rows(
            object_id,
            version,
            prv_nondetections.iter().map(ZtfPrvCandidate::stored),
        )?,
        photometry::encode_rows(
            object_id,
            version,
            fp_hists.iter().map(ZtfForcedPhot::stored),
        )?,
    ])
}

impl ZtfAlertWorker {
    #[instrument(skip_all)]
    fn split_prv_candidates(
        &self,
        prv_candidates: Vec<ZtfPrvCandidate>,
    ) -> (Vec<ZtfPrvCandidate>, Vec<ZtfPrvCandidate>) {
        // we split the prv_candidates into detections and non-detections
        let (new_prv_candidates, prv_nondetections): (Vec<ZtfPrvCandidate>, Vec<ZtfPrvCandidate>) =
            prv_candidates
                .into_iter()
                .partition(|p| p.prv_candidate.magpsf.is_some());

        (new_prv_candidates, prv_nondetections)
    }

    #[instrument(skip(self), err)]
    async fn get_survey_matches(&self, ra: f64, dec: f64) -> Result<ZtfAliases, AlertError> {
        let lsst_matches = self
            .get_matches(
                ra,
                dec,
                lsst::LSST_DEC_RANGE,
                ZTF_LSST_XMATCH_RADIUS,
                &self.lsst_alert_aux_collection,
            )
            .await?;

        let decam_matches = self
            .get_matches(
                ra,
                dec,
                decam::DECAM_DEC_RANGE,
                ZTF_DECAM_XMATCH_RADIUS,
                &self.decam_alert_aux_collection,
            )
            .await?;
        Ok(ZtfAliases {
            lsst: lsst_matches,
            decam: decam_matches,
        })
    }

    async fn get_existing_aux(
        &self,
        object_id: &str,
    ) -> Result<Option<AlertAuxForUpdate>, AlertError> {
        let result = self
            .alert_aux_collection_update
            .find_one(doc! { "_id": object_id })
            .projection(
                doc! { "prv_candidates.jd": 1, "prv_nondetections.jd": 1, "fp_hists.jd": 1, "version": 1 },
            )
            .await
            .inspect_err(as_error!())?;
        Ok(result)
    }

    #[instrument(
        skip(self, prv_candidates, prv_nondetections, fp_hists, survey_matches),
        err
    )]
    async fn update_aux_fallback(
        &mut self,
        object_id: &str,
        prv_candidates: &Vec<ZtfPrvCandidate>,
        prv_nondetections: &Vec<ZtfPrvCandidate>,
        fp_hists: &Vec<ZtfForcedPhot>,
        survey_matches: &Option<ZtfAliases>,
        now: f64,
    ) -> Result<(), AlertError> {
        Self::db_only_aux_update(
            object_id,
            doc! {
                "prv_candidates": update_timeseries_op("prv_candidates", "jd", &mongify_vec(prv_candidates)),
                "prv_nondetections": update_timeseries_op("prv_nondetections", "jd", &mongify_vec(prv_nondetections)),
                "fp_hists": update_timeseries_op("fp_hists", "jd", &mongify_vec(fp_hists)),
            },
            survey_matches,
            now,
            &self.alert_aux_collection,
        )
        .await
    }

    #[instrument(skip(
        self,
        prv_candidates,
        prv_nondetections,
        fp_hists,
        survey_matches,
        existing_alert_aux
    ))]
    async fn update_aux_inner(
        &mut self,
        object_id: &str,
        prv_candidates: &Vec<ZtfPrvCandidate>,
        prv_nondetections: &Vec<ZtfPrvCandidate>,
        fp_hists: &Vec<ZtfForcedPhot>,
        survey_matches: &Option<ZtfAliases>,
        now: f64,
        existing_alert_aux: &AlertAuxForUpdate,
    ) -> Result<[HashSet<u64>; 3], AlertError> {
        let current_version = existing_alert_aux.version;

        let prepared_prv_candidates = ZtfPrvCandidate::prepare_timeseries_update(
            prv_candidates,
            &existing_alert_aux.prv_candidates,
            "prv_candidates",
        )?;

        let prepared_prv_nondetections = ZtfPrvCandidate::prepare_timeseries_update(
            prv_nondetections,
            &existing_alert_aux.prv_nondetections,
            "prv_nondetections",
        )?;

        let prepared_fp_hists = ZtfForcedPhot::prepare_timeseries_update(
            fp_hists,
            &existing_alert_aux.fp_hists,
            "fp_hists",
        )?;

        let pushed = [
            pushed_jds(&prepared_prv_candidates),
            pushed_jds(&prepared_prv_nondetections),
            pushed_jds(&prepared_fp_hists),
        ];

        let mut push_updates = Document::new();
        Self::add_to_push_aux_update(&mut push_updates, "prv_candidates", prepared_prv_candidates);
        Self::add_to_push_aux_update(
            &mut push_updates,
            "prv_nondetections",
            prepared_prv_nondetections,
        );
        Self::add_to_push_aux_update(&mut push_updates, "fp_hists", prepared_fp_hists);

        Self::finalize_aux_update(
            object_id,
            push_updates,
            survey_matches,
            current_version,
            now,
            &self.alert_aux_collection,
            Document::new(),
        )
        .await?;
        Ok(pushed)
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn upsert_aux(
        &mut self,
        object_id: &str,
        ra: f64,
        dec: f64,
        prv_candidates: Vec<ZtfPrvCandidate>,
        prv_nondetections: Vec<ZtfPrvCandidate>,
        fp_hists: Vec<ZtfForcedPhot>,
        now: f64,
    ) -> Result<AuxPointsAdded, AlertError> {
        let survey_matches = Some(
            self.get_survey_matches(ra, dec)
                .await
                .inspect_err(as_error!())?,
        );
        let is_sso = prv_candidates
            .last()
            .is_some_and(|p| p.prv_candidate.ssnamenr.is_some());
        if let Some(id) = survey_matches
            .as_ref()
            .and_then(|a| a.lsst.first())
            .filter(|_| !is_sso)
        {
            self.link_counterpart(
                &self.lsst_alert_aux_collection,
                id,
                object_id,
                "ZTF",
                "DECAM",
            )
            .await
            .inspect_err(as_error!())?;
        }

        let existing_alert_aux = self.get_existing_aux(object_id).await?;

        if let Some(existing) = existing_alert_aux {
            return self
                .update_aux(
                    object_id,
                    &prv_candidates,
                    &prv_nondetections,
                    &fp_hists,
                    &survey_matches,
                    now,
                    &existing,
                )
                .await
                .inspect_err(as_error!());
        }

        let xmatches = xmatch(
            ra,
            dec,
            object_id,
            &Survey::Ztf,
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
            &Survey::Ztf,
            object_id,
            &self.db,
        )
        .await;
        let obj = ZtfObject {
            object_id: object_id.to_string(),
            prv_candidates,
            prv_nondetections,
            fp_hists,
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
                object_id,
                &obj.prv_candidates,
                &obj.prv_nondetections,
                &obj.fp_hists,
                &obj.aliases,
                now,
            )
            .await
            .inspect_err(as_error!())?;
        } else {
            result.inspect_err(as_error!())?;
        }
        Ok(AuxPointsAdded::All)
    }

    async fn update_aux(
        &mut self,
        object_id: &str,
        prv_candidates: &Vec<ZtfPrvCandidate>,
        prv_nondetections: &Vec<ZtfPrvCandidate>,
        fp_hists: &Vec<ZtfForcedPhot>,
        survey_matches: &Option<ZtfAliases>,
        now: f64,
        existing_alert_aux: &AlertAuxForUpdate,
    ) -> Result<AuxPointsAdded, AlertError> {
        match self
            .update_aux_inner(
                object_id,
                prv_candidates,
                prv_nondetections,
                fp_hists,
                survey_matches,
                now,
                existing_alert_aux,
            )
            .await
        {
            Ok(pushed) => Ok(AuxPointsAdded::Only(pushed)),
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
                    prv_nondetections,
                    fp_hists,
                    survey_matches,
                    now,
                )
                .await?;
                Ok(AuxPointsAdded::All)
            }
        }
    }
}

#[async_trait::async_trait]
impl AlertWorker for ZtfAlertWorker {
    #[instrument(err)]
    async fn new(config_path: &str) -> Result<ZtfAlertWorker, AlertWorkerError> {
        let config = AppConfig::from_path(config_path)?;

        let xmatch_configs = config
            .crossmatch
            .get(&Survey::Ztf)
            .cloned()
            .unwrap_or_default();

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
            .build_cutout_storage(&Survey::Ztf)
            .await
            .inspect_err(as_error!("failed to create cutout storage"))?;
        let alert_aux_collection_update = db.collection(&ALERT_AUX_COLLECTION);

        let lsst_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&lsst::ALERT_AUX_COLLECTION);

        let decam_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&decam::ALERT_AUX_COLLECTION);

        let worker = ZtfAlertWorker {
            xmatch_configs,
            host_galaxy_config: config.host_galaxy.clone(),
            db,
            alert_collection,
            alert_aux_collection,
            alert_cutout_storage,
            schema_cache: SchemaCache::default(),
            lsst_alert_aux_collection,
            decam_alert_aux_collection,
            alert_aux_collection_update,
            photometry: PhotometryWriter::spawn(&config.clickhouse, &ZTF_TABLES),
        };
        Ok(worker)
    }

    fn survey() -> Survey {
        Survey::Ztf
    }

    fn output_queue_name(&self) -> String {
        format!("{}_alerts_enrichment_queue", ZtfAlertWorker::survey())
    }

    #[instrument(skip_all, err)]
    async fn process_alert(&mut self, avro_bytes: &[u8]) -> Result<ProcessAlertStatus, AlertError> {
        let now = Time::now().to_jd();
        let mut avro_alert: ZtfRawAvroAlert = self
            .schema_cache
            .alert_from_avro_bytes(avro_bytes)
            .inspect_err(as_error!())?;

        let candid = avro_alert.candid;
        let object_id = avro_alert.object_id;
        let ra = avro_alert.candidate.candidate.ra;
        let dec = avro_alert.candidate.candidate.dec;

        let candidate: ZtfCandidate = avro_alert.candidate;

        let prv_candidates = avro_alert.prv_candidates.take().unwrap_or_default();
        let (mut prv_candidates, mut prv_nondetections) = self.split_prv_candidates(prv_candidates);
        let mut fp_hists = avro_alert.fp_hists.take().unwrap_or_default();

        // Add the current candidate as the last point in the prv_candidates, if it's not already there (based on jd)
        if !prv_candidates
            .iter()
            .any(|pc| pc.prv_candidate.jd == candidate.candidate.jd)
        {
            prv_candidates.push(ZtfPrvCandidate::try_from(&candidate)?);
        }

        // Sort and deduplicate time series data by jd
        ZtfPrvCandidate::sanitize_timeseries(&mut prv_candidates);
        ZtfPrvCandidate::sanitize_timeseries(&mut prv_nondetections);
        ZtfForcedPhot::sanitize_timeseries(&mut fp_hists);

        let alert = ZtfAlert {
            candid,
            object_id: object_id.clone(),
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

        // Aux takes the points, so ClickHouse needs its own copy.
        let for_clickhouse = self.photometry.as_ref().map(|_| {
            (
                prv_candidates.clone(),
                prv_nondetections.clone(),
                fp_hists.clone(),
            )
        });

        let added = self
            .upsert_aux(
                &object_id,
                ra,
                dec,
                prv_candidates,
                prv_nondetections,
                fp_hists,
                now,
            )
            .await?;

        // Only the points aux added, so ClickHouse gets each point once, as aux did.
        let photometry_rows = for_clickhouse.and_then(|(detections, nondetections, forced)| {
            photometry_rows(
                &object_id,
                photometry::version_now(),
                &added.keep(0, detections),
                &added.keep(1, nondetections),
                &added.keep(2, forced),
            )
            .inspect_err(as_error!("failed to encode photometry for clickhouse"))
            .ok()
        });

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

        if let (ProcessAlertStatus::Added(_), Some(writer), Some(rows)) =
            (&status, &self.photometry, photometry_rows)
        {
            if rows.iter().any(|table| !table.is_empty()) {
                writer.send(rows);
            }
        }

        Ok(status)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::alert::base::get_schema_and_startidx;
    use crate::clickhouse::{
        schema::{ZTF_FP_HISTS, ZTF_PRV_CANDIDATES, ZTF_PRV_NONDETECTIONS},
        ClickhouseClient, Table,
    };
    use crate::utils::{
        enums::Survey,
        testing::{
            assert_update_aux_branches_and_fallback, drop_alert_from_collections, ztf_alert_worker,
            AlertRandomizer, AuxBranchSnapshot, AuxUpdateBranchTestAdapter, TEST_CONFIG_FILE,
        },
    };
    use apache_avro::{from_value, types::Value, Reader};

    fn read_test_alert_value() -> Value {
        let avro_bytes = std::fs::read("tests/data/alerts/ztf/2695378462115010012.avro").unwrap();
        Reader::new(&avro_bytes[..])
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
    }

    fn corrupt_first_point(alert: &mut Value, series: &str, field: &str, corrupt: f32) {
        let Value::Record(fields) = alert else {
            panic!()
        };
        let (_, Value::Union(_, points)) =
            fields.iter_mut().find(|(name, _)| name == series).unwrap()
        else {
            panic!()
        };
        let Value::Array(points) = points.as_mut() else {
            panic!()
        };
        let Value::Record(point) = &mut points[0] else {
            panic!()
        };
        let (_, value) = point.iter_mut().find(|(name, _)| name == field).unwrap();
        *value = Value::Union(1, Box::new(Value::Float(corrupt)));
    }

    struct ZtfPrvLightcurveGen {
        template: ZtfPrvCandidate,
        next_candid: i64,
    }

    impl ZtfPrvLightcurveGen {
        fn new(template: ZtfPrvCandidate, first_candid: i64) -> Self {
            Self {
                template,
                next_candid: first_candid,
            }
        }

        fn at_jd(&mut self, jd: f64) -> ZtfPrvCandidate {
            let mut candidate = self.template.clone();
            candidate.prv_candidate.jd = jd;
            candidate.prv_candidate.candid = Some(self.next_candid);
            self.next_candid += 1;
            candidate
        }
    }

    struct ZtfFpLightcurveGen {
        template: ZtfForcedPhot,
        next_pid: i64,
    }

    impl ZtfFpLightcurveGen {
        fn new(template: ZtfForcedPhot, first_pid: i64) -> Self {
            Self {
                template,
                next_pid: first_pid,
            }
        }

        fn at_jd(&mut self, jd: f64) -> ZtfForcedPhot {
            let mut fp = self.template.clone();
            fp.fp_hist.jd = jd;
            fp.fp_hist.pid = self.next_pid;
            self.next_pid += 1;
            fp
        }
    }

    async fn seed_ztf_alert(worker: &mut ZtfAlertWorker) -> (i64, String, ZtfRawAvroAlert) {
        let (candid, object_id, _ra, _dec, bytes_content) =
            AlertRandomizer::new_randomized(Survey::Ztf).get().await;

        let parsed_alert: ZtfRawAvroAlert = worker
            .schema_cache
            .alert_from_avro_bytes(&bytes_content)
            .unwrap();

        let status = worker.process_alert(&bytes_content).await.unwrap();
        assert_eq!(status, ProcessAlertStatus::Added(candid));
        (candid, object_id, parsed_alert)
    }

    async fn load_aux(worker: &ZtfAlertWorker, object_id: &str) -> AlertAuxForUpdate {
        worker.get_existing_aux(object_id).await.unwrap().unwrap()
    }

    async fn set_aux_fields(worker: &ZtfAlertWorker, object_id: &str, set_doc: Document) {
        worker
            .alert_aux_collection
            .update_one(doc! { "_id": object_id }, doc! { "$set": set_doc })
            .await
            .unwrap();
    }

    async fn apply_update(
        worker: &mut ZtfAlertWorker,
        object_id: &str,
        prv_candidates: Vec<ZtfPrvCandidate>,
        prv_nondetections: Vec<ZtfPrvCandidate>,
        fp_hists: Vec<ZtfForcedPhot>,
        survey_matches: &Option<ZtfAliases>,
        existing_aux: &AlertAuxForUpdate,
    ) {
        worker
            .update_aux(
                object_id,
                &prv_candidates,
                &prv_nondetections,
                &fp_hists,
                survey_matches,
                Time::now().to_jd(),
                existing_aux,
            )
            .await
            .unwrap();
    }

    struct ZtfAuxBranchAdapter {
        det_gen: ZtfPrvLightcurveGen,
        nondet_gen: ZtfPrvLightcurveGen,
        fp_gen: ZtfFpLightcurveGen,
    }

    #[async_trait::async_trait]
    impl AuxUpdateBranchTestAdapter for ZtfAuxBranchAdapter {
        type Worker = ZtfAlertWorker;
        type ExistingAux = AlertAuxForUpdate;
        type SurveyMatches = Option<ZtfAliases>;
        type Updates = (
            Vec<ZtfPrvCandidate>,
            Vec<ZtfPrvCandidate>,
            Vec<ZtfForcedPhot>,
        );

        async fn load_existing(&self, worker: &Self::Worker, object_id: &str) -> Self::ExistingAux {
            load_aux(worker, object_id).await
        }

        fn snapshot(&self, existing_aux: &Self::ExistingAux) -> AuxBranchSnapshot {
            AuxBranchSnapshot {
                series: vec![
                    existing_aux.prv_candidates.clone(),
                    existing_aux.prv_nondetections.clone(),
                    existing_aux.fp_hists.clone(),
                ],
                version: existing_aux.version,
            }
        }

        fn survey_matches(&self) -> Self::SurveyMatches {
            Some(ZtfAliases::default())
        }

        fn empty_updates(&self) -> Self::Updates {
            (vec![], vec![], vec![])
        }

        fn updates_at_jds(&mut self, jds: &[f64]) -> Self::Updates {
            assert_eq!(jds.len(), 3);
            (
                vec![self.det_gen.at_jd(jds[0])],
                vec![self.nondet_gen.at_jd(jds[1])],
                vec![self.fp_gen.at_jd(jds[2])],
            )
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
                    "prv_nondetections": vec![
                        doc! { "jd": 4.0 },
                        doc! { "jd": 3.0 },
                        doc! { "jd": 3.0 },
                    ],
                    "fp_hists": vec![
                        doc! { "jd": 6.0 },
                        doc! { "jd": 5.0 },
                        doc! { "jd": 5.0 },
                    ],
                },
            )
            .await;
        }

        fn expected_repaired_jds(&self) -> Vec<Vec<f64>> {
            vec![vec![1.0, 2.0], vec![3.0, 4.0], vec![5.0, 6.0]]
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
            vec![vec![1.0], vec![3.0, 4.0], vec![5.0, 6.0]]
        }

        async fn apply_update(
            &self,
            worker: &mut Self::Worker,
            object_id: &str,
            updates: Self::Updates,
            survey_matches: &Self::SurveyMatches,
            existing_aux: &Self::ExistingAux,
        ) {
            let (prv_candidates, prv_nondetections, fp_hists) = updates;
            apply_update(
                worker,
                object_id,
                prv_candidates,
                prv_nondetections,
                fp_hists,
                survey_matches,
                existing_aux,
            )
            .await;
        }
    }

    #[tokio::test]
    async fn test_ztf_alert_from_avro_bytes() {
        let mut alert_worker = ztf_alert_worker().await;

        let (candid, object_id, ra, dec, bytes_content) =
            AlertRandomizer::new_randomized(Survey::Ztf).get().await;
        let avro_alert = alert_worker
            .schema_cache
            .alert_from_avro_bytes(&bytes_content);
        assert!(avro_alert.is_ok());

        // validate the alert
        let avro_alert: ZtfRawAvroAlert = avro_alert.unwrap();
        assert_eq!(avro_alert.schemavsn, "4.02");
        assert_eq!(avro_alert.publisher, "ZTF (www.ztf.caltech.edu)");
        assert_eq!(avro_alert.object_id, object_id);
        assert_eq!(avro_alert.candid, candid);

        assert_eq!(avro_alert.candidate.candidate.ra, ra);
        assert_eq!(avro_alert.candidate.candidate.dec, dec);
        assert!((avro_alert.candidate.psf_flux / -3957191.6 - 1.0).abs() < 1e-5);
        assert!((avro_alert.candidate.psf_flux_err / 55887.786 - 1.0).abs() < 1e-5);
        assert!(
            (avro_alert.candidate.snr_psf.unwrap()
                - avro_alert.candidate.psf_flux.abs() / avro_alert.candidate.psf_flux_err)
                .abs()
                < 1e-6
        );
        assert!((avro_alert.candidate.ap_flux.unwrap() / -3650897.6 - 1.0).abs() < 1e-5);
        assert!((avro_alert.candidate.ap_flux_err.unwrap() / 24546.988 - 1.0).abs() < 1e-5);
        assert!(
            (avro_alert.candidate.snr_ap.unwrap()
                - avro_alert.candidate.ap_flux.unwrap().abs()
                    / avro_alert.candidate.ap_flux_err.unwrap())
            .abs()
                < 1e-6
        );
        assert_eq!(avro_alert.candidate.band, Band::R);

        // let's also verify that we can recover the original magpsf and sigmapsf from the flux and flux_err for the detection
        let (magpsf, sigmapsf) = flux2mag(
            avro_alert.candidate.psf_flux.abs(),
            avro_alert.candidate.psf_flux_err,
            ZTF_ZP,
        );
        assert!((magpsf - avro_alert.candidate.candidate.magpsf).abs() < 1e-5);
        assert!((sigmapsf - avro_alert.candidate.candidate.sigmapsf).abs() < 1e-6);

        // validate the prv_candidates
        let prv_candidates = avro_alert.clone().prv_candidates;
        assert!(!prv_candidates.is_none());

        let prv_candidates = prv_candidates.unwrap();
        assert_eq!(prv_candidates.len(), 10);

        let non_detection = prv_candidates.get(0).unwrap();
        assert_eq!(non_detection.prv_candidate.magpsf.is_none(), true);
        assert_eq!(non_detection.prv_candidate.diffmaglim.is_some(), true);

        let detection = prv_candidates.get(1).unwrap();
        assert_eq!(detection.prv_candidate.magpsf.is_some(), true);
        assert_eq!(detection.prv_candidate.sigmapsf.is_some(), true);
        assert_eq!(detection.prv_candidate.diffmaglim.is_some(), true);
        assert_eq!(detection.prv_candidate.isdiffpos.is_some(), true);
        assert!(
            (detection.snr_psf.unwrap()
                - detection.psf_flux.unwrap().abs() / detection.psf_flux_err.unwrap())
            .abs()
                < 1e-6
        );
        assert!(
            (detection.snr_ap.unwrap()
                - detection.ap_flux.unwrap().abs() / detection.ap_flux_err.unwrap())
            .abs()
                < 1e-6
        );

        // let's also verify that we can recover the original magpsf and sigmapsf from the flux and flux_err for the detection
        let (magpsf, sigmapsf) = flux2mag(
            detection.psf_flux.unwrap(),
            detection.psf_flux_err.unwrap(),
            ZTF_ZP,
        );
        assert!((magpsf - detection.prv_candidate.magpsf.unwrap()).abs() < 1e-5);
        assert!((sigmapsf - detection.prv_candidate.sigmapsf.unwrap()).abs() < 1e-6);

        // validate the fp_hists
        let fp_hists = avro_alert.clone().fp_hists;
        assert!(fp_hists.is_some());

        let fp_hists = fp_hists.unwrap();
        assert_eq!(fp_hists.len(), 10);

        // at the moment, negative fluxes should yield detections,
        // but with isdiffpos = false
        let fp_negative_det = fp_hists.get(0).unwrap();
        assert!((fp_negative_det.magpsf.unwrap() - 15.949999).abs() < 1e-6);
        assert!((fp_negative_det.sigmapsf.unwrap() - 0.002316).abs() < 1e-6);
        assert!((fp_negative_det.fp_hist.diffmaglim.unwrap() - 20.4005).abs() < 1e-6);
        assert_eq!(fp_negative_det.isdiffpos.unwrap(), false);
        assert!(
            (fp_negative_det.snr_psf.unwrap()
                / (fp_negative_det.psf_flux.unwrap().abs()
                    / fp_negative_det.psf_flux_err.unwrap())
                - 1.0)
                .abs()
                < 1e-6
        );
        assert!((fp_negative_det.fp_hist.jd - 2460447.920278).abs() < 1e-6);
        assert_eq!(fp_negative_det.band, Band::G);
        // let's verify that the psf_flux is negative AND that we can recover the original magpsf and sigmapsf from the flux and flux_err
        assert!(fp_negative_det.psf_flux.unwrap() < 0.0);
        let (magpsf, sigmapsf) = flux2mag(
            -fp_negative_det.psf_flux.unwrap(),
            fp_negative_det.psf_flux_err.unwrap(),
            ZTF_ZP,
        );
        assert!((magpsf - 15.949999).abs() < 1e-5);
        assert!((sigmapsf - 0.002316).abs() < 1e-6);
        // let's also verify that forcediffimflux(unc) converts to psfFlux(Err) correctly
        let zp_scaling_factor =
            10f64.powf((ZTF_ZP as f64 - fp_negative_det.fp_hist.magzpsci.unwrap() as f64) / 2.5);
        let expected_flux =
            (fp_negative_det.fp_hist.forcediffimflux.unwrap() as f64 * zp_scaling_factor) as f32;
        let expected_flux_err =
            (fp_negative_det.fp_hist.forcediffimfluxunc.unwrap() as f64 * zp_scaling_factor) as f32;
        assert!(
            (expected_flux - fp_negative_det.psf_flux.unwrap()).abs() < 1e-6,
            "Expected flux: {}, PSF flux: {}",
            expected_flux,
            fp_negative_det.psf_flux.unwrap()
        );
        assert!(
            (expected_flux_err - fp_negative_det.psf_flux_err.unwrap()).abs() < 1e-6,
            "Expected flux err: {}, PSF flux err: {}",
            expected_flux_err,
            fp_negative_det.psf_flux_err.unwrap()
        );

        let fp_positive_det = fp_hists.get(9).unwrap();
        assert!((fp_positive_det.magpsf.unwrap() - 20.801506).abs() < 1e-6);
        assert!((fp_positive_det.sigmapsf.unwrap() - 0.3616859).abs() < 1e-6);
        assert!((fp_positive_det.fp_hist.diffmaglim.unwrap() - 19.7873).abs() < 1e-6);
        assert_eq!(fp_positive_det.isdiffpos.is_some(), true);
        assert!(
            (fp_positive_det.snr_psf.unwrap()
                / (fp_positive_det.psf_flux.unwrap().abs()
                    / fp_positive_det.psf_flux_err.unwrap())
                - 1.0)
                .abs()
                < 1e-6
        );
        assert!((fp_positive_det.fp_hist.jd - 2460420.9637616).abs() < 1e-6);
        assert_eq!(fp_positive_det.band, Band::G);
        // let's verify that the psf_flux is positive AND that we can recover the original magpsf and sigmapsf from the flux and flux_err
        assert!(fp_positive_det.psf_flux.unwrap() > 0.0);
        let (magpsf, sigmapsf) = flux2mag(
            fp_positive_det.psf_flux.unwrap(),
            fp_positive_det.psf_flux_err.unwrap(),
            ZTF_ZP,
        );
        assert!((magpsf - 20.801506).abs() < 1e-5);
        assert!((sigmapsf - 0.3616859).abs() < 1e-6);
        let zp_scaling_factor =
            10f64.powf((ZTF_ZP as f64 - fp_positive_det.fp_hist.magzpsci.unwrap() as f64) / 2.5);
        let expected_flux =
            (fp_positive_det.fp_hist.forcediffimflux.unwrap() as f64 * zp_scaling_factor) as f32;
        let expected_flux_err =
            (fp_positive_det.fp_hist.forcediffimfluxunc.unwrap() as f64 * zp_scaling_factor) as f32;
        assert!(
            (expected_flux - fp_positive_det.psf_flux.unwrap()).abs() < 1e-6,
            "Expected flux: {}, PSF flux: {}",
            expected_flux,
            fp_positive_det.psf_flux.unwrap()
        );
        assert!(
            (expected_flux_err - fp_positive_det.psf_flux_err.unwrap()).abs() < 1e-6,
            "Expected flux err: {}, PSF flux err: {}",
            expected_flux_err,
            fp_positive_det.psf_flux_err.unwrap()
        );

        // validate the cutouts
        assert_eq!(avro_alert.cutout_science.len(), 13107);
        assert_eq!(avro_alert.cutout_template.len(), 12410);
        assert_eq!(avro_alert.cutout_difference.len(), 14878);
    }

    #[tokio::test]
    async fn test_process_alert_includes_current_candidate_in_prv_candidates() {
        let mut worker = ztf_alert_worker().await;

        let (candid, object_id, parsed_alert) = seed_ztf_alert(&mut worker).await;
        let jd = parsed_alert.candidate.candidate.jd;

        let aux = worker
            .alert_aux_collection
            .find_one(doc! { "_id": &object_id })
            .await
            .unwrap()
            .expect("alert aux should exist after processing");

        assert!(
            aux.prv_candidates.iter().any(|pc| {
                pc.prv_candidate.candid == Some(candid) && (pc.prv_candidate.jd - jd).abs() < 1e-9
            }),
            "current candidate (candid={}, jd={}) should be present in prv_candidates",
            candid,
            jd
        );

        drop_alert_from_collections(candid, &Survey::Ztf)
            .await
            .unwrap();
    }

    /// Verify that SchemaCache falls back to the Reader-based path when the
    /// cached start index is corrupted.
    ///
    /// Steps:
    ///   1. Deserialize a packet once – this populates the cache correctly.
    ///   2. Corrupt `cached_start_idx` to 0 (the Avro magic-bytes header),
    ///      which will make `from_avro_datum` fail on the next call.
    ///   3. Deserialize the same packet again – the fallback should kick in,
    ///      repair the cache, and return the same alert.
    #[test]
    fn test_tooflag_survives_deserialization() {
        let avro_bytes = std::fs::read("tests/data/alerts/ztf/2695378462115010012.avro").unwrap();
        let mut cache = SchemaCache::default();
        let alert: ZtfRawAvroAlert = cache.alert_from_avro_bytes(&avro_bytes).unwrap();
        // A survey pointing is not a ToO, so this packet reads false; the point
        // is that it parses at all, since the field was previously discarded.
        assert!(!alert.candidate.candidate.tooflag);
    }

    #[test]
    fn test_pre_fp_hists_schema_deserializes() {
        // Schema 3.3 packet (ZTF23aajjzfg, 2023-05-13): predates the fp_hists field.
        let avro_bytes = std::fs::read("tests/data/alerts/ztf/2323428966215015003.avro").unwrap();
        let mut cache = SchemaCache::default();
        let alert: ZtfRawAvroAlert = cache.alert_from_avro_bytes(&avro_bytes).unwrap();
        assert_eq!(alert.schemavsn, "3.3");
        assert_eq!(alert.object_id, "ZTF23aajjzfg");
        assert_eq!(alert.candid, 2323428966215015003);
        assert!(alert.fp_hists.is_none());
        assert_eq!(alert.prv_candidates.unwrap().len(), 16);
    }

    #[tokio::test]
    async fn test_process_pre_fp_hists_alert() {
        let mut worker = ztf_alert_worker().await;
        let avro_bytes = std::fs::read("tests/data/alerts/ztf/2323428966215015003.avro").unwrap();
        let candid = 2323428966215015003;
        drop_alert_from_collections(candid, &Survey::Ztf)
            .await
            .unwrap();

        let status = worker.process_alert(&avro_bytes).await.unwrap();
        assert_eq!(status, ProcessAlertStatus::Added(candid));

        let aux = worker
            .alert_aux_collection
            .find_one(doc! { "_id": "ZTF23aajjzfg" })
            .await
            .unwrap()
            .expect("alert aux should exist after processing");
        assert!(aux.fp_hists.is_empty());
        assert_eq!(aux.prv_candidates.len(), 2);
        assert_eq!(aux.prv_nondetections.len(), 15);

        drop_alert_from_collections(candid, &Survey::Ztf)
            .await
            .unwrap();
    }

    #[test]
    fn test_tooflag_coerces_every_form_ipac_sends() {
        #[derive(serde::Deserialize)]
        struct Wrapper {
            #[serde(deserialize_with = "deserialize_tooflag")]
            tooflag: bool,
        }
        let parse = |json: &str| serde_json::from_str::<Wrapper>(json).unwrap().tooflag;
        assert!(parse(r#"{"tooflag": 1}"#));
        assert!(!parse(r#"{"tooflag": 0}"#));
        assert!(!parse(r#"{"tooflag": null}"#));
        assert!(parse(r#"{"tooflag": true}"#));
        assert!(parse(r#"{"tooflag": "t"}"#));
        assert!(!parse(r#"{"tooflag": "f"}"#));
    }

    #[test]
    fn test_implausible_diffmaglim_drops_only_that_nondetection() {
        let mut value = read_test_alert_value();
        let original: ZtfRawAvroAlert = from_value(&value).unwrap();
        corrupt_first_point(&mut value, "prv_candidates", "diffmaglim", -253.757);
        let alert: ZtfRawAvroAlert = from_value(&value).unwrap();

        let original_prv_candidates = original.prv_candidates.unwrap();
        assert!(original_prv_candidates[0].prv_candidate.magpsf.is_none());
        assert_eq!(alert.prv_candidates.unwrap(), original_prv_candidates[1..]);
        assert_eq!(alert.fp_hists, original.fp_hists);
    }

    #[test]
    fn test_overflowing_forced_flux_drops_only_that_point() {
        let mut value = read_test_alert_value();
        let original: ZtfRawAvroAlert = from_value(&value).unwrap();
        corrupt_first_point(&mut value, "fp_hists", "magzpsci", -247.979);
        let alert: ZtfRawAvroAlert = from_value(&value).unwrap();

        assert_eq!(alert.fp_hists.unwrap(), original.fp_hists.unwrap()[1..]);
        assert_eq!(alert.prv_candidates, original.prv_candidates);
    }

    #[test]
    fn test_schema_cache_reads_alerts_of_different_sizes() {
        // 2991189033415010000 has a data block under 8192 bytes, so the integer holding that
        // size is one byte shorter and its data starts one byte earlier than the other alert
        let large = std::fs::read("tests/data/alerts/ztf/2695378462115010012.avro").unwrap();
        let small = std::fs::read("tests/data/alerts/ztf/2991189033415010000.avro").unwrap();

        let (large_schema, large_start_idx) = get_schema_and_startidx(&large).unwrap();
        let (small_schema, small_start_idx) = get_schema_and_startidx(&small).unwrap();
        assert_eq!(large_schema, small_schema);
        assert_eq!(large_start_idx, small_start_idx + 1);

        for (first, second) in [(&large, &small), (&small, &large)] {
            let mut schema_cache = SchemaCache::default();
            let first: ZtfRawAvroAlert = schema_cache.alert_from_avro_bytes(first).unwrap();
            let second: ZtfRawAvroAlert = schema_cache.alert_from_avro_bytes(second).unwrap();

            let mut candids = [first.candid, second.candid];
            candids.sort();
            assert_eq!(candids, [2695378462115010012, 2991189033415010000]);
        }
    }

    #[tokio::test]
    async fn test_update_aux_branches_and_fallback() {
        let mut worker = ztf_alert_worker().await;

        let (candid, object_id, mut parsed_alert) = seed_ztf_alert(&mut worker).await;

        let mut parsed_prv_candidates = parsed_alert.prv_candidates.take().unwrap_or_default();
        let mut parsed_fp_hists = parsed_alert.fp_hists.take().unwrap_or_default();
        ZtfPrvCandidate::sanitize_timeseries(&mut parsed_prv_candidates);
        ZtfForcedPhot::sanitize_timeseries(&mut parsed_fp_hists);
        let (detections, nondetections) = worker.split_prv_candidates(parsed_prv_candidates);

        let mut adapter = ZtfAuxBranchAdapter {
            det_gen: ZtfPrvLightcurveGen::new(
                detections
                    .first()
                    .cloned()
                    .expect("test data should include at least one ZTF detection"),
                candid + 1,
            ),
            nondet_gen: ZtfPrvLightcurveGen::new(
                nondetections
                    .first()
                    .cloned()
                    .expect("test data should include at least one ZTF non-detection"),
                candid + 10_000,
            ),
            fp_gen: ZtfFpLightcurveGen::new(
                parsed_fp_hists
                    .first()
                    .cloned()
                    .expect("test data should include at least one ZTF forced photometry point"),
                candid + 20_000,
            ),
        };

        assert_update_aux_branches_and_fallback(&mut worker, &object_id, &mut adapter).await;

        drop_alert_from_collections(candid, &Survey::Ztf)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_process_alert_cutout_stored_and_retrievable() {
        let mut worker = ztf_alert_worker().await;
        let (candid, object_id, parsed_alert) = seed_ztf_alert(&mut worker).await;

        let stored = worker
            .alert_cutout_storage
            .retrieve_cutouts(candid, false)
            .await
            .expect("cutout should be retrievable after process_alert");

        assert_eq!(stored.candid, candid);
        assert_eq!(stored.cutout_science, parsed_alert.cutout_science);
        assert_eq!(stored.cutout_template, parsed_alert.cutout_template);
        assert_eq!(stored.cutout_difference, parsed_alert.cutout_difference);

        drop_alert_from_collections(candid, &Survey::Ztf)
            .await
            .unwrap();
        let _ = object_id;
    }

    #[tokio::test]
    async fn test_process_alert_cutout_deduplication() {
        let mut worker = ztf_alert_worker().await;
        let (candid, _object_id, _ra, _dec, bytes_content) =
            AlertRandomizer::new_randomized(Survey::Ztf).get().await;

        let first = worker.process_alert(&bytes_content).await.unwrap();
        assert_eq!(first, ProcessAlertStatus::Added(candid));

        let second = worker.process_alert(&bytes_content).await.unwrap();
        assert_eq!(second, ProcessAlertStatus::Exists(candid));

        drop_alert_from_collections(candid, &Survey::Ztf)
            .await
            .unwrap();
    }

    /// `object_id`'s rows in `table`, once `worker` has written what it queued.
    async fn photometry_of(
        worker: &ZtfAlertWorker,
        table: &Table,
        object_id: &str,
    ) -> Vec<serde_json::Value> {
        worker
            .photometry
            .as_ref()
            .expect("tests/config.test.yaml turns clickhouse on")
            .flush()
            .await;
        let config = AppConfig::from_path(TEST_CONFIG_FILE).unwrap();
        let client = ClickhouseClient::new(&config.clickhouse).unwrap();
        photometry::object_rows(&client, table, object_id)
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn test_photometry_goes_to_clickhouse_once_per_point() {
        let mut worker = ztf_alert_worker().await;
        let (candid, object_id, parsed_alert) = seed_ztf_alert(&mut worker).await;

        // A second alert of the object repeats the first one's history.
        let (second, _, _, _, bytes) = AlertRandomizer::new_randomized(Survey::Ztf)
            .objectid(&object_id)
            .get()
            .await;
        worker.process_alert(&bytes).await.unwrap();

        let detections = photometry_of(&worker, &ZTF_PRV_CANDIDATES, &object_id).await;
        let mut jds: Vec<f64> = detections
            .iter()
            .map(|p| p["jd"].as_f64().unwrap())
            .collect();
        let n = jds.len();
        jds.dedup();
        assert_eq!(jds.len(), n, "each point should be stored once");
        let aux = load_aux(&worker, &object_id).await;
        let aux_jds: Vec<f64> = aux.prv_candidates.iter().map(|p| p.jd).collect();
        assert_eq!(jds, aux_jds, "clickhouse should hold the points aux holds");
        assert!(detections
            .iter()
            .any(|p| p["jd"] == parsed_alert.candidate.candidate.jd));
        assert!(!photometry_of(&worker, &ZTF_PRV_NONDETECTIONS, &object_id)
            .await
            .is_empty());
        assert!(!photometry_of(&worker, &ZTF_FP_HISTS, &object_id)
            .await
            .is_empty());

        for c in [candid, second] {
            drop_alert_from_collections(c, &Survey::Ztf).await.unwrap();
        }
    }

    /// Each stored field reads back as the alert has it, f32s to the bit.
    #[tokio::test]
    async fn test_stored_fields_read_back_exactly() {
        let mut worker = ztf_alert_worker().await;
        let (candid, object_id, parsed_alert) = seed_ztf_alert(&mut worker).await;

        async fn check(
            worker: &ZtfAlertWorker,
            table: &Table,
            object_id: &str,
            points: impl IntoIterator<Item = (f64, serde_json::Value)>,
        ) {
            let rows: HashMap<u64, serde_json::Value> = photometry_of(worker, table, object_id)
                .await
                .into_iter()
                .map(|r| (r["jd"].as_f64().unwrap().to_bits(), r))
                .collect();
            let mut checked = 0;
            for (jd, point) in points {
                let row = &rows[&jd.to_bits()];
                for (name, expected) in point.as_object().unwrap() {
                    let column = table.columns.iter().find(|c| c.name == name).unwrap();
                    if column.ty.contains("Float32") {
                        let bits = |v: &serde_json::Value| v.as_f64().map(|v| (v as f32).to_bits());
                        assert_eq!(bits(&row[name]), bits(expected), "{name}");
                    } else {
                        assert_eq!(&row[name], expected, "{name}");
                    }
                    checked += 1;
                }
            }
            assert!(checked > 0, "{}", table.name);
        }

        let points = parsed_alert.prv_candidates.unwrap_or_default();
        let (detections, nondetections): (Vec<_>, Vec<_>) = points
            .iter()
            .partition(|p| p.prv_candidate.magpsf.is_some());
        for (table, points) in [
            (&ZTF_PRV_CANDIDATES, detections),
            (&ZTF_PRV_NONDETECTIONS, nondetections),
        ] {
            let points = points.into_iter().map(|p| {
                (
                    p.prv_candidate.jd,
                    serde_json::to_value(p.stored()).unwrap(),
                )
            });
            check(&worker, table, &object_id, points).await;
        }
        let forced = parsed_alert.fp_hists.unwrap_or_default();
        let forced = forced
            .iter()
            .map(|p| (p.fp_hist.jd, serde_json::to_value(p.stored()).unwrap()));
        check(&worker, &ZTF_FP_HISTS, &object_id, forced).await;

        drop_alert_from_collections(candid, &Survey::Ztf)
            .await
            .unwrap();
    }

    /// ClickHouse's computed columns agree with the values ingest derives.
    #[tokio::test]
    async fn test_computed_columns_match_ingest() {
        let mut worker = ztf_alert_worker().await;
        let (candid, object_id, parsed_alert) = seed_ztf_alert(&mut worker).await;

        let by_jd = |rows: Vec<serde_json::Value>| -> HashMap<u64, serde_json::Value> {
            rows.into_iter()
                .map(|r| (r["jd"].as_f64().unwrap().to_bits(), r))
                .collect()
        };
        let check = |row: &serde_json::Value, name: &str, expected: Option<f32>| match expected {
            Some(e) => {
                let stored = row[name].as_f64().unwrap();
                assert!(
                    (stored - e as f64).abs() <= 1e-5 * (e as f64).abs(),
                    "{name}: {stored} != {e}"
                );
            }
            None => assert!(row[name].is_null(), "{name}: {} != null", row[name]),
        };

        let mut rows = by_jd(photometry_of(&worker, &ZTF_PRV_CANDIDATES, &object_id).await);
        rows.extend(by_jd(
            photometry_of(&worker, &ZTF_PRV_NONDETECTIONS, &object_id).await,
        ));
        let points = parsed_alert.prv_candidates.unwrap_or_default();
        assert!(points.iter().any(|p| p.psf_flux.is_some()));
        assert!(points.iter().any(|p| p.psf_flux.is_none()));
        for p in &points {
            let row = &rows[&p.prv_candidate.jd.to_bits()];
            check(row, "psfFlux", p.psf_flux);
            check(row, "psfFluxErr", p.psf_flux_err);
            check(row, "snr_psf", p.snr_psf);
            check(row, "apFlux", p.ap_flux);
            check(row, "apFluxErr", p.ap_flux_err);
            check(row, "snr_ap", p.snr_ap);
            assert_eq!(row["band"], serde_json::to_value(&p.band).unwrap());
        }

        let rows = by_jd(photometry_of(&worker, &ZTF_FP_HISTS, &object_id).await);
        let forced = parsed_alert.fp_hists.unwrap_or_default();
        assert!(forced.iter().any(|p| p.magpsf.is_some()));
        for p in &forced {
            let row = &rows[&p.fp_hist.jd.to_bits()];
            check(row, "magpsf", p.magpsf);
            check(row, "sigmapsf", p.sigmapsf);
            check(row, "psfFlux", p.psf_flux);
            check(row, "psfFluxErr", p.psf_flux_err);
            check(row, "snr_psf", p.snr_psf);
            assert_eq!(row["isdiffpos"].as_bool(), p.isdiffpos);
            assert_eq!(row["band"], serde_json::to_value(&p.band).unwrap());
        }

        drop_alert_from_collections(candid, &Survey::Ztf)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_alert_is_stored_when_clickhouse_is_unreachable() {
        let mut worker = ztf_alert_worker().await;
        let unreachable = conf::ClickhouseConfig {
            url: "http://127.0.0.1:1".to_string(),
            password: "unused".to_string(),
            ..Default::default()
        };
        worker.photometry = PhotometryWriter::spawn(&unreachable, &ZTF_TABLES);
        assert!(worker.photometry.is_some());

        let (candid, object_id, _) = seed_ztf_alert(&mut worker).await;
        assert!(worker
            .check_alert_exists(candid, &worker.alert_collection)
            .await
            .unwrap());
        assert!(worker.get_existing_aux(&object_id).await.unwrap().is_some());

        drop_alert_from_collections(candid, &Survey::Ztf)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_upsert_aux_reports_the_points_it_added() {
        let mut worker = ztf_alert_worker().await;
        let (candid, object_id, _) = seed_ztf_alert(&mut worker).await;
        let stored = load_aux(&worker, &object_id).await.prv_candidates;
        let last_jd = stored.last().unwrap().jd;

        // One point aux already has and one it does not.
        let (_, _, _, _, bytes) = AlertRandomizer::new_randomized(Survey::Ztf).get().await;
        let alert: ZtfRawAvroAlert = worker.schema_cache.alert_from_avro_bytes(&bytes).unwrap();
        let template = ZtfPrvCandidate::try_from(&alert.candidate).unwrap();
        let mut known = template.clone();
        known.prv_candidate.jd = last_jd;
        let mut new = template;
        new.prv_candidate.jd = last_jd + 1.0;

        let added = worker
            .upsert_aux(&object_id, 0.0, 0.0, vec![known, new], vec![], vec![], 0.0)
            .await
            .unwrap();
        assert_eq!(
            added,
            AuxPointsAdded::Only([
                HashSet::from([(last_jd + 1.0).to_bits()]),
                HashSet::new(),
                HashSet::new(),
            ])
        );

        drop_alert_from_collections(candid, &Survey::Ztf)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_upsert_aux_reports_all_points_when_it_cannot_tell() {
        let mut worker = ztf_alert_worker().await;
        let (_, object_id, _, _, bytes) = AlertRandomizer::new_randomized(Survey::Ztf).get().await;
        let alert: ZtfRawAvroAlert = worker.schema_cache.alert_from_avro_bytes(&bytes).unwrap();
        let point = ZtfPrvCandidate::try_from(&alert.candidate).unwrap();
        let (ra, dec) = (alert.candidate.candidate.ra, alert.candidate.candidate.dec);

        // A new object.
        let added = worker
            .upsert_aux(
                &object_id,
                ra,
                dec,
                vec![point.clone()],
                vec![],
                vec![],
                0.0,
            )
            .await
            .unwrap();
        assert_eq!(added, AuxPointsAdded::All);

        // Out-of-order stored points send the update down the fallback path.
        set_aux_fields(
            &worker,
            &object_id,
            doc! { "prv_candidates": [ { "jd": 2.0 }, { "jd": 1.0 } ] },
        )
        .await;
        let added = worker
            .upsert_aux(&object_id, ra, dec, vec![point], vec![], vec![], 0.0)
            .await
            .unwrap();
        assert_eq!(added, AuxPointsAdded::All);

        worker
            .alert_aux_collection
            .delete_one(doc! { "_id": &object_id })
            .await
            .unwrap();
    }

    #[test]
    fn test_aux_points_added_keeps_only_those_points() {
        let point = |jd: f64| LightcurveJdOnly { jd };
        let only = AuxPointsAdded::Only([
            HashSet::from([2.0f64.to_bits()]),
            HashSet::new(),
            HashSet::new(),
        ]);
        let kept: Vec<f64> = only
            .keep(0, vec![point(1.0), point(2.0)])
            .iter()
            .map(|p| p.jd)
            .collect();
        assert_eq!(kept, vec![2.0]);
        assert!(only.keep(1, vec![point(1.0)]).is_empty());
        assert_eq!(AuxPointsAdded::All.keep(2, vec![point(1.0)]).len(), 1);
    }
}
