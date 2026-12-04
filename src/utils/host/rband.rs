//! r-band flux of Legacy Survey galaxies never imaged in r, from their colors.

use apache_avro_macros::serdavro;
use mongodb::bson::Document;
use serde::{Deserialize, Serialize};

use crate::utils::spatial::get_opt_f64_from_doc as opt_f64;

use super::sersic::total_mag;

pub const CALIBRATION: &str = "DR10.1S-2026-10-08";

const GR_FROM_GI: [f64; 3] = [0.01622, 0.62161, 0.05530];
const GR_FROM_GZ: [f64; 3] = [0.09722, 0.41170, 0.07990];
const SIGMA_GI: f64 = 0.0319;
const SIGMA_GZ: f64 = 0.0368;
const GI_MAX: f64 = 2.4;
const GZ_MAX: f64 = 2.6;
const CONSISTENCY_NSIGMA: f64 = 3.0;
const RI_FROM_IW1: [f64; 2] = [0.32967, 0.20990];
const W1_MIN_SNR: f64 = 10.0;
const W1_MAX_FRACFLUX: f64 = 0.1;
const RI_MEDIAN: f64 = 0.377;

#[serdavro]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RFlux {
    /// measured, r_masked, synth_gi, synth_gz, synth_giz, synth_iw1, bound_i
    /// or no_usable_band.
    pub source: String,
    pub flag: Option<String>,
    /// Nanomaggies.
    pub flux_used: Option<f64>,
    pub calibration: Option<String>,
}

impl RFlux {
    fn new(source: &str, flux: Option<f64>) -> Self {
        Self {
            source: source.to_string(),
            flag: None,
            flux_used: flux,
            calibration: None,
        }
    }
}

pub(super) fn r_flux(doc: &Document) -> RFlux {
    if let Some(flux) = opt_f64(doc, "flux_r").filter(|f| total_mag(*f).is_some()) {
        return RFlux::new("measured", Some(flux));
    }
    if opt_f64(doc, "nobs_r") != Some(0.0) {
        return RFlux::new("r_masked", None);
    }
    match estimate_flux_r(doc) {
        Some(estimate) => RFlux {
            source: estimate.method.to_string(),
            flag: (!estimate.flags.is_empty()).then(|| estimate.flags.join(",")),
            flux_used: Some(estimate.flux),
            calibration: Some(CALIBRATION.to_string()),
        },
        None => RFlux::new("no_usable_band", None),
    }
}

struct Estimate {
    flux: f64,
    method: &'static str,
    flags: Vec<&'static str>,
}

fn ri_median_for_type(objtype: Option<&str>) -> f64 {
    match objtype.map(str::trim) {
        Some("DEV") => 0.489,
        Some("EXP") => 0.329,
        Some("REX") => 0.338,
        Some("SER") => 0.389,
        _ => RI_MEDIAN,
    }
}

fn extinction_coefficient(band: &str) -> f64 {
    match band {
        "g" => 3.214,
        "r" => 2.165,
        "i" => 1.592,
        "z" => 1.211,
        _ => 0.184,
    }
}

fn transmission(ebv: f64, band: &str) -> f64 {
    10f64.powf(-0.4 * extinction_coefficient(band) * ebv)
}

fn poly(coefficients: &[f64], x: f64) -> f64 {
    coefficients.iter().rev().fold(0.0, |acc, c| acc * x + c)
}

fn positive(doc: &Document, key: &str) -> bool {
    opt_f64(doc, key).is_some_and(|v| v > 0.0)
}

fn usable(doc: &Document, band: &str) -> bool {
    positive(doc, &format!("nobs_{band}"))
        && positive(doc, &format!("flux_ivar_{band}"))
        && positive(doc, &format!("flux_{band}"))
}

fn w1_usable(doc: &Document) -> bool {
    let (Some(flux), Some(ivar)) = (opt_f64(doc, "flux_w1"), opt_f64(doc, "flux_ivar_w1")) else {
        return false;
    };
    ivar > 0.0
        && flux * ivar.sqrt() >= W1_MIN_SNR
        && opt_f64(doc, "fracflux_w1").unwrap_or(0.0) < W1_MAX_FRACFLUX
}

/// Only for a row never imaged in r.
fn estimate_flux_r(doc: &Document) -> Option<Estimate> {
    let ebv = opt_f64(doc, "ebv")?;
    let mag_0 = |band: &str| -> Option<f64> {
        let flux = opt_f64(doc, &format!("flux_{band}"))?;
        Some(22.5 - 2.5 * (flux / transmission(ebv, band)).log10())
    };

    let (g, i, z) = (usable(doc, "g"), usable(doc, "i"), usable(doc, "z"));
    let mut flags = Vec::new();
    let (r_0, method) = if g && (i || z) {
        let g_0 = mag_0("g")?;
        let gi = if i { Some(g_0 - mag_0("i")?) } else { None };
        let gz = if z { Some(g_0 - mag_0("z")?) } else { None };
        if gi.is_some_and(|c| c > GI_MAX) || gz.is_some_and(|c| c > GZ_MAX) {
            flags.push("extrapolated");
        }
        let r_gi = gi.map(|c| g_0 - poly(&GR_FROM_GI, c));
        let r_gz = gz.map(|c| g_0 - poly(&GR_FROM_GZ, c));
        match (r_gi, r_gz) {
            (Some(r_gi), Some(r_gz)) => {
                if (r_gi - r_gz).abs() > CONSISTENCY_NSIGMA * SIGMA_GI.hypot(SIGMA_GZ) {
                    flags.push("gi_gz_disagree");
                }
                (r_gi, "synth_giz")
            }
            (Some(r_gi), None) => (r_gi, "synth_gi"),
            (None, Some(r_gz)) => (r_gz, "synth_gz"),
            (None, None) => return None,
        }
    } else if i {
        let i_0 = mag_0("i")?;
        if w1_usable(doc) {
            (i_0 + poly(&RI_FROM_IW1, i_0 - mag_0("w1")?), "synth_iw1")
        } else {
            let objtype = doc.get_str("objtype").ok();
            (i_0 + ri_median_for_type(objtype), "bound_i")
        }
    } else {
        return None;
    };

    let flux = transmission(ebv, "r") * 10f64.powf(-0.4 * (r_0 - 22.5));
    flux.is_finite().then_some(Estimate {
        flux,
        method,
        flags,
    })
}
