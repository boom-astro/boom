//! r-band flux of Legacy Survey galaxies never imaged in r, from their colors.

use mongodb::bson::Document;

use crate::utils::spatial::get_opt_f64_from_doc as opt_f64;

const GR_FROM_GI: [f64; 3] = [0.01622, 0.62161, 0.05530];
const GR_FROM_GZ: [f64; 3] = [0.09722, 0.41170, 0.07990];
const RI_FROM_IW1: [f64; 2] = [0.32967, 0.20990];
const W1_MIN_SNR: f64 = 10.0;
const W1_MAX_FRACFLUX: f64 = 0.1;
const RI_MEDIAN: f64 = 0.377;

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

pub(super) fn estimate_flux_r(doc: &Document) -> Option<f64> {
    if opt_f64(doc, "nobs_r")? != 0.0 {
        return None;
    }
    let ebv = opt_f64(doc, "ebv")?;
    let mag_0 = |band: &str| -> Option<f64> {
        let flux = opt_f64(doc, &format!("flux_{band}"))?;
        Some(22.5 - 2.5 * (flux / transmission(ebv, band)).log10())
    };

    let (g, i, z) = (usable(doc, "g"), usable(doc, "i"), usable(doc, "z"));
    let r_0 = if g && i {
        let (g_0, i_0) = (mag_0("g")?, mag_0("i")?);
        g_0 - poly(&GR_FROM_GI, g_0 - i_0)
    } else if g && z {
        let (g_0, z_0) = (mag_0("g")?, mag_0("z")?);
        g_0 - poly(&GR_FROM_GZ, g_0 - z_0)
    } else if i {
        let i_0 = mag_0("i")?;
        if w1_usable(doc) {
            i_0 + poly(&RI_FROM_IW1, i_0 - mag_0("w1")?)
        } else {
            let objtype = doc.get_str("objtype").ok();
            i_0 + ri_median_for_type(objtype)
        }
    } else {
        return None;
    };

    let flux = transmission(ebv, "r") * 10f64.powf(-0.4 * (r_0 - 22.5));
    flux.is_finite().then_some(flux)
}
