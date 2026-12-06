//! Stellar mass and star formation rate of a host from its Legacy Survey
//! photometry, by published scaling relations.
//!
//! Each estimate needs a distance and every flux it uses detected at
//! `MIN_SNR`. Magnitudes are corrected for Galactic extinction with the Legacy
//! Survey coefficients. Masses are on a Chabrier IMF.

use mongodb::bson::Document;

use crate::utils::cosmology::luminosity_distance_mpc;
use crate::utils::spatial::get_opt_f64_from_doc as opt_f64;

pub const TAYLOR_2011_GI: &str = "taylor2011_gi";
pub const BELL_2003_GR: &str = "bell2003_gr";
pub const CLUVER_2014_W1: &str = "cluver2014_w1";
pub const CLUVER_2017_W3: &str = "cluver2017_w3";

const MIN_SNR: f64 = 3.0;
/// Upper end of the K-correction fits.
const MAX_REDSHIFT: f64 = 0.5;
const LS_NANOMAGGY_ZERO_POINT: f64 = 22.5;
const ERG_S_CM2_HZ_PER_NANOMAGGY: f64 = 3.631e-29;
const CM_PER_MPC: f64 = 3.085_677_581e24;
const SOLAR_LUMINOSITY_ERG_S: f64 = 3.828e33;
const SPEED_OF_LIGHT_CM_S: f64 = 2.997_924_58e10;

/// Solar absolute magnitudes: i is the value Taylor et al. (2011) adopt, r is
/// Willmer (2018), W1 (Vega) is the value Cluver et al. (2014) adopt.
const SUN_ABS_MAG_I: f64 = 4.58;
const SUN_ABS_MAG_R: f64 = 4.65;
const SUN_ABS_MAG_W1_VEGA: f64 = 3.24;

/// Vega minus AB for the WISE bands (Jarrett et al. 2011).
const W1_AB_TO_VEGA: f64 = 2.699;
const W2_AB_TO_VEGA: f64 = 3.339;

/// Bell et al. (2003) used a diet Salpeter IMF; Taylor et al. (2011) shift it
/// by this much onto Chabrier.
const DIET_SALPETER_TO_CHABRIER_DEX: f64 = -0.093;

/// Even on Chabrier, Bell's g-r masses sit 0.25 dex above Taylor's g-i ones
/// (median over 203 supernova hosts with both colors), so a host's mass does
/// not depend on whether it was imaged in i.
const BELL_ONTO_TAYLOR_DEX: f64 = -0.25;

const TAYLOR_2011_SLOPE: f64 = 0.70;
const BELL_2003_SLOPE: f64 = 1.097;

/// M/L uncertainty of the color relations, ~0.1 dex (Bell et al. 2003).
const MAX_COLOR_TERM_ERROR_DEX: f64 = 0.1;

/// Cluver et al. (2014) calibrate W1-W2 (Vega) over this range.
const W1_W2_RANGE: (f64, f64) = (-0.05, 0.2);

/// Fraction of the W1 flux that old stars put into W3 (Cluver et al. 2017).
const W3_STELLAR_FRACTION_OF_W1: f64 = 0.158;
/// W3 isophotal wavelength (Jarrett et al. 2011).
const W3_WAVELENGTH_CM: f64 = 12.08e-4;
/// Median offset of the W3 SFR to FrankenBlast's on star-forming supernova hosts.
const W3_SFR_OFFSET_DEX: f64 = -0.53;

/// One estimate and the relation that produced it.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Estimate {
    pub log_value: f64,
    pub method: &'static str,
}

/// A / E(B-V) for each band, from the Legacy Survey DR10 catalog documentation.
fn extinction_coefficient(band: &str) -> f64 {
    match band {
        "g" => 3.214,
        "r" => 2.165,
        "i" => 1.592,
        "z" => 1.211,
        "w1" => 0.184,
        "w2" => 0.113,
        "w3" => 0.0241,
        _ => 0.0,
    }
}

/// Dereddened flux in nanomaggies, `None` unless detected at `MIN_SNR`.
fn flux(doc: &Document, band: &str, ebv: f64) -> Option<f64> {
    let flux = opt_f64(doc, &format!("flux_{band}")).filter(|f| *f > 0.0)?;
    let ivar = opt_f64(doc, &format!("flux_ivar_{band}")).filter(|v| *v > 0.0)?;
    (flux * ivar.sqrt() >= MIN_SNR)
        .then(|| flux * 10f64.powf(0.4 * extinction_coefficient(band) * ebv))
}

fn magnitude(doc: &Document, band: &str, ebv: f64) -> Option<f64> {
    flux(doc, band, ebv).map(|f| LS_NANOMAGGY_ZERO_POINT - 2.5 * f.log10())
}

fn magnitude_error(doc: &Document, band: &str) -> Option<f64> {
    let flux = opt_f64(doc, &format!("flux_{band}"))?;
    let ivar = opt_f64(doc, &format!("flux_ivar_{band}"))?;
    Some(2.5 / std::f64::consts::LN_10 / (flux * ivar.sqrt()))
}

fn color_is_precise(doc: &Document, blue: &str, red: &str, slope: f64) -> bool {
    match (magnitude_error(doc, blue), magnitude_error(doc, red)) {
        (Some(b), Some(r)) => slope * b.hypot(r) <= MAX_COLOR_TERM_ERROR_DEX,
        _ => false,
    }
}

/// Redshift for the K-correction and luminosity distance in Mpc. A
/// redshift-independent distance wins over the redshift's.
fn redshift_and_distance(z: Option<f64>, dist_mpc: Option<f64>) -> Option<(f64, f64)> {
    let z = z.filter(|z| z.is_finite() && *z > 0.0);
    if z.is_some_and(|z| z > MAX_REDSHIFT) {
        return None;
    }
    let distance = dist_mpc
        .filter(|d| d.is_finite() && *d > 0.0)
        .or_else(|| z.map(luminosity_distance_mpc))?;
    Some((z.unwrap_or(0.0), distance))
}

fn distance_modulus(dist_mpc: f64) -> f64 {
    5.0 * dist_mpc.log10() + 25.0
}

/// K-correction polynomials in redshift and observed color, for SDSS bands
/// (Chilingarian, Melchior & Zolotukhin 2010; Chilingarian & Zolotukhin 2012),
/// `coeffs[x][y]` multiplying `z^x color^y`.
///
/// Copyright 2009-2013 Chilingarian, I., Melchior. A.-L., and Zolotukhin, I.
/// All rights reserved. Redistributed under the simplified BSD license,
/// http://kcor.sai.msu.ru/license.txt.
mod kcor {
    pub const G_GI: &[&[f64]] = &[
        &[0.0, 0.0, 0.0, 0.0],
        &[1.59269, -2.97991, 7.31089, -3.46913],
        &[-27.5631, -9.89034, 15.4693, 6.53131],
        &[161.969, -76.171, -56.1923, 0.0],
        &[-204.457, 217.977, 0.0, 0.0],
        &[-50.6269, 0.0, 0.0, 0.0],
    ];
    pub const I_GI: &[&[f64]] = &[
        &[0.0, 0.0, 0.0, 0.0],
        &[-2.21853, 3.94007, 0.678402, -1.24751],
        &[-15.7929, -19.3587, 15.0137, 2.27779],
        &[118.791, -40.0709, -30.6727, 0.0],
        &[-134.571, 125.799, 0.0, 0.0],
        &[-55.4483, 0.0, 0.0, 0.0],
    ];
    pub const G_GR: &[&[f64]] = &[
        &[0.0, 0.0, 0.0, 0.0],
        &[-2.45204, 4.10188, 10.5258, -13.5889],
        &[56.7969, -140.913, 144.572, 57.2155],
        &[-466.949, 222.789, -917.46, -78.0591],
        &[2906.77, 1500.8, 1689.97, 30.889],
        &[-10453.7, -4419.56, -1011.01, 0.0],
        &[17568.0, 3236.68, 0.0, 0.0],
        &[-10820.7, 0.0, 0.0, 0.0],
    ];
    pub const R_GR: &[&[f64]] = &[
        &[0.0, 0.0, 0.0, 0.0],
        &[1.83285, -2.71446, 4.97336, -3.66864],
        &[-19.7595, 10.5033, 18.8196, 6.07785],
        &[33.6059, -120.713, -49.299, 0.0],
        &[144.371, 216.453, 0.0, 0.0],
        &[-295.39, 0.0, 0.0, 0.0],
    ];

    pub fn evaluate(coeffs: &[&[f64]], z: f64, color: f64) -> f64 {
        coeffs
            .iter()
            .enumerate()
            .map(|(x, row)| {
                row.iter()
                    .enumerate()
                    .map(|(y, c)| c * z.powi(x as i32) * color.powi(y as i32))
                    .sum::<f64>()
            })
            .sum()
    }
}

/// Rest-frame color and K-correction of the second band, from observed
/// magnitudes in two bands.
fn rest_frame(blue: f64, red: f64, z: f64, k_blue: &[&[f64]], k_red: &[&[f64]]) -> (f64, f64) {
    let observed = blue - red;
    let (kb, kr) = (
        kcor::evaluate(k_blue, z, observed),
        kcor::evaluate(k_red, z, observed),
    );
    (observed - kb + kr, kr)
}

/// Taylor et al. (2011), eq. 7: log M/L_i = -0.68 + 0.70 (g-i).
fn taylor_2011(doc: &Document, z: f64, dm: f64, ebv: f64) -> Option<Estimate> {
    let (g, i) = (magnitude(doc, "g", ebv)?, magnitude(doc, "i", ebv)?);
    if !color_is_precise(doc, "g", "i", TAYLOR_2011_SLOPE) {
        return None;
    }
    let (gi, k_i) = rest_frame(g, i, z, kcor::G_GI, kcor::I_GI);
    let abs_i = i - dm - k_i;
    Some(Estimate {
        log_value: -0.68 + TAYLOR_2011_SLOPE * gi - 0.4 * (abs_i - SUN_ABS_MAG_I),
        method: TAYLOR_2011_GI,
    })
}

/// Bell et al. (2003), table 7: log M/L_r = -0.306 + 1.097 (g-r), on Taylor's scale.
fn bell_2003(doc: &Document, z: f64, dm: f64, ebv: f64) -> Option<Estimate> {
    let (g, r) = (magnitude(doc, "g", ebv)?, magnitude(doc, "r", ebv)?);
    if !color_is_precise(doc, "g", "r", BELL_2003_SLOPE) {
        return None;
    }
    let (gr, k_r) = rest_frame(g, r, z, kcor::G_GR, kcor::R_GR);
    let abs_r = r - dm - k_r;
    Some(Estimate {
        log_value: -0.306 + BELL_2003_SLOPE * gr - 0.4 * (abs_r - SUN_ABS_MAG_R)
            + DIET_SALPETER_TO_CHABRIER_DEX
            + BELL_ONTO_TAYLOR_DEX,
        method: BELL_2003_GR,
    })
}

/// Cluver et al. (2014), eq. 1: log M/L_W1 = -2.54 (W1-W2) - 0.17, in Vega
/// magnitudes. No K-correction, so it drifts with redshift.
fn cluver_2014(doc: &Document, dm: f64, ebv: f64) -> Option<Estimate> {
    let w1 = magnitude(doc, "w1", ebv)? - W1_AB_TO_VEGA;
    let w2 = magnitude(doc, "w2", ebv)? - W2_AB_TO_VEGA;
    let color = (w1 - w2).clamp(W1_W2_RANGE.0, W1_W2_RANGE.1);
    Some(Estimate {
        log_value: -2.54 * color - 0.17 - 0.4 * (w1 - dm - SUN_ABS_MAG_W1_VEGA),
        method: CLUVER_2014_W1,
    })
}

/// log10 stellar mass in solar masses, from the first relation the photometry
/// supports: optical g-i, then g-r, then W1-W2.
pub fn stellar_mass(doc: &Document, z: Option<f64>, dist_mpc: Option<f64>) -> Option<Estimate> {
    let (z, distance) = redshift_and_distance(z, dist_mpc)?;
    let (dm, ebv) = (distance_modulus(distance), opt_f64(doc, "ebv")?);
    taylor_2011(doc, z, dm, ebv)
        .or_else(|| bell_2003(doc, z, dm, ebv))
        .or_else(|| cluver_2014(doc, dm, ebv))
}

/// log10 star formation rate in solar masses per year, Cluver et al. (2017)
/// eq. 4, from W3 with the old stars' share of W1 taken out. Early-type hosts
/// come out high.
pub fn star_formation_rate(
    doc: &Document,
    z: Option<f64>,
    dist_mpc: Option<f64>,
) -> Option<Estimate> {
    let (_, distance) = redshift_and_distance(z, dist_mpc)?;
    let ebv = opt_f64(doc, "ebv")?;
    let w3 = flux(doc, "w3", ebv)?;
    let w1 = flux(doc, "w1", ebv).unwrap_or(0.0);
    let pah = w3 - W3_STELLAR_FRACTION_OF_W1 * w1;
    if pah <= 0.0 {
        return None;
    }
    let d_cm = distance * CM_PER_MPC;
    let nu = SPEED_OF_LIGHT_CM_S / W3_WAVELENGTH_CM;
    let nu_l_nu = 4.0 * std::f64::consts::PI * d_cm * d_cm * nu * pah * ERG_S_CM2_HZ_PER_NANOMAGGY;
    Some(Estimate {
        log_value: 0.889 * (nu_l_nu / SOLAR_LUMINOSITY_ERG_S).log10() - 7.76 + W3_SFR_OFFSET_DEX,
        method: CLUVER_2017_W3,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::doc;

    /// A z = 0.05 galaxy with g-i = 1.0 and i = 16, no Galactic extinction.
    fn red_galaxy() -> Document {
        let nmgy = |mag: f64| 10f64.powf(-0.4 * (mag - LS_NANOMAGGY_ZERO_POINT));
        doc! {
            "ebv": 0.0,
            "flux_g": nmgy(17.0), "flux_ivar_g": 100.0,
            "flux_r": nmgy(16.4), "flux_ivar_r": 100.0,
            "flux_i": nmgy(16.0), "flux_ivar_i": 100.0,
            "flux_w1": nmgy(16.5), "flux_ivar_w1": 1.0,
            "flux_w2": nmgy(17.1), "flux_ivar_w2": 1.0,
            "flux_w3": nmgy(16.0), "flux_ivar_w3": 1.0,
        }
    }

    #[test]
    fn k_correction_matches_the_published_example() {
        // calc_kcor('g', 0.2, 'g - r', 1.1) from the reference implementation.
        assert_close!(
            kcor::evaluate(kcor::G_GR, 0.2, 1.1),
            0.520_971_397_6,
            epsilon = 1e-9
        );
        assert_close!(kcor::evaluate(kcor::I_GI, 0.0, 1.3), 0.0);
    }

    #[test]
    fn taylor_mass_at_zero_redshift_is_the_bare_relation() {
        let dm = distance_modulus(100.0);
        let estimate = taylor_2011(&red_galaxy(), 0.0, dm, 0.0).unwrap();
        let expected = -0.68 + 0.70 * 1.0 - 0.4 * (16.0 - dm - SUN_ABS_MAG_I);
        assert_close!(estimate.log_value, expected, epsilon = 1e-9);
        assert_eq!(estimate.method, TAYLOR_2011_GI);
    }

    #[test]
    fn a_red_host_at_z_005_matches_an_independent_calculation() {
        // Same relation and K-corrections in Python with astropy's Planck18.
        let estimate = stellar_mass(&red_galaxy(), Some(0.05), None).unwrap();
        assert_eq!(estimate.method, TAYLOR_2011_GI);
        assert_close!(estimate.log_value, 10.1343, epsilon = 1e-3);
        let sfr = star_formation_rate(&red_galaxy(), Some(0.05), None).unwrap();
        assert_close!(sfr.log_value, -0.0016 + W3_SFR_OFFSET_DEX, epsilon = 1e-3);
    }

    #[test]
    fn without_i_the_mass_comes_from_g_minus_r() {
        let mut host = red_galaxy();
        host.remove("flux_i");
        let estimate = stellar_mass(&host, Some(0.05), None).unwrap();
        assert_eq!(estimate.method, BELL_2003_GR);
    }

    #[test]
    fn an_undetected_band_is_not_used() {
        let mut host = red_galaxy();
        host.insert("flux_ivar_i", 1e-6);
        assert_eq!(
            stellar_mass(&host, Some(0.05), None).unwrap().method,
            BELL_2003_GR
        );
        host.remove("flux_g");
        assert_eq!(
            stellar_mass(&host, Some(0.05), None).unwrap().method,
            CLUVER_2014_W1
        );
    }

    #[test]
    fn galactic_extinction_is_undone() {
        let ebv = 0.1;
        let mut dimmed = red_galaxy();
        for band in ["g", "r", "i", "w1", "w2", "w3"] {
            let key = format!("flux_{band}");
            let f = dimmed.get_f64(&key).unwrap();
            dimmed.insert(
                key,
                f * 10f64.powf(-0.4 * extinction_coefficient(band) * ebv),
            );
        }
        dimmed.insert("ebv", ebv);
        let clear = stellar_mass(&red_galaxy(), Some(0.05), None).unwrap();
        let dimmed = stellar_mass(&dimmed, Some(0.05), None).unwrap();
        assert_close!(dimmed.log_value, clear.log_value, epsilon = 1e-9);
    }

    #[test]
    fn a_redshift_independent_distance_wins() {
        let by_z = stellar_mass(&red_galaxy(), Some(0.05), None).unwrap();
        let by_distance = stellar_mass(&red_galaxy(), Some(0.05), Some(100.0)).unwrap();
        assert!(by_distance.log_value < by_z.log_value);
    }

    #[test]
    fn no_distance_or_too_far_means_no_estimate() {
        assert!(stellar_mass(&red_galaxy(), None, None).is_none());
        assert!(stellar_mass(&red_galaxy(), Some(0.8), None).is_none());
        let mut no_ebv = red_galaxy();
        no_ebv.remove("ebv");
        assert!(stellar_mass(&no_ebv, Some(0.05), None).is_none());
    }

    #[test]
    fn w1_mass_clamps_the_color_to_the_calibrated_range() {
        let dm = distance_modulus(100.0);
        let estimate = cluver_2014(&red_galaxy(), dm, 0.0).unwrap();
        // W1-W2 (Vega) = (16.5 - 2.699) - (17.1 - 3.339) = 0.04, inside the range.
        let w1 = 16.5 - W1_AB_TO_VEGA;
        let expected = -2.54 * 0.04 - 0.17 - 0.4 * (w1 - dm - SUN_ABS_MAG_W1_VEGA);
        assert_close!(estimate.log_value, expected, epsilon = 1e-9);
    }

    #[test]
    fn sfr_subtracts_the_stellar_w3() {
        let host = red_galaxy();
        let total = star_formation_rate(&host, Some(0.05), None).unwrap();
        let mut no_w1 = host.clone();
        no_w1.remove("flux_w1");
        let unsubtracted = star_formation_rate(&no_w1, Some(0.05), None).unwrap();
        assert!(total.log_value < unsubtracted.log_value);
        assert_eq!(total.method, CLUVER_2017_W3);
    }

    #[test]
    fn sfr_needs_a_w3_detection() {
        let mut host = red_galaxy();
        host.remove("flux_ivar_w3");
        assert!(star_formation_rate(&host, Some(0.05), None).is_none());
    }
}
