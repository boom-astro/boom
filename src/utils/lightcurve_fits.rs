use crate::utils::lightcurves::{Band, PhotometryMag};
use lightcurve_fitting::{
    build_flux_bands, build_mag_bands, fit_kilonova, fit_parametric_model, fit_thermal,
    kilonova_feature_options, BandData, KilonovaOptions, KilonovaResult, ParametricBandResult,
    SviModelName, UncertaintyMethod,
};
use rayon::prelude::*;
use serde::Serialize;
use std::collections::HashMap;
use std::panic::{catch_unwind, AssertUnwindSafe};

const DAYS_BEFORE_PEAK: f64 = 50.0;
const DAYS_AFTER_PEAK: f64 = 100.0;
const ARNETT_BANDS: [&str; 3] = ["g", "r", "i"];
const MIN_BAND_POINTS: usize = 5;
/// The kilonova fit covers this many days from the first alert; a kilonova has
/// faded below ZTF's limits by then.
const KILONOVA_DAYS: f64 = 10.0;

#[derive(Debug, Serialize)]
pub struct ArnettBandFit {
    pub t0: f64,
    pub t0_err: Option<f64>,
    pub tau_m: f64,
    pub tau_m_err: Option<f64>,
    pub ni_fraction: f64,
    pub ni_fraction_err: Option<f64>,
    pub mag_chi2: Option<f64>,
    pub n_points: i32,
}

#[derive(Debug, Default, Serialize)]
pub struct ArnettFit {
    pub g: Option<ArnettBandFit>,
    pub r: Option<ArnettBandFit>,
    pub i: Option<ArnettBandFit>,
}

#[derive(Debug, Default, Serialize)]
pub struct ThermalFit {
    pub log_temp_start: Option<f64>,
    pub log_temp_start_err: Option<f64>,
    pub log_temp_latest: Option<f64>,
    pub cooling_rate: Option<f64>,
    pub cooling_rate_err: Option<f64>,
    pub chi2: Option<f64>,
    pub n_color_obs: i32,
    pub n_bands_used: i32,
}

#[derive(Debug, Serialize)]
pub struct KilonovaFit {
    pub prior_cost: f64,
    pub chi2: f64,
    pub free_chi2: f64,
    pub t_exp: f64,
    pub a1: f64,
    pub a2: f64,
    pub log_t1: f64,
    pub beta: f64,
    pub free_log_t1: f64,
    pub free_beta: f64,
    pub t_peak_bol: Option<f64>,
    pub last_nondetection: Option<f64>,
    pub n_points: i32,
    pub n_bands: i32,
}

#[derive(Debug, Default)]
pub struct LightcurveFits {
    pub arnett: ArnettFit,
    pub thermal: ThermalFit,
    pub kilonova: Option<KilonovaFit>,
}

/// One alert's photometry up to its epoch.
#[derive(Debug, Default)]
pub struct FitInput {
    pub epoch: f64,
    /// Positive detections, alert and forced.
    pub detections: Vec<PhotometryMag>,
    /// The object's first positive alert.
    pub first_alert: Option<f64>,
    /// Non-detections as (time, limiting magnitude).
    pub limits: Vec<(f64, f32)>,
}

fn finite(x: f64) -> Option<f64> {
    x.is_finite().then_some(x)
}

fn around_peak(lightcurve: &[PhotometryMag]) -> Vec<&PhotometryMag> {
    let Some(peak) = lightcurve
        .iter()
        .filter(|p| p.mag.is_finite())
        .min_by(|a, b| a.mag.total_cmp(&b.mag))
    else {
        return Vec::new();
    };
    lightcurve
        .iter()
        .filter(|p| (-DAYS_BEFORE_PEAK..=DAYS_AFTER_PEAK).contains(&(p.time - peak.time)))
        .collect()
}

fn arnett_band_fit(result: &ParametricBandResult, jd_min: f64) -> Option<ArnettBandFit> {
    let mu = &result.svi_mu;
    let sigma: Vec<f64> = result.svi_log_sigma.iter().map(|s| s.exp()).collect();
    if mu.len() < 4 || sigma.len() < 4 {
        return None;
    }
    let tau_m = finite(mu[2].exp())?;
    let ni_fraction = finite(1.0 / (1.0 + (-mu[3]).exp()))?;
    Some(ArnettBandFit {
        t0: finite(mu[1] + jd_min)?,
        t0_err: finite(sigma[1]),
        tau_m,
        tau_m_err: finite(tau_m * sigma[2]),
        ni_fraction,
        ni_fraction_err: finite(ni_fraction * (1.0 - ni_fraction) * sigma[3]),
        mag_chi2: result.mag_chi2.and_then(finite),
        n_points: result.n_obs as i32,
    })
}

fn fit_arnett(mut bands: HashMap<String, BandData>, jd_min: f64) -> ArnettFit {
    bands.retain(|name, data| {
        ARNETT_BANDS.contains(&name.as_str()) && data.times.len() >= MIN_BAND_POINTS
    });
    let mut fit = ArnettFit::default();
    if bands.is_empty() {
        return fit;
    }
    let results = fit_parametric_model(
        &bands,
        false,
        UncertaintyMethod::Laplace,
        Some(SviModelName::Arnett),
    );
    for result in &results {
        let slot = match result.band.as_str() {
            "g" => &mut fit.g,
            "r" => &mut fit.r,
            "i" => &mut fit.i,
            _ => continue,
        };
        *slot = arnett_band_fit(result, jd_min);
    }
    fit
}

fn fit_temperature(bands: HashMap<String, BandData>) -> ThermalFit {
    let Some(result) = fit_thermal(&bands, None) else {
        return ThermalFit::default();
    };
    ThermalFit {
        log_temp_start: result.log_temp_peak.and_then(finite),
        log_temp_start_err: result.log_temp_peak_err.and_then(finite),
        log_temp_latest: result.log_temp_latest.and_then(finite),
        cooling_rate: result.cooling_rate.and_then(finite),
        cooling_rate_err: result.cooling_rate_err.and_then(finite),
        chi2: result.chi2.and_then(finite),
        n_color_obs: result.n_color_obs as i32,
        n_bands_used: result.n_bands_used as i32,
    }
}

/// The bandpass name `fit_kilonova` knows a band by.
fn kilonova_band(band: &Band) -> Option<&'static str> {
    match band {
        Band::G => Some("ztfg"),
        Band::R => Some("ztfr"),
        Band::I => Some("ztfi"),
        _ => None,
    }
}

/// The latest limit before `first` and deeper than it: a shallower one does not
/// rule the source out.
fn last_nondetection(limits: &[(f64, f32)], first: &PhotometryMag) -> Option<f64> {
    limits
        .iter()
        .filter(|(time, mag)| *time < first.time && *mag > first.mag)
        .map(|(time, _)| *time)
        .max_by(f64::total_cmp)
}

fn kilonova_fit(
    result: &KilonovaResult,
    t_ref: f64,
    last_nondetection: Option<f64>,
) -> Option<KilonovaFit> {
    let n = result.n_obs as f64;
    let held = |i: usize| result.kn_prior.params.get(i).copied().and_then(finite);
    let free = |i: usize| result.free.params.get(i).copied().and_then(finite);
    Some(KilonovaFit {
        prior_cost: finite(result.prior_cost)?,
        chi2: finite(result.kn_prior.chi2 / n)?,
        free_chi2: finite(result.free.chi2 / n)?,
        t_exp: finite(result.kn_prior.t_exp + t_ref)?,
        a1: held(1)?,
        a2: held(2)?,
        log_t1: held(3)?,
        beta: held(4)?,
        free_log_t1: free(3)?,
        free_beta: free(4)?,
        t_peak_bol: result.t_peak_bol.and_then(finite),
        last_nondetection,
        n_points: result.n_obs as i32,
        n_bands: result.bands_used.len() as i32,
    })
}

/// Chromatic blackbody fit with a kilonova prior, from the first alert, while
/// the alert is at most `KILONOVA_DAYS` after it.
fn fit_kilonova_early(input: &FitInput) -> Option<KilonovaFit> {
    let first_alert = input.first_alert?;
    if input.epoch - first_alert > KILONOVA_DAYS {
        return None;
    }
    let points: Vec<(&PhotometryMag, &str)> = input
        .detections
        .iter()
        .filter(|p| p.time >= first_alert)
        .filter_map(|p| kilonova_band(&p.band).map(|band| (p, band)))
        .collect();
    let (first, _) = points.iter().min_by(|a, b| a.0.time.total_cmp(&b.0.time))?;
    let t_ref = first.time;
    let mut bands: HashMap<String, BandData> = HashMap::new();
    for (p, band) in &points {
        let data = bands.entry(band.to_string()).or_insert_with(|| BandData {
            times: Vec::new(),
            values: Vec::new(),
            errors: Vec::new(),
        });
        data.times.push(p.time - t_ref);
        data.values.push(p.mag as f64);
        data.errors.push(p.mag_err as f64);
    }
    let last_nondetection = last_nondetection(&input.limits, first);
    let options = KilonovaOptions {
        t_last_nondet: last_nondetection.map(|t| t - t_ref),
        ..kilonova_feature_options()
    };
    kilonova_fit(&fit_kilonova(&bands, &options)?, t_ref, last_nondetection)
}

pub fn fit(input: &FitInput) -> LightcurveFits {
    let kilonova = fit_kilonova_early(input);
    let points = around_peak(&input.detections);
    if points.is_empty() {
        return LightcurveFits {
            kilonova,
            ..Default::default()
        };
    }
    let times: Vec<f64> = points.iter().map(|p| p.time).collect();
    let mags: Vec<f64> = points.iter().map(|p| p.mag as f64).collect();
    let errs: Vec<f64> = points.iter().map(|p| p.mag_err as f64).collect();
    let bands: Vec<String> = points.iter().map(|p| p.band.to_string()).collect();
    let jd_min = times.iter().copied().fold(f64::INFINITY, f64::min);
    LightcurveFits {
        arnett: fit_arnett(build_flux_bands(&times, &mags, &errs, &bands), jd_min),
        thermal: fit_temperature(build_mag_bands(&times, &mags, &errs, &bands)),
        kilonova,
    }
}

pub fn fit_many(inputs: &[FitInput]) -> Vec<Option<LightcurveFits>> {
    inputs
        .par_iter()
        .map(|input| catch_unwind(AssertUnwindSafe(|| fit(input))).ok())
        .collect()
}

#[cfg(test)]
mod kilonova_tests {
    use super::*;
    use lightcurve_fitting::{kilonova_mags, KilonovaPrior};

    const T_EXP: f64 = 2460000.0;
    const DISTANCE_MODULUS: f64 = 33.0;

    fn point(time: f64, mag: f64, band: Band) -> PhotometryMag {
        PhotometryMag {
            time,
            mag: mag as f32,
            mag_err: 0.05,
            band,
        }
    }

    /// The prior's mean kilonova at 40 Mpc, in g and r.
    fn kilonova(days: &[f64]) -> Vec<PhotometryMag> {
        let params = KilonovaPrior::default().dominant_mean();
        let mut points = Vec::new();
        for (band, name) in [(Band::G, "ztfg"), (Band::R, "ztfr")] {
            let mags = kilonova_mags(&params, days, name).unwrap();
            for (day, mag) in days.iter().zip(mags) {
                points.push(point(T_EXP + day, mag + DISTANCE_MODULUS, band.clone()));
            }
        }
        points.sort_by(|a, b| a.time.total_cmp(&b.time));
        points
    }

    fn input(detections: Vec<PhotometryMag>, first_alert: f64, epoch: f64) -> FitInput {
        FitInput {
            epoch,
            detections,
            first_alert: Some(first_alert),
            limits: vec![(T_EXP - 0.5, 21.5), (T_EXP - 0.2, 17.0)],
        }
    }

    #[test]
    fn a_kilonova_fits_from_its_first_alert() {
        let days = [0.5, 1.0, 1.5, 2.5, 3.5];
        let mut detections = vec![point(T_EXP - 20.0, 20.4, Band::R)];
        detections.extend(kilonova(&days));
        let fits = fit(&input(detections, T_EXP + 0.5, T_EXP + 3.5));
        let kn = fits.kilonova.expect("kilonova fit");
        assert_eq!(kn.n_points, 10);
        assert_eq!(kn.n_bands, 2);
        assert_eq!(kn.last_nondetection, Some(T_EXP - 0.5));
        assert!(kn.prior_cost < 2.0, "prior_cost {}", kn.prior_cost);
        assert!((kn.t_exp - T_EXP).abs() < 0.5, "t_exp {}", kn.t_exp);
    }

    #[test]
    fn a_slow_riser_pays_for_the_prior() {
        let mut detections = Vec::new();
        for day in [0.0, 1.0, 2.0, 3.0, 5.0, 7.0, 9.0] {
            detections.push(point(T_EXP + day, 19.5 - 0.15 * day, Band::G));
            detections.push(point(T_EXP + day, 19.4 - 0.15 * day, Band::R));
        }
        let fits = fit(&input(detections, T_EXP, T_EXP + 9.0));
        let kn = fits.kilonova.expect("kilonova fit");
        assert!(kn.prior_cost > 10.0, "prior_cost {}", kn.prior_cost);
    }

    #[test]
    fn no_kilonova_fit_more_than_ten_days_after_the_first_alert() {
        let detections = kilonova(&[0.5, 1.0, 1.5, 2.5, 3.5]);
        let fits = fit(&input(detections, T_EXP + 0.5, T_EXP + 11.0));
        assert!(fits.kilonova.is_none());
    }

    #[test]
    fn no_kilonova_fit_without_an_alert() {
        let detections = kilonova(&[0.5, 1.0, 1.5, 2.5, 3.5]);
        let mut input = input(detections, T_EXP + 0.5, T_EXP + 3.5);
        input.first_alert = None;
        assert!(fit(&input).kilonova.is_none());
    }

    #[test]
    fn only_a_deeper_earlier_limit_bounds_the_explosion() {
        let first = point(T_EXP, 19.0, Band::R);
        let limits = [
            (T_EXP - 2.0, 20.5),
            (T_EXP - 1.0, 18.0),
            (T_EXP + 1.0, 21.0),
        ];
        assert_eq!(last_nondetection(&limits, &first), Some(T_EXP - 2.0));
        assert_eq!(last_nondetection(&limits[1..], &first), None);
    }
}
