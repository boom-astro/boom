//! Point-source point-lens microlensing fits of alert light curves.
//!
//! Parameters follow BAGLE's `PSPL_Phot_Par_Param1` (barycentric t0 and πE),
//! so a fit can seed BAGLE or any sampler using the same model. Fits use the
//! signed difference fluxes from alert and forced photometry: each band's
//! blend flux is therefore relative to its reference image, and the source
//! flux is the lensed star's own flux.
//!
//! Parallax needs the observer's barycentric position, taken from the DE440s
//! kernel once [`crate::utils::nbody::load_planets`] has run; without it the
//! fit has no parallax.

use crate::utils::lightcurves::Band;
use kete_core::ephemeris::Ephemeris;
use kete_core::time::{Time, TDB};
use kete_spice::prelude::SpiceEphemeris;
use lightcurve_fitting::{fit_pspl, parallax_offsets, PsplBand, PsplFitOptions, PsplFitResult};
use rayon::prelude::*;
use serde::Serialize;
use std::collections::BTreeMap;
use std::panic::{catch_unwind, AssertUnwindSafe};

/// Microlensing is fit only within this Galactic latitude (deg), where nearly all events are.
pub const MAX_ABS_GALACTIC_LATITUDE: f64 = 20.0;
const MIN_POINTS: usize = 10;
/// Points at ≥ 5σ needed before a light curve is worth fitting.
const MIN_DETECTIONS: usize = 3;
const MJD_OFFSET: f64 = 2_400_000.5;
const SUN: i32 = 10;
const EARTH: i32 = 399;
/// Sun–Earth L2 lies about 1.5 million km beyond Earth from the Sun.
const L2_DISTANCE_AU: f64 = 0.01;
/// Photometry closer than this in time (days, about 1 s) is one exposure.
const SAME_EXPOSURE: f64 = 1e-5;
const EPHEMERIS_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(120);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Observer {
    Earth,
    /// Roman, approximated by the Sun–Earth L2 point.
    SunEarthL2,
}

#[derive(Debug, Clone)]
pub struct FluxPoint {
    pub jd: f64,
    /// Difference flux in nJy.
    pub flux: f64,
    pub flux_err: f64,
    pub band: Band,
}

#[derive(Debug, Clone)]
pub struct MicrolensingInput {
    pub ra: f64,
    pub dec: f64,
    pub observer: Observer,
    /// Earlier entries win when two report the same exposure, so put alert photometry first.
    pub points: Vec<FluxPoint>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MicrolensingBandFit {
    pub band: String,
    /// Lensed source flux in nJy.
    pub source_flux: f64,
    pub source_flux_err: Option<f64>,
    /// AB magnitude of the source (BAGLE's mag_src), when its flux is positive.
    pub source_mag: Option<f64>,
    /// Blend flux in nJy relative to the reference image.
    pub blend_flux: f64,
    pub blend_flux_err: Option<f64>,
    pub n_points: i32,
}

/// BAGLE `PSPL_Phot_Par_Param1` names; t0 is a JD here (BAGLE's MJD + 2400000.5).
/// With parallax, t0 and u0_amp describe the closest approach as seen from the
/// barycenter, while peak_magnification is the peak the observer sees.
#[derive(Debug, Clone, Serialize)]
pub struct MicrolensingFit {
    pub t0: f64,
    pub t0_err: Option<f64>,
    pub u0_amp: f64,
    pub u0_amp_err: Option<f64>,
    #[serde(rename = "tE")]
    pub te: f64,
    #[serde(rename = "tE_err")]
    pub te_err: Option<f64>,
    #[serde(rename = "piE_E")]
    pub pie_e: f64,
    #[serde(rename = "piE_E_err")]
    pub pie_e_err: Option<f64>,
    #[serde(rename = "piE_N")]
    pub pie_n: f64,
    #[serde(rename = "piE_N_err")]
    pub pie_n_err: Option<f64>,
    /// Whether πE improved the fit enough to keep; if not, πE is 0 and u0_amp ≥ 0.
    pub parallax: bool,
    /// "earth" or "L2", as BAGLE's obsLocation would name the observer.
    pub observer: String,
    pub peak_magnification: f64,
    pub chi2: f64,
    pub chi2_no_parallax: f64,
    /// χ² of a constant flux per band; `delta_chi2` is its improvement.
    pub chi2_flat: f64,
    pub delta_chi2: f64,
    pub reduced_chi2: f64,
    pub n_points: i32,
    /// Longest time-ordered run of same-sign residuals beyond 3σ, a sign of an
    /// anomaly such as a planet or binary lens.
    pub max_outlier_run: i32,
    pub bands: Vec<MicrolensingBandFit>,
}

pub fn galactic_latitude(ra: f64, dec: f64) -> f64 {
    flare::spatial::radec2lb(ra, dec).1
}

/// Whether a light curve at (ra, dec) is worth a microlensing fit.
fn worth_fitting(ra: f64, dec: f64, bands: &BTreeMap<String, Vec<&FluxPoint>>) -> bool {
    let points = || bands.values().flatten();
    galactic_latitude(ra, dec).abs() <= MAX_ABS_GALACTIC_LATITUDE
        && points().count() >= MIN_POINTS
        && points().filter(|p| p.flux >= 5.0 * p.flux_err).count() >= MIN_DETECTIONS
}

fn observer_xyz(eph: &SpiceEphemeris, jd: f64, observer: Observer) -> Option<[f64; 3]> {
    let t = Time::<TDB>::new(jd);
    let earth = eph.try_get_state_with_center(EARTH, t, 0).ok()?.pos;
    let e = [earth[0], earth[1], earth[2]];
    match observer {
        Observer::Earth => Some(e),
        Observer::SunEarthL2 => {
            let sun = eph.try_get_state_with_center(SUN, t, 0).ok()?.pos;
            let d = [e[0] - sun[0], e[1] - sun[1], e[2] - sun[2]];
            let r = (d[0] * d[0] + d[1] * d[1] + d[2] * d[2]).sqrt();
            Some([0, 1, 2].map(|k| e[k] + L2_DISTANCE_AU * d[k] / r))
        }
    }
}

/// P(t) per time, or None when the planetary kernel is not loaded or does not cover them.
fn observer_offsets(ra: f64, dec: f64, jds: &[f64], observer: Observer) -> Option<Vec<[f64; 2]>> {
    let eph = SpiceEphemeris::loaded().ok()?;
    let xyz: Option<Vec<[f64; 3]>> = jds
        .iter()
        .map(|&jd| observer_xyz(&eph, jd, observer))
        .collect();
    Some(parallax_offsets(ra, dec, &xyz?))
}

/// Points grouped by band, one per exposure, sorted by time.
fn by_band(points: &[FluxPoint]) -> BTreeMap<String, Vec<&FluxPoint>> {
    let mut bands: BTreeMap<String, Vec<(usize, &FluxPoint)>> = BTreeMap::new();
    for (i, p) in points
        .iter()
        .enumerate()
        .filter(|(_, p)| p.jd.is_finite() && p.flux.is_finite() && p.flux_err > 0.0)
    {
        bands.entry(p.band.to_string()).or_default().push((i, p));
    }
    bands
        .into_iter()
        .map(|(band, mut pts)| {
            pts.sort_by(|a, b| a.1.jd.total_cmp(&b.1.jd));
            let mut kept: Vec<(usize, &FluxPoint)> = Vec::with_capacity(pts.len());
            for (i, p) in pts {
                match kept.last_mut() {
                    Some(last) if p.jd - last.1.jd <= SAME_EXPOSURE => {
                        if i < last.0 {
                            *last = (i, p);
                        }
                    }
                    _ => kept.push((i, p)),
                }
            }
            (band, kept.into_iter().map(|(_, p)| p).collect())
        })
        .collect()
}

fn finite(x: Option<f64>) -> Option<f64> {
    x.filter(|v| v.is_finite())
}

fn to_fit(r: PsplFitResult, names: Vec<String>, observer: Observer) -> MicrolensingFit {
    let reduced_chi2 = r.reduced_chi2();
    let delta_chi2 = r.delta_chi2();
    let bands = names
        .into_iter()
        .zip(r.bands)
        .filter_map(|(band, b)| {
            let b = b?;
            Some(MicrolensingBandFit {
                band,
                source_flux: b.source_flux,
                source_flux_err: finite(b.source_flux_err),
                // 31.4 is the AB zero point for nJy.
                source_mag: (b.source_flux > 0.0).then(|| 31.4 - 2.5 * b.source_flux.log10()),
                blend_flux: b.blend_flux,
                blend_flux_err: finite(b.blend_flux_err),
                n_points: b.n_points as i32,
            })
        })
        .collect();
    MicrolensingFit {
        t0: r.params.t0 + MJD_OFFSET,
        t0_err: finite(r.t0_err),
        u0_amp: r.params.u0_amp,
        u0_amp_err: finite(r.u0_amp_err),
        te: r.params.te,
        te_err: finite(r.te_err),
        pie_e: r.params.pie_e,
        pie_e_err: finite(r.pie_e_err),
        pie_n: r.params.pie_n,
        pie_n_err: finite(r.pie_n_err),
        parallax: r.parallax,
        observer: match observer {
            Observer::Earth => "earth",
            Observer::SunEarthL2 => "L2",
        }
        .to_string(),
        peak_magnification: r.peak_magnification,
        chi2: r.chi2,
        chi2_no_parallax: r.chi2_no_parallax,
        chi2_flat: r.chi2_flat,
        delta_chi2,
        reduced_chi2,
        n_points: r.n_points as i32,
        max_outlier_run: r.max_outlier_run as i32,
        bands,
    }
}

/// None when the light curve is outside the Galactic plane, too sparse, or cannot be fit.
pub fn fit(input: &MicrolensingInput) -> Option<MicrolensingFit> {
    fit_with_offsets(input, |jds| {
        observer_offsets(input.ra, input.dec, jds, input.observer)
    })
}

/// `offsets` gives P(t) at each JD; None fits without parallax.
fn fit_with_offsets(
    input: &MicrolensingInput,
    offsets: impl Fn(&[f64]) -> Option<Vec<[f64; 2]>>,
) -> Option<MicrolensingFit> {
    let grouped = by_band(&input.points);
    if !worth_fitting(input.ra, input.dec, &grouped) {
        return None;
    }
    let mut names = Vec::with_capacity(grouped.len());
    let mut bands = Vec::with_capacity(grouped.len());
    for (name, points) in grouped {
        let jds: Vec<f64> = points.iter().map(|p| p.jd).collect();
        bands.push(PsplBand {
            times: jds.iter().map(|jd| jd - MJD_OFFSET).collect(),
            flux: points.iter().map(|p| p.flux).collect(),
            flux_err: points.iter().map(|p| p.flux_err).collect(),
            parallax: offsets(&jds),
        });
        names.push(name);
    }
    let result = fit_pspl(&bands, &PsplFitOptions::default())?;
    Some(to_fit(result, names, input.observer))
}

/// Load (downloading on first use) the planetary kernel for parallax. Without it
/// fits still run, without parallax, so a slow download must not stall startup.
pub async fn load_ephemeris() {
    let load = tokio::time::timeout(EPHEMERIS_TIMEOUT, crate::utils::nbody::load_planets());
    match load.await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => tracing::warn!(
            "no planetary ephemeris, so microlensing fits skip parallax: {}",
            e
        ),
        Err(_) => {
            tracing::warn!("planetary ephemeris timed out, so microlensing fits skip parallax")
        }
    }
}

/// Difference-flux points from `(jd, flux, flux_err, band)` up to `jd_max`.
pub fn flux_points<'a>(
    photometry: impl Iterator<Item = (f64, Option<f64>, f64, Option<&'a Band>)>,
    jd_max: f64,
) -> Vec<FluxPoint> {
    photometry
        .filter(|(jd, ..)| *jd <= jd_max)
        .filter_map(|(jd, flux, flux_err, band)| {
            Some(FluxPoint {
                jd,
                flux: flux?,
                flux_err,
                band: band?.clone(),
            })
        })
        .collect()
}

/// The stored form: null when the light curve was not fit, so a backfill can
/// still select alerts on the missing key.
pub fn to_bson(fit: Option<&MicrolensingFit>) -> mongodb::bson::Bson {
    fit.map_or(mongodb::bson::Bson::Null, |f| {
        mongodb::bson::Bson::Document(crate::utils::db::mongify(f))
    })
}

/// `fit` over a batch on the Rayon pool; a panicking fit yields None.
pub fn fit_many(inputs: &[MicrolensingInput]) -> Vec<Option<MicrolensingFit>> {
    inputs
        .par_iter()
        .map(|input| catch_unwind(AssertUnwindSafe(|| fit(input))).ok().flatten())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use lightcurve_fitting::{pspl_magnification, PsplParams};

    // A bulge field at b ≈ -3°.
    const RA: f64 = 270.0;
    const DEC: f64 = -29.0;

    fn event(observer: Observer) -> MicrolensingInput {
        let truth = PsplParams {
            t0: 60500.0,
            u0_amp: 0.2,
            te: 25.0,
            pie_e: 0.0,
            pie_n: 0.0,
        };
        let mut points = Vec::new();
        for (k, band) in [Band::G, Band::R].into_iter().enumerate() {
            let mjd: Vec<f64> = (0..120)
                .map(|i| 60430.0 + 1.5 * i as f64 + 0.03 * k as f64)
                .collect();
            let amp = pspl_magnification(&mjd, &truth, None);
            for (i, (t, a)) in mjd.iter().zip(amp).enumerate() {
                // Deterministic ±1σ scatter.
                let noise = if i % 2 == 0 { 1.0 } else { -1.0 };
                points.push(FluxPoint {
                    jd: t + MJD_OFFSET,
                    flux: 1000.0 * (a - 1.0) + 20.0 * noise,
                    flux_err: 20.0,
                    band: band.clone(),
                });
            }
        }
        MicrolensingInput {
            ra: RA,
            dec: DEC,
            observer,
            points,
        }
    }

    #[test]
    fn skips_high_latitude_and_sparse_light_curves() {
        let mut far = event(Observer::Earth);
        far.dec = 60.0;
        far.ra = 180.0;
        assert!(galactic_latitude(far.ra, far.dec).abs() > MAX_ABS_GALACTIC_LATITUDE);
        assert!(fit(&far).is_none());

        let mut sparse = event(Observer::Earth);
        sparse.points.truncate(MIN_POINTS - 1);
        assert!(fit(&sparse).is_none());
    }

    #[test]
    fn duplicate_exposures_are_kept_once() {
        let mut input = event(Observer::Earth);
        let first = input.points[0].clone();
        input.points.push(FluxPoint {
            flux: first.flux + 500.0,
            ..first
        });
        let grouped = by_band(&input.points);
        assert_eq!(grouped["g"].len(), 120);
        assert_eq!(grouped["g"][0].flux, input.points[0].flux);
    }

    /// P(t) from a circular Earth orbit, which needs no kernel.
    fn circular_orbit(jds: &[f64]) -> Vec<[f64; 2]> {
        let obliquity = 23.44f64.to_radians();
        let xyz: Vec<[f64; 3]> = jds
            .iter()
            .map(|jd| {
                // JD 2460390.1 is an equinox.
                let lon = std::f64::consts::TAU * (jd - 2_460_390.1) / 365.25;
                let y = -lon.sin();
                [-lon.cos(), y * obliquity.cos(), y * obliquity.sin()]
            })
            .collect();
        parallax_offsets(RA, DEC, &xyz)
    }

    #[test]
    fn recovers_a_difference_flux_event() {
        let input = event(Observer::Earth);
        check_event(&fit_with_offsets(&input, |_| None).expect("fit"));
        check_event(&fit_with_offsets(&input, |jds| Some(circular_orbit(jds))).expect("fit"));
    }

    /// The event has no parallax, so the fit must not claim any.
    fn check_event(fit: &MicrolensingFit) {
        assert!(!fit.parallax, "piE {} {}", fit.pie_e, fit.pie_n);
        // A(0.2) = 5.07.
        assert!(
            (fit.peak_magnification - 5.07).abs() < 0.5,
            "peak {}",
            fit.peak_magnification
        );
        assert!((fit.te - 25.0).abs() < 1.0, "tE {}", fit.te);
        assert!((fit.u0_amp.abs() - 0.2).abs() < 0.02, "u0 {}", fit.u0_amp);
        assert!(
            (fit.t0 - (60500.0 + MJD_OFFSET)).abs() < 0.5,
            "t0 {}",
            fit.t0
        );
        assert!(fit.delta_chi2 > 1000.0);
        let g = fit.bands.iter().find(|b| b.band == "g").expect("g band");
        assert!(
            (g.source_flux - 1000.0).abs() < 50.0,
            "F_S {}",
            g.source_flux
        );
        assert!((g.blend_flux + 1000.0).abs() < 50.0, "F_B {}", g.blend_flux);
        assert!(g.source_mag.is_some_and(|m| (m - 23.9).abs() < 0.1));
    }

    /// Loads the planetary kernel, once per process, if a previous run downloaded it.
    async fn kernel_loaded() -> bool {
        std::path::Path::new(crate::utils::nbody::PLANETS_KERNEL_PATH).exists()
            && crate::utils::nbody::load_planets().await.is_ok()
    }

    #[tokio::test]
    async fn l2_sits_beyond_earth_away_from_the_sun() {
        if !kernel_loaded().await {
            return;
        }
        let eph = SpiceEphemeris::loaded().unwrap();
        let jd = 2_461_000.5;
        let e = observer_xyz(&eph, jd, Observer::Earth).unwrap();
        let l2 = observer_xyz(&eph, jd, Observer::SunEarthL2).unwrap();
        let sun = eph
            .try_get_state_with_center(SUN, Time::<TDB>::new(jd), 0)
            .unwrap()
            .pos;
        let r = |x: [f64; 3]| {
            ((x[0] - sun[0]).powi(2) + (x[1] - sun[1]).powi(2) + (x[2] - sun[2]).powi(2)).sqrt()
        };
        assert!((r(l2) - r(e) - L2_DISTANCE_AU).abs() < 1e-9);
    }

    #[tokio::test]
    async fn fits_parallax_from_the_kernel() {
        if !kernel_loaded().await {
            return;
        }
        let truth = PsplParams {
            t0: 60560.0,
            u0_amp: 0.3,
            te: 120.0,
            pie_e: 0.15,
            pie_n: -0.10,
        };
        // Daily visits in two bulge seasons.
        let mjd: Vec<f64> = (0..700)
            .map(|i| 60380.0 + i as f64)
            .filter(|t| {
                (t - 60310.0).rem_euclid(365.25) > 60.0 && (t - 60310.0).rem_euclid(365.25) < 300.0
            })
            .collect();
        let jds: Vec<f64> = mjd.iter().map(|t| t + MJD_OFFSET).collect();
        let off =
            observer_offsets(RA, DEC, &jds, Observer::Earth).expect("kernel covers 2024-2026");
        let amp = pspl_magnification(&mjd, &truth, Some(&off));
        let points = jds
            .iter()
            .zip(amp)
            .enumerate()
            .map(|(i, (&jd, a))| FluxPoint {
                jd,
                flux: 2000.0 * (a - 1.0) + if i % 2 == 0 { 20.0 } else { -20.0 },
                flux_err: 20.0,
                band: Band::R,
            })
            .collect();
        let fit = fit(&MicrolensingInput {
            ra: RA,
            dec: DEC,
            observer: Observer::Earth,
            points,
        })
        .expect("fit");
        assert!(fit.parallax);
        assert!(
            fit.chi2_no_parallax - fit.chi2 > 100.0,
            "{} vs {}",
            fit.chi2_no_parallax,
            fit.chi2
        );
        assert!(fit.reduced_chi2 < 1.2, "reduced chi2 {}", fit.reduced_chi2);
        assert!((fit.te - 120.0).abs() < 6.0, "tE {}", fit.te);
        // The ecliptic twin flips πE,⊥, so compare the magnitude.
        assert!(
            (fit.pie_e.hypot(fit.pie_n) - 0.18).abs() < 0.04,
            "piE {} {}",
            fit.pie_e,
            fit.pie_n
        );
    }
}
