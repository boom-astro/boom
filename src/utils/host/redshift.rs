//! Redshift-agreement term of the host posterior.
//!
//! Compares the transient's redshift with each candidate's own redshift and
//! uncertainty. The candidate's redshift is a mixture of a core, whose width is
//! the catalogued uncertainty scaled per source, and a broad outlier component:
//!
//! `L = [(1 - eps) N(z_t | z_g, sigma) + eps U] / U`, with `U = 1 / outlier_range`,
//! `sigma^2 = (k * sigma_g)^2 + sigma_t^2 + sigma_floor^2`.
//!
//! The ratio to the outlier density makes the factor 1.0 where a candidate carries
//! no information (missing redshift on either side), so it never penalises a
//! galaxy for lacking a redshift.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use super::catalog::SPECTROSCOPIC;
use super::types::GalaxyCandidate;

/// Mixture widths of one redshift source.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct SourceWidths {
    /// Multiplies the catalogued redshift uncertainty of this source.
    pub width_scale: f64,
    /// Weight of the broad outlier component, 0 to 1.
    pub outlier_fraction: f64,
}

impl Default for SourceWidths {
    fn default() -> Self {
        Self {
            width_scale: 1.0,
            outlier_fraction: 0.01,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct RedshiftTermConfig {
    /// Off by default: the posterior is then unchanged.
    pub enabled: bool,
    /// Added in quadrature to every width, for peculiar velocities and redshift
    /// zero-point offsets.
    pub sigma_floor: f64,
    /// Width used for a non-spectroscopic candidate that carries no uncertainty
    /// (NED-LVS photometric redshifts).
    pub default_sigma: f64,
    /// Redshift range the outlier component spreads over.
    pub outlier_range: f64,
    /// Widths for a source with no entry in `sources`.
    pub default_widths: SourceWidths,
    /// Widths by `GalaxyCandidate::redshift_catalog`, e.g. `LSDR10`.
    pub sources: HashMap<String, SourceWidths>,
}

impl Default for RedshiftTermConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            sigma_floor: 0.01,
            default_sigma: 0.03,
            outlier_range: 0.4,
            default_widths: SourceWidths::default(),
            sources: HashMap::new(),
        }
    }
}

/// Redshift-agreement factor for one candidate; 1.0 when either redshift is missing.
pub fn redshift_likelihood(
    transient_redshift: Option<f64>,
    transient_redshift_err: Option<f64>,
    galaxy: &GalaxyCandidate,
    config: &RedshiftTermConfig,
) -> f64 {
    let (Some(z_t), Some(z_g)) = (transient_redshift, galaxy.redshift) else {
        return 1.0;
    };
    if !z_t.is_finite() || !z_g.is_finite() || config.outlier_range <= 0.0 {
        return 1.0;
    }
    let widths = galaxy
        .redshift_catalog
        .as_deref()
        .and_then(|catalog| config.sources.get(catalog))
        .copied()
        .unwrap_or(config.default_widths);
    let sigma_g = match galaxy.redshift_err {
        Some(err) if err.is_finite() && err > 0.0 => err,
        _ if galaxy.redshift_type.as_deref() == Some(SPECTROSCOPIC) => 0.0,
        _ => config.default_sigma,
    };
    let sigma_t = transient_redshift_err
        .filter(|e| e.is_finite() && *e > 0.0)
        .unwrap_or(0.0);
    let sigma =
        ((widths.width_scale * sigma_g).powi(2) + sigma_t.powi(2) + config.sigma_floor.powi(2))
            .sqrt();
    if sigma <= 0.0 {
        return 1.0;
    }
    let eps = widths.outlier_fraction.clamp(0.0, 1.0);
    let uniform = 1.0 / config.outlier_range;
    let core = (-0.5 * ((z_t - z_g) / sigma).powi(2)).exp()
        / (sigma * (2.0 * std::f64::consts::PI).sqrt());
    ((1.0 - eps) * core + eps * uniform) / uniform
}

#[cfg(test)]
mod tests {
    use super::*;

    fn galaxy(
        z: Option<f64>,
        err: Option<f64>,
        kind: Option<&str>,
        catalog: Option<&str>,
    ) -> GalaxyCandidate {
        GalaxyCandidate {
            ra: 0.0,
            dec: 0.0,
            a_arcsec: 5.0,
            b_arcsec: 3.0,
            pa_deg: 0.0,
            redshift: z,
            redshift_err: err,
            redshift_type: kind.map(str::to_string),
            redshift_catalog: catalog.map(str::to_string),
            redshift_source_id: None,
            dist_mpc: None,
            dist_mpc_method: None,
            mag: None,
            mag_err: None,
            objtype: None,
            objname: None,
            catalog: None,
            size_is_isophotal: true,
            diam_survey: None,
            orientation_is_nominal: false,
            rex_snr_band: None,
            r_flux: None,
        }
    }

    fn on() -> RedshiftTermConfig {
        RedshiftTermConfig {
            enabled: true,
            ..Default::default()
        }
    }

    #[test]
    fn missing_redshift_on_either_side_is_neutral() {
        let g = galaxy(Some(0.05), Some(0.02), Some("photometric"), Some("LSDR10"));
        assert_close!(redshift_likelihood(None, None, &g, &on()), 1.0);
        let none = galaxy(None, None, None, None);
        assert_close!(redshift_likelihood(Some(0.05), None, &none, &on()), 1.0);
    }

    #[test]
    fn agreement_beats_disagreement() {
        let g = galaxy(Some(0.05), Some(0.02), Some("photometric"), Some("LSDR10"));
        let near = redshift_likelihood(Some(0.052), None, &g, &on());
        let far = redshift_likelihood(Some(0.20), None, &g, &on());
        assert!(near > 1.0, "agreement should boost: {near}");
        assert!(far < 0.1, "a 0.15 mismatch should be penalised: {far}");
        assert!(far > 0.0, "the outlier component keeps the factor positive");
    }

    #[test]
    fn far_mismatch_floor_is_the_outlier_fraction() {
        let g = galaxy(Some(0.05), Some(0.01), Some("photometric"), Some("LSDR10"));
        let floor = redshift_likelihood(Some(0.35), None, &g, &on());
        assert_close!(floor, 0.01, epsilon = 1e-6);
    }

    #[test]
    fn width_scale_is_per_source() {
        let mut cfg = on();
        cfg.sources.insert(
            "LSDR10".to_string(),
            SourceWidths {
                width_scale: 3.0,
                outlier_fraction: 0.0,
            },
        );
        let dr10 = galaxy(Some(0.05), Some(0.02), Some("photometric"), Some("LSDR10"));
        let other = galaxy(Some(0.05), Some(0.02), Some("photometric"), Some("LSDR9"));
        // A 0.08 mismatch is 4 sigma for the default width but about 1.3 sigma once scaled.
        let wide = redshift_likelihood(Some(0.13), None, &dr10, &cfg);
        let narrow = redshift_likelihood(Some(0.13), None, &other, &cfg);
        assert!(wide > 10.0 * narrow, "{wide} vs {narrow}");
    }

    #[test]
    fn spectroscopic_candidate_uses_the_floor_width() {
        let spec = galaxy(Some(0.05), None, Some(SPECTROSCOPIC), Some("DESI_DR1"));
        let phot = galaxy(Some(0.05), None, Some("photometric"), Some("NED"));
        // Both 0.03 away: tight for a spectroscopic width, ordinary for the default photometric one.
        let s = redshift_likelihood(Some(0.08), None, &spec, &on());
        let p = redshift_likelihood(Some(0.08), None, &phot, &on());
        assert!(p > s, "{p} vs {s}");
    }

    #[test]
    fn transient_uncertainty_widens_the_core() {
        let g = galaxy(Some(0.05), Some(0.01), Some("photometric"), Some("LSDR10"));
        let tight = redshift_likelihood(Some(0.09), None, &g, &on());
        let loose = redshift_likelihood(Some(0.09), Some(0.05), &g, &on());
        assert!(loose > tight);
    }

    #[test]
    fn core_integrates_to_one_in_the_ratio() {
        // With no outlier component, the factor times U is a normalised Gaussian in z_t.
        let mut cfg = on();
        cfg.default_widths.outlier_fraction = 0.0;
        let g = galaxy(Some(0.2), Some(0.02), Some("photometric"), Some("LSDR10"));
        let uniform = 1.0 / cfg.outlier_range;
        let dz = 1e-4;
        let total: f64 = (0..4000)
            .map(|i| redshift_likelihood(Some(i as f64 * dz), None, &g, &cfg) * uniform * dz)
            .sum();
        assert_close!(total, 1.0, epsilon = 1e-3);
    }
}
