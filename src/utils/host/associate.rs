use serde::{Deserialize, Serialize};

use super::dlr::{compute_dlr, DlrResult};
use super::ellipse::Ellipse;
use super::error::HostError;
use super::likelihood::{absmag_likelihood, offset_likelihood_with, OFFSET_ALPHA, OFFSET_SCALE};
use super::prior;
use super::redshift::{redshift_likelihood, RedshiftTermConfig};
use super::types::{GalaxyCandidate, HostCandidate, Transient};

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AssociationConfig {
    /// Largest d_DLR still admitted as a candidate, deliberately looser than the
    /// cut a filter would apply so the posterior normalises over the full set.
    pub max_fractional_offset: f64,
    /// Floor on the semi-minor axis, arcsec, for degenerate shapes.
    pub min_b_arcsec: f64,
    pub max_candidates: usize,
    pub use_absmag: bool,
    pub p_unobserved: f64,
    pub require_host_over_none: bool,
    /// Exponent of the offset likelihood, x^(-alpha) exp(-x / scale).
    pub offset_alpha: f64,
    /// Scale of the offset likelihood, in directional light radii.
    pub offset_scale: f64,
    /// Redshift-agreement term; off by default.
    pub redshift: RedshiftTermConfig,
}

impl Default for AssociationConfig {
    fn default() -> Self {
        Self {
            max_fractional_offset: 10.0,
            min_b_arcsec: 0.05,
            max_candidates: 10,
            use_absmag: false,
            p_unobserved: prior::p_unobserved(),
            require_host_over_none: false,
            offset_alpha: OFFSET_ALPHA,
            offset_scale: OFFSET_SCALE,
            redshift: RedshiftTermConfig::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AssociationResult {
    /// Ranked host candidates, best posterior first.
    pub candidates: Vec<HostCandidate>,
    pub best_accepted: bool,
    pub p_none: f64,
    /// Input galaxies considered, before any shape or offset cut.
    pub n_considered: usize,
    /// Galaxies passing the d_DLR cut, counted before `max_candidates` truncates
    /// `candidates`, so a caller can tell when the cap is binding.
    pub n_passed_dlr: usize,
}

struct Scored {
    index: usize,
    dlr: DlrResult,
    dlr_rank: u32,
    posterior_offset: f64,
    posterior_absmag: f64,
    posterior_redshift: f64,
    posterior: f64,
}

pub fn associate_host(
    transient: &Transient,
    candidates: &[GalaxyCandidate],
    config: &AssociationConfig,
) -> Result<AssociationResult, HostError> {
    if candidates.is_empty() {
        return Err(HostError::NoCandidates);
    }

    let mut offsets: Vec<(usize, DlrResult)> = candidates
        .iter()
        .enumerate()
        .filter_map(|(index, galaxy)| {
            let ellipse = Ellipse::from_candidate(galaxy, config.min_b_arcsec).ok()?;
            let dlr = compute_dlr(transient.ra, transient.dec, galaxy.ra, galaxy.dec, &ellipse);
            // A NaN compares false against any bound, so test finiteness explicitly.
            (dlr.fractional_offset.is_finite()
                && dlr.fractional_offset <= config.max_fractional_offset)
                .then_some((index, dlr))
        })
        .collect();

    if offsets.is_empty() {
        return Ok(AssociationResult {
            candidates: Vec::new(),
            best_accepted: false,
            p_none: 1.0,
            n_considered: candidates.len(),
            n_passed_dlr: 0,
        });
    }

    // Rank by offset before the posterior reorders, so `dlr_rank` means "deepest in".
    offsets.sort_by(|a, b| a.1.fractional_offset.total_cmp(&b.1.fractional_offset));

    let mut scored: Vec<Scored> = offsets
        .into_iter()
        .enumerate()
        .map(|(rank, (index, dlr))| {
            let galaxy = &candidates[index];
            let posterior_offset =
                offset_likelihood_with(
                    dlr.fractional_offset,
                    config.offset_alpha,
                    config.offset_scale,
                ) * prior::offset_prior(dlr.fractional_offset, config.max_fractional_offset);
            let posterior_absmag = if config.use_absmag {
                absmag_likelihood(galaxy.mag, galaxy.mag_err, galaxy.redshift)
            } else {
                1.0
            };
            let posterior_redshift = if config.redshift.enabled {
                redshift_likelihood(
                    transient.redshift,
                    transient.redshift_err,
                    galaxy,
                    &config.redshift,
                )
            } else {
                1.0
            };
            Scored {
                index,
                dlr,
                dlr_rank: (rank + 1) as u32,
                posterior_offset,
                posterior_absmag,
                posterior_redshift,
                posterior: posterior_offset * posterior_absmag * posterior_redshift,
            }
        })
        .collect();

    let p_null = prior::p_outside(scored.len()) + config.p_unobserved + prior::p_hostless();
    // Over every candidate, so truncating later does not inflate the survivors.
    let total: f64 = scored.iter().map(|s| s.posterior).sum::<f64>() + p_null;
    let normalisable = total > 0.0 && total.is_finite();

    scored.sort_by(|a, b| b.posterior.total_cmp(&a.posterior));
    let best_accepted = !config.require_host_over_none || scored[0].posterior > p_null;

    let host_candidates: Vec<HostCandidate> = scored
        .iter()
        .take(config.max_candidates)
        .map(|s| HostCandidate {
            galaxy: candidates[s.index].clone(),
            separation_arcsec: s.dlr.separation_arcsec,
            dlr: s.dlr.directional_radius,
            fractional_offset: s.dlr.fractional_offset,
            dlr_rank: s.dlr_rank,
            posterior: if normalisable {
                s.posterior / total
            } else {
                0.0
            },
            posterior_offset: s.posterior_offset,
            posterior_absmag: s.posterior_absmag,
            posterior_redshift: s.posterior_redshift,
        })
        .collect();

    Ok(AssociationResult {
        candidates: host_candidates,
        best_accepted,
        p_none: if normalisable {
            (p_null / total).clamp(0.0, 1.0)
        } else {
            1.0
        },
        n_considered: candidates.len(),
        n_passed_dlr: scored.len(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_galaxy(ra: f64, dec: f64, a: f64, b: f64, pa: f64) -> GalaxyCandidate {
        GalaxyCandidate {
            ra,
            dec,
            a_arcsec: a,
            b_arcsec: b,
            pa_deg: pa,
            redshift: None,
            redshift_err: None,
            redshift_type: None,
            redshift_catalog: None,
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

    #[test]
    fn test_associate_single_nearby() {
        let transient = Transient::new(180.0, 45.0);
        let galaxy = make_galaxy(180.0, 45.0 + 1.0 / 3600.0, 5.0, 3.0, 0.0);

        let result = associate_host(&transient, &[galaxy], &AssociationConfig::default()).unwrap();

        assert_eq!(result.candidates.len(), 1);
        assert!(result.candidates[0].posterior > 0.5);
        assert!(result.p_none < 0.5);
    }

    #[test]
    fn test_associate_empty() {
        let transient = Transient::new(180.0, 45.0);
        assert!(associate_host(&transient, &[], &AssociationConfig::default()).is_err());
    }

    #[test]
    fn test_associate_ranking() {
        let transient = Transient::new(180.0, 45.0);
        let g1 = make_galaxy(180.0, 45.0 + 0.5 / 3600.0, 5.0, 3.0, 0.0);
        let g2 = make_galaxy(180.0, 45.0 + 10.0 / 3600.0, 5.0, 3.0, 0.0);

        let result = associate_host(&transient, &[g1, g2], &AssociationConfig::default()).unwrap();

        assert_eq!(result.candidates.len(), 2);
        assert!(result.candidates[0].posterior > result.candidates[1].posterior);
        assert_eq!(result.candidates[0].dlr_rank, 1);
        assert_eq!(result.candidates[1].dlr_rank, 2);
    }

    #[test]
    fn test_posteriors_sum_to_one() {
        let transient = Transient::new(180.0, 45.0);
        let galaxies: Vec<GalaxyCandidate> = (1..=5)
            .map(|i| make_galaxy(180.0, 45.0 + (i as f64) / 3600.0, 4.0, 2.0, 0.0))
            .collect();

        let result = associate_host(&transient, &galaxies, &AssociationConfig::default()).unwrap();

        let sum: f64 = result.candidates.iter().map(|c| c.posterior).sum::<f64>() + result.p_none;
        assert_close!(sum, 1.0, epsilon = 1e-6);
    }

    #[test]
    fn test_dlr_rank_numbers_candidates_by_offset() {
        let transient = Transient::new(180.0, 45.0);
        let near = make_galaxy(180.0, 45.0 + 1.0 / 3600.0, 5.0, 3.0, 0.0);
        let far = make_galaxy(180.0, 45.0 + 4.0 / 3600.0, 5.0, 3.0, 0.0);

        let result =
            associate_host(&transient, &[far, near], &AssociationConfig::default()).unwrap();

        // Input order does not set the rank; fractional offset does.
        assert_eq!(result.candidates[0].dlr_rank, 1);
        assert!(result.candidates[0].fractional_offset < result.candidates[1].fractional_offset);
    }

    #[test]
    fn test_skips_unusable_shapes_but_keeps_the_rest() {
        let transient = Transient::new(180.0, 45.0);
        let good = make_galaxy(180.0, 45.0 + 1.0 / 3600.0, 5.0, 3.0, 0.0);
        let no_shape = make_galaxy(180.0, 45.0 + 1.0 / 3600.0, 0.0, 0.0, 0.0);
        let nan_shape = make_galaxy(180.0, 45.0 + 1.0 / 3600.0, f64::NAN, f64::NAN, 0.0);

        let result = associate_host(
            &transient,
            &[no_shape, good, nan_shape],
            &AssociationConfig::default(),
        )
        .unwrap();

        assert_eq!(result.candidates.len(), 1);
        assert_eq!(result.n_considered, 3);
        assert_close!(result.candidates[0].galaxy.a_arcsec, 5.0);
    }

    fn with_redshift(mut galaxy: GalaxyCandidate, z: f64, err: f64) -> GalaxyCandidate {
        galaxy.redshift = Some(z);
        galaxy.redshift_err = Some(err);
        galaxy.redshift_type = Some("photometric".to_string());
        galaxy.redshift_catalog = Some("LSDR10".to_string());
        galaxy
    }

    fn redshift_config() -> AssociationConfig {
        AssociationConfig {
            redshift: RedshiftTermConfig {
                enabled: true,
                ..Default::default()
            },
            ..AssociationConfig::default()
        }
    }

    #[test]
    fn test_default_config_ignores_redshift() {
        let transient = Transient::new(180.0, 45.0).with_redshift(0.05, None);
        let near = with_redshift(
            make_galaxy(180.0, 45.0 + 1.0 / 3600.0, 5.0, 3.0, 0.0),
            0.3,
            0.01,
        );
        let far = with_redshift(
            make_galaxy(180.0, 45.0 + 6.0 / 3600.0, 5.0, 3.0, 0.0),
            0.05,
            0.01,
        );

        let plain = Transient::new(180.0, 45.0);
        let a = associate_host(
            &transient,
            &[near.clone(), far.clone()],
            &AssociationConfig::default(),
        )
        .unwrap();
        let b = associate_host(&plain, &[near, far], &AssociationConfig::default()).unwrap();

        for (x, y) in a.candidates.iter().zip(&b.candidates) {
            assert_eq!(x.posterior, y.posterior);
            assert_close!(x.posterior_redshift, 1.0);
        }
        assert_eq!(a.p_none, b.p_none);
    }

    #[test]
    fn test_redshift_term_without_transient_redshift_changes_nothing() {
        let transient = Transient::new(180.0, 45.0);
        let near = with_redshift(
            make_galaxy(180.0, 45.0 + 1.0 / 3600.0, 5.0, 3.0, 0.0),
            0.3,
            0.01,
        );
        let far = with_redshift(
            make_galaxy(180.0, 45.0 + 6.0 / 3600.0, 5.0, 3.0, 0.0),
            0.05,
            0.01,
        );

        let on =
            associate_host(&transient, &[near.clone(), far.clone()], &redshift_config()).unwrap();
        let off = associate_host(&transient, &[near, far], &AssociationConfig::default()).unwrap();

        for (x, y) in on.candidates.iter().zip(&off.candidates) {
            assert_eq!(x.posterior, y.posterior);
        }
    }

    #[test]
    fn test_redshift_agreement_can_overturn_the_offset_ranking() {
        // The nearer galaxy is a background object at the wrong redshift.
        let transient = Transient::new(180.0, 45.0).with_redshift(0.05, None);
        let near_wrong = with_redshift(
            make_galaxy(180.0, 45.0 + 1.0 / 3600.0, 5.0, 3.0, 0.0),
            0.30,
            0.01,
        );
        let far_right = with_redshift(
            make_galaxy(180.0, 45.0 + 6.0 / 3600.0, 5.0, 3.0, 0.0),
            0.05,
            0.01,
        );

        let off = associate_host(
            &transient,
            &[near_wrong.clone(), far_right.clone()],
            &AssociationConfig::default(),
        )
        .unwrap();
        assert_close!(off.candidates[0].galaxy.redshift.unwrap(), 0.30);

        let on = associate_host(&transient, &[near_wrong, far_right], &redshift_config()).unwrap();
        assert_close!(on.candidates[0].galaxy.redshift.unwrap(), 0.05);
        assert!(on.candidates[0].posterior_redshift > 1.0);
        assert!(on.candidates[1].posterior_redshift < 0.1);
        // Still a probability distribution together with the none mass.
        let sum: f64 = on.candidates.iter().map(|c| c.posterior).sum::<f64>() + on.p_none;
        assert_close!(sum, 1.0, epsilon = 1e-6);
    }

    #[test]
    fn test_candidate_without_redshift_is_not_penalised() {
        let transient = Transient::new(180.0, 45.0).with_redshift(0.05, None);
        let bare = make_galaxy(180.0, 45.0 + 1.0 / 3600.0, 5.0, 3.0, 0.0);
        let result = associate_host(&transient, &[bare], &redshift_config()).unwrap();
        assert_close!(result.candidates[0].posterior_redshift, 1.0);
    }

    #[test]
    fn test_offset_parameters_change_the_posterior() {
        let transient = Transient::new(180.0, 45.0);
        let galaxy = make_galaxy(180.0, 45.0 + 15.0 / 3600.0, 5.0, 3.0, 0.0);
        let default =
            associate_host(&transient, &[galaxy.clone()], &AssociationConfig::default()).unwrap();
        let wide = associate_host(
            &transient,
            &[galaxy],
            &AssociationConfig {
                offset_scale: 2.0,
                ..AssociationConfig::default()
            },
        )
        .unwrap();
        // A wider offset likelihood favours a galaxy the transient sits well outside of.
        assert!(wide.candidates[0].posterior > default.candidates[0].posterior);
    }

    #[test]
    fn test_all_candidates_beyond_cutoff() {
        let transient = Transient::new(180.0, 45.0);
        // d_DLR = 100, far past the cutoff.
        let far = make_galaxy(180.0, 45.0 + 100.0 / 3600.0, 1.0, 1.0, 0.0);

        let result = associate_host(&transient, &[far], &AssociationConfig::default()).unwrap();

        assert!(result.candidates.is_empty());
        assert_close!(result.p_none, 1.0);
        assert_eq!(result.n_considered, 1);
    }

    #[test]
    fn test_truncation_does_not_inflate_posteriors() {
        let transient = Transient::new(180.0, 45.0);
        let galaxies: Vec<GalaxyCandidate> = (1..=8)
            .map(|i| make_galaxy(180.0, 45.0 + (i as f64) / 3600.0, 4.0, 2.0, 0.0))
            .collect();

        let config = AssociationConfig {
            max_candidates: 3,
            ..Default::default()
        };
        let result = associate_host(&transient, &galaxies, &config).unwrap();

        assert_eq!(result.candidates.len(), 3);
        // Normalised over all 8, so the returned three sum to well under 1.
        let sum: f64 = result.candidates.iter().map(|c| c.posterior).sum();
        assert!(sum + result.p_none < 1.0);
        assert!(result.candidates.iter().all(|c| c.posterior <= 1.0));
    }
}
