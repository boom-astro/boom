//! Which LSST alerts Babamul publishes as candidate GW counterparts.
//!
//! The cuts are the TVS-MMA `LSST_EMGW_basic` filter on Fritz (BOOM filter
//! `888c6006`, version `0666b8e9`), restricted to public data: a second
//! detection counts from LSST or public ZTF, not DECam. It also cuts the flux
//! and footprint pixel flags, which the Fritz filter does not check.

use crate::alert::DiaSource;
use crate::enrichment::babamul::BabamulLsstAlert;
use serde_json::Value;
use std::collections::HashMap;

pub const GW_TOPIC: &str = "babamul.lsst.gw";

const MIN_RELIABILITY: f32 = 0.5;
const MAX_EXTENDEDNESS: f32 = 0.8;
const MAX_AGE_DAYS: f64 = 30.0;

type CrossMatches = HashMap<String, Vec<Value>>;

/// In a significant GW localization, first detected after that event, and
/// through the counterpart cuts.
pub fn is_gw_counterpart_candidate(alert: &BabamulLsstAlert, cross_matches: &CrossMatches) -> bool {
    let first_jd = first_detection_jd(alert);
    alert
        .properties
        .gw_matches
        .iter()
        .any(|gw| first_jd >= alert.candidate.jd - gw.delta_t)
        && is_real(alert)
        && is_new(alert)
        && !is_stellar(alert, cross_matches)
        && !is_agn(cross_matches)
        && !is_nuclear(cross_matches)
}

/// The earliest detection anything recorded; an object active before the
/// event cannot be its counterpart.
fn first_detection_jd(alert: &BabamulLsstAlert) -> f64 {
    let properties = &alert.properties;
    [
        alert.candidate.jdstarthist,
        properties
            .detection_history
            .as_ref()
            .and_then(|h| h.first_pos_jd),
        properties
            .multisurvey_detection_history
            .as_ref()
            .and_then(|h| h.first_pos_jd),
    ]
    .into_iter()
    .flatten()
    .chain(alert.prv_candidates.iter().map(|p| p.jd))
    .fold(alert.candidate.jd, f64::min)
}

/// A clean, positive, point-like subtraction that is not a solar system object.
fn is_real(alert: &BabamulLsstAlert) -> bool {
    let candidate = &alert.candidate;
    let source = &candidate.dia_source;
    let properties = &alert.properties;
    candidate.isdiffpos
        && quality_flags(source)
            .iter()
            .all(|flag| *flag == Some(false))
        && source.extendedness.is_some_and(|e| e <= MAX_EXTENDEDNESS)
        && source.reliability.is_some_and(|r| r > MIN_RELIABILITY)
        && !properties.rock
        && properties.sso.as_ref().is_some_and(|sso| !sso.is_sso)
        && properties.stationary
}

/// Flags that must all be false. `pixel_flags` only marks a failure to set
/// the per-pixel flags, so those are read one by one.
fn quality_flags(source: &DiaSource) -> [Option<bool>; 13] {
    [
        source.is_dipole,
        source.glint_trail,
        source.centroid_flag,
        source.shape_flag,
        source.psf_flux_flag,
        source.psf_flux_flag_edge,
        source.ap_flux_flag,
        source.pixel_flags,
        source.pixel_flags_bad,
        source.pixel_flags_cr,
        source.pixel_flags_nodata,
        source.pixel_flags_saturated,
        source.pixel_flags_streak,
    ]
}

/// Seen twice, by LSST or public ZTF, with LSST history under 30 days old.
fn is_new(alert: &BabamulLsstAlert) -> bool {
    let ndethist = alert.candidate.ndethist.unwrap_or(0);
    let age = alert
        .prv_candidates
        .iter()
        .map(|p| p.jd)
        .reduce(f64::min)
        .map_or(0.0, |first| alert.candidate.jd - first);
    ndethist >= 1 && (ndethist > 1 || alert.survey_matches.ztf.is_some()) && age < MAX_AGE_DAYS
}

fn is_stellar(alert: &BabamulLsstAlert, cross_matches: &CrossMatches) -> bool {
    let properties = &alert.properties;
    properties.star != Some(false)
        || properties.near_brightstar != Some(false)
        || any(cross_matches, "Gaia_DR4", |m| {
            let bright = distance(m) <= 20.0 && number(m, "phot_g_mean_mag") <= 16.0;
            let parallax_snr = (number(m, "parallax") / number(m, "parallax_error")).abs();
            bright || (distance(m) <= 1.0 && parallax_snr >= 2.0)
        })
        || any(cross_matches, "LSPSC", |m| {
            let (d, mag) = (distance(m), number(m, "mag_white"));
            number(m, "score") >= 0.7
                && ((d <= 4.0 && mag <= 18.0)
                    || (d <= 6.0 && mag <= 17.5)
                    || (d <= 10.0 && mag <= 16.0)
                    || (d <= 30.0 && mag <= 15.0))
        })
        || any(cross_matches, "PS1_DR2", |m| {
            distance(m) < 0.5 && m.get("strm_class").and_then(Value::as_str) != Some("GALAXY")
        })
}

fn is_agn(cross_matches: &CrossMatches) -> bool {
    any(cross_matches, "milliquas_v8", |_| true)
        || any(cross_matches, "CatWISE2020", |m| {
            number(m, "w1mpro") - number(m, "w2mpro") > 0.5
        })
}

fn is_nuclear(cross_matches: &CrossMatches) -> bool {
    any(cross_matches, "NED", |m| distance(m) <= 0.5)
        || any(cross_matches, "LSPSC", |m| {
            distance(m) <= 0.5 && number(m, "score") <= 0.5
        })
}

fn any(cross_matches: &CrossMatches, catalog: &str, test: impl Fn(&Value) -> bool) -> bool {
    cross_matches
        .get(catalog)
        .is_some_and(|rows| rows.iter().any(test))
}

/// NaN when absent, so every comparison against it fails.
fn number(row: &Value, key: &str) -> f64 {
    row.get(key).and_then(Value::as_f64).unwrap_or(f64::NAN)
}

fn distance(row: &Value) -> f64 {
    number(row, "distance_arcsec")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::alert::LsstCandidate;
    use crate::enrichment::lsst::{lsst_alert_properties, LsstAlertForEnrichment, LsstPhotometry};
    use crate::gcn::GwMatch;
    use crate::utils::lightcurves::Band;
    use serde_json::json;

    const TRIGGER_JD: f64 = 2_461_372.9;

    fn detection(jd: f64) -> LsstPhotometry {
        LsstPhotometry {
            jd,
            magpsf: Some(21.0),
            sigmapsf: Some(0.05),
            diffmaglim: 24.0,
            flux: Some(14_000.0),
            flux_err: 700.0,
            band: Band::R,
            ra: Some(20.0),
            dec: Some(-40.0),
            snr_psf: Some(20.0),
        }
    }

    /// Seen a day and two days after the trigger, inside its skymap, with
    /// nothing nearby in any catalog.
    fn candidate() -> (BabamulLsstAlert, CrossMatches) {
        let jd = TRIGGER_JD + 2.0;
        let dia_source = DiaSource {
            ra: 20.0,
            dec: -40.0,
            psf_flux: Some(14_000.0),
            psf_flux_err: Some(700.0),
            ap_flux: Some(15_000.0),
            ap_flux_err: Some(800.0),
            reliability: Some(0.9),
            extendedness: Some(0.1),
            is_dipole: Some(false),
            glint_trail: Some(false),
            centroid_flag: Some(false),
            shape_flag: Some(false),
            psf_flux_flag: Some(false),
            psf_flux_flag_edge: Some(false),
            ap_flux_flag: Some(false),
            pixel_flags: Some(false),
            pixel_flags_bad: Some(false),
            pixel_flags_cr: Some(false),
            pixel_flags_nodata: Some(false),
            pixel_flags_saturated: Some(false),
            pixel_flags_streak: Some(false),
            ..DiaSource::default()
        };
        let alert = LsstAlertForEnrichment {
            candid: 1,
            object_id: "1".to_string(),
            ss_object_id: None,
            ss_source: None,
            candidate: LsstCandidate {
                dia_source,
                object_id: "1".to_string(),
                jd,
                magpsf: 21.0,
                sigmapsf: 0.05,
                snr_psf: Some(20.0),
                chipsf: None,
                diffmaglim: 24.0,
                isdiffpos: true,
                magap: 21.0,
                sigmagap: 0.05,
                snr_ap: Some(20.0),
                jdstarthist: Some(TRIGGER_JD + 1.0),
                ndethist: Some(2),
                observation_reason: None,
                target_name: None,
            },
            prv_candidates: vec![detection(TRIGGER_JD + 1.0), detection(jd)],
            cosmic_ray_jds: vec![],
            fp_hists: vec![],
            cross_matches: None,
            host_galaxy: None,
            survey_matches: None,
            decam_match: None,
        };
        let mut properties = lsst_alert_properties(&alert, None);
        properties.star = Some(false);
        properties.near_brightstar = Some(false);
        properties.gw_matches = vec![GwMatch {
            event: "2026-11-28T09:36:00".to_string(),
            aliases: vec!["IGWN#S261128a".to_string()],
            tags: vec!["GW".to_string(), "Significant".to_string()],
            localization: "2026-11-28T09:36:00/0123456789abcdef".to_string(),
            credible_level: 0.4,
            delta_t: 2.0,
        }];
        BabamulLsstAlert::from_alert_and_properties(alert, properties)
    }

    fn passes(alert: &BabamulLsstAlert, cross_matches: &CrossMatches) -> bool {
        is_gw_counterpart_candidate(alert, cross_matches)
    }

    #[test]
    fn a_new_clean_transient_in_the_skymap_is_a_candidate() {
        let (alert, cross_matches) = candidate();
        assert!(alert.properties.stationary);
        assert!(passes(&alert, &cross_matches));
    }

    #[test]
    fn it_must_fall_in_a_skymap_and_be_first_seen_after_the_event() {
        let (mut alert, cross_matches) = candidate();
        alert.properties.gw_matches.clear();
        assert!(!passes(&alert, &cross_matches));

        let (mut alert, cross_matches) = candidate();
        alert.candidate.jdstarthist = Some(TRIGGER_JD - 5.0);
        assert!(!passes(&alert, &cross_matches));
    }

    #[test]
    fn a_single_detection_needs_a_public_ztf_one() {
        let (mut alert, cross_matches) = candidate();
        alert.candidate.ndethist = Some(1);
        assert!(!passes(&alert, &cross_matches));

        alert.survey_matches.ztf = Some(crate::enrichment::babamul::BabamulSurveyMatch {
            object_id: "ZTF26aaaaaaa".to_string(),
            ra: 20.0,
            dec: -40.0,
            prv_candidates: vec![],
            prv_nondetections: vec![],
            fp_hists: vec![],
        });
        assert!(passes(&alert, &cross_matches));
    }

    #[test]
    fn bad_subtractions_and_missing_flags_fail() {
        let checks: [fn(&mut BabamulLsstAlert); 4] = [
            |a| a.candidate.dia_source.extendedness = Some(0.9),
            |a| a.candidate.dia_source.reliability = Some(0.5),
            |a| a.candidate.dia_source.is_dipole = None,
            |a| a.properties.star = None,
        ];
        for check in checks {
            let (mut alert, cross_matches) = candidate();
            check(&mut alert);
            assert!(!passes(&alert, &cross_matches));
        }
    }

    #[test]
    fn each_pixel_and_flux_flag_fails() {
        let checks: [fn(&mut DiaSource); 8] = [
            |s| s.psf_flux_flag = Some(true),
            |s| s.psf_flux_flag_edge = Some(true),
            |s| s.ap_flux_flag = Some(true),
            |s| s.pixel_flags_bad = Some(true),
            |s| s.pixel_flags_cr = Some(true),
            |s| s.pixel_flags_nodata = Some(true),
            |s| s.pixel_flags_saturated = Some(true),
            |s| s.pixel_flags_streak = Some(true),
        ];
        for (i, check) in checks.into_iter().enumerate() {
            let (mut alert, cross_matches) = candidate();
            check(&mut alert.candidate.dia_source);
            assert!(!passes(&alert, &cross_matches), "flag {i}");
        }
    }

    #[test]
    fn stars_agn_and_nuclei_fail_and_a_galaxy_does_not() {
        let rejected = [
            (
                "Gaia_DR4",
                json!({"distance_arcsec": 15.0, "phot_g_mean_mag": 14.0}),
            ),
            (
                "Gaia_DR4",
                json!({"distance_arcsec": 0.5, "parallax": 3.0, "parallax_error": 1.0}),
            ),
            (
                "LSPSC",
                json!({"distance_arcsec": 5.0, "score": 0.9, "mag_white": 17.0}),
            ),
            ("PS1_DR2", json!({"distance_arcsec": 0.2})),
            ("milliquas_v8", json!({"distance_arcsec": 1.0})),
            ("CatWISE2020", json!({"w1mpro": 14.0, "w2mpro": 13.2})),
            ("NED", json!({"distance_arcsec": 0.3})),
            (
                "LSPSC",
                json!({"distance_arcsec": 0.4, "score": 0.1, "mag_white": 19.0}),
            ),
        ];
        for (catalog, row) in rejected {
            let (alert, _) = candidate();
            let cross_matches = HashMap::from([(catalog.to_string(), vec![row.clone()])]);
            assert!(!passes(&alert, &cross_matches), "{catalog} {row}");
        }

        let kept = [
            (
                "PS1_DR2",
                json!({"distance_arcsec": 0.2, "strm_class": "GALAXY"}),
            ),
            ("CatWISE2020", json!({"w1mpro": 14.0, "w2mpro": 13.8})),
            ("NED", json!({"distance_arcsec": 3.0})),
            (
                "LSPSC",
                json!({"distance_arcsec": 3.0, "score": 0.1, "mag_white": 19.0}),
            ),
        ];
        for (catalog, row) in kept {
            let (alert, _) = candidate();
            let cross_matches = HashMap::from([(catalog.to_string(), vec![row.clone()])]);
            assert!(passes(&alert, &cross_matches), "{catalog} {row}");
        }
    }
}
