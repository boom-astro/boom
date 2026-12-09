//! Turning cross-match documents into [`GalaxyCandidate`]s.
//!
//! NED-LVS gives an angular diameter with an axis ratio and position angle,
//! Legacy Survey gives a Tractor half-light radius plus ellipticity components.
//! Both end up as the same semi-axes and PA.

use flare::spatial::great_circle_distance;
use mongodb::bson::{Bson, Document};

use crate::utils::spatial::get_opt_f64_from_doc as opt_f64;

use super::config::HostGalaxyConfig;
use super::dlr::compute_dlr;
use super::ellipse::Ellipse;
use super::rband::{r_flux, RFlux};
use super::sersic::{isophotal_semi_major, sersic_index_for_type, total_mag};
use super::types::GalaxyCandidate;

fn opt_string(doc: &Document, key: &str) -> Option<String> {
    match doc.get(key) {
        Some(Bson::String(s)) if !s.is_empty() => Some(s.clone()),
        _ => None,
    }
}

/// An object's catalogue name. NED names its rows with a string, Legacy with a
/// numeric id, so both spellings have to be accepted.
pub(super) fn opt_objname(doc: &Document, key: &str) -> Option<String> {
    match doc.get(key) {
        Some(Bson::String(s)) if !s.is_empty() => Some(s.clone()),
        Some(Bson::Int64(v)) => Some(v.to_string()),
        Some(Bson::Int32(v)) => Some(v.to_string()),
        _ => None,
    }
}

/// Every NED-LVS key the reader depends on, for the projection drift test.
#[cfg(test)]
pub const NED_REQUIRED_KEYS: &[&str] = &[
    "_id",
    "ra",
    "dec",
    "objtype",
    "z",
    "z_unc",
    "Diam",
    "Diam_ba",
    "Diam_pa",
    "Diam_survey",
    "m_Ks",
    "DistMpc",
    "DistMpc_method",
];

/// `None` when the row cannot support a DLR. About a fifth of NED-LVS carries
/// no diameter, so that is an ordinary outcome rather than an error.
///
/// Keys are the NED-LVS FITS column names verbatim, which is what the ingest
/// writes. `Diam` is the major-axis *diameter*, so the semi-major axis is
/// `Diam / 2`; `Diam_ba` is the minor-to-major ratio; `Diam_pa` is degrees east
/// of north.
pub fn galaxy_from_ned(doc: &Document, config: &HostGalaxyConfig) -> Option<GalaxyCandidate> {
    let ra = opt_f64(doc, "ra")?;
    let dec = opt_f64(doc, "dec")?;

    let objtype = opt_string(doc, "objtype");
    if let Some(t) = objtype.as_deref() {
        if config
            .ned_excluded_objtypes
            .iter()
            .any(|excluded| excluded.eq_ignore_ascii_case(t))
        {
            return None;
        }
    }

    let a_arcsec = opt_f64(doc, "Diam").filter(|d| *d > 0.0)? / 2.0;

    let axis_ratio = opt_f64(doc, "Diam_ba")
        .filter(|r| *r > 0.0 && *r <= 1.0)
        .unwrap_or(1.0);
    let axis_ratio = bounded_axis_ratio(axis_ratio, config)?;

    // 2MASS diameters carry a PA fixed at 90 deg, elongated or not.
    let diam_survey = opt_string(doc, "Diam_survey");
    let orientation_is_nominal = diam_survey
        .as_deref()
        .is_some_and(|s| s.eq_ignore_ascii_case("2MASS"))
        && axis_ratio < 1.0;

    Some(GalaxyCandidate {
        ra,
        dec,
        a_arcsec,
        b_arcsec: a_arcsec * axis_ratio,
        pa_deg: opt_f64(doc, "Diam_pa").unwrap_or(0.0),
        redshift: opt_f64(doc, "z"),
        redshift_err: opt_f64(doc, "z_unc"),
        redshift_type: ned_redshift_type(doc),
        redshift_catalog: opt_f64(doc, "z").map(|_| config.ned_catalog.clone()),
        redshift_source_id: opt_f64(doc, "z").and_then(|_| opt_objname(doc, "_id")),
        dist_mpc: opt_f64(doc, "DistMpc"),
        dist_mpc_method: opt_string(doc, "DistMpc_method"),
        mag: opt_f64(doc, "m_Ks"),
        mag_err: opt_f64(doc, "m_Ks_unc"),
        objtype,
        objname: opt_objname(doc, "_id"),
        catalog: Some(NED.to_string()),
        size_is_isophotal: true,
        diam_survey,
        orientation_is_nominal,
        rex_snr_band: None,
        r_flux: None,
    })
}

fn bounded_axis_ratio(axis_ratio: f64, config: &HostGalaxyConfig) -> Option<f64> {
    if !axis_ratio.is_finite() || axis_ratio < config.min_axis_ratio {
        return None;
    }
    Some(axis_ratio.max(config.pinned_axis_ratio).min(1.0))
}

/// Tractor model for a marginally resolved source.
const REX_TYPE: &str = "REX";

/// Too small to separate from a point source, too faint to be reliably shaped,
/// or blended enough to be a fragment of the galaxy it sits inside.
fn credible_rex_band(doc: &Document, config: &HostGalaxyConfig) -> Option<&'static str> {
    if opt_f64(doc, "shape_r").unwrap_or(0.0) < config.rex_min_shape_r_arcsec {
        return None;
    }
    let (band, snr) = rex_snr_band(doc)?;
    if snr <= 0.0 || snr < config.rex_min_snr {
        return None;
    }
    if opt_f64(doc, &format!("fracflux_{band}")).is_some_and(|f| f > config.rex_max_fracflux) {
        return None;
    }
    Some(band)
}

fn rex_snr_band(doc: &Document) -> Option<(&'static str, f64)> {
    band_snr(doc, "r").map(|snr| ("r", snr)).or_else(|| {
        ["g", "i", "z"]
            .into_iter()
            .filter_map(|band| band_snr(doc, band).map(|snr| (band, snr)))
            .max_by(|a, b| a.1.total_cmp(&b.1))
    })
}

fn band_snr(doc: &Document, band: &str) -> Option<f64> {
    let ivar = opt_f64(doc, &format!("flux_ivar_{band}")).filter(|v| *v > 0.0)?;
    Some(opt_f64(doc, &format!("flux_{band}"))? * ivar.sqrt())
}

fn sersic_profile(doc: &Document, r_flux: &RFlux) -> Option<(f64, f64)> {
    let objtype = opt_string(doc, "objtype")?;
    let n = sersic_index_for_type(&objtype, opt_f64(doc, "sersic"))?;
    let m_tot = r_flux.flux_used.and_then(total_mag)?;
    Some((n, m_tot))
}

/// A Legacy redshift column, or `None` where it holds the -99 that means absent.
fn legacy_redshift(doc: &Document, key: &str) -> Option<f64> {
    opt_f64(doc, key).filter(|z| *z > -0.5)
}

pub fn galaxy_from_legacy(
    doc: &Document,
    catalog: &str,
    config: &HostGalaxyConfig,
) -> Option<GalaxyCandidate> {
    let ra = opt_f64(doc, "ra")?;
    let dec = opt_f64(doc, "dec")?;

    let objtype = opt_string(doc, "objtype");
    if config.exclude_star_like {
        if let Some(t) = objtype.as_deref() {
            if config
                .star_type_values
                .iter()
                .any(|excluded| excluded.eq_ignore_ascii_case(t))
            {
                return None;
            }
        }
    }

    let shape_r = opt_f64(doc, "shape_r").filter(|r| *r > 0.0)?;
    let shape_e1 = opt_f64(doc, "shape_e1").unwrap_or(0.0);
    let shape_e2 = opt_f64(doc, "shape_e2").unwrap_or(0.0);

    let rex_snr_band = match objtype.as_deref() {
        Some(REX_TYPE) => Some(credible_rex_band(doc, config)?.to_string()),
        _ => None,
    };

    let mut ellipse =
        Ellipse::from_tractor(shape_r, shape_e1, shape_e2, config.min_axis_arcsec).ok()?;
    ellipse.axis_ratio = bounded_axis_ratio(ellipse.axis_ratio, config)?;
    ellipse.b = ellipse.a * ellipse.axis_ratio;

    // A row that cannot be rescaled keeps R_e, undersized against NED-LVS D25.
    let mut r_flux = r_flux(doc);
    let size_is_isophotal = match sersic_profile(doc, &r_flux) {
        Some((n, m_tot)) => {
            let a25 =
                isophotal_semi_major(ellipse.a, ellipse.axis_ratio, n, m_tot, config.isophote_mag)?;
            ellipse = ellipse.scaled_to_semi_major(a25, config.min_axis_arcsec);
            true
        }
        None => false,
    };
    if !size_is_isophotal {
        r_flux.flux_used = None;
    }

    // Spectroscopic where Legacy has one; its error is negligible beside a photo-z.
    let (redshift, redshift_err, redshift_type) = match legacy_redshift(doc, "z_spec") {
        Some(z) => (Some(z), None, Some(SPECTROSCOPIC)),
        None => {
            let z = legacy_redshift(doc, "z_phot_median");
            (
                z,
                legacy_redshift(doc, "z_phot_std"),
                z.map(|_| PHOTOMETRIC),
            )
        }
    };

    Some(GalaxyCandidate {
        ra,
        dec,
        a_arcsec: ellipse.a,
        b_arcsec: ellipse.b,
        pa_deg: ellipse.pa_rad.to_degrees(),
        redshift,
        redshift_err,
        redshift_type: redshift_type.map(String::from),
        redshift_catalog: redshift.map(|_| catalog.to_string()),
        redshift_source_id: redshift.and_then(|_| opt_objname(doc, "_id")),
        dist_mpc: None,
        dist_mpc_method: None,
        mag: None,
        mag_err: None,
        objtype,
        objname: opt_objname(doc, "_id"),
        catalog: Some(catalog.to_string()),
        size_is_isophotal,
        diam_survey: None,
        orientation_is_nominal: false,
        rex_snr_band,
        r_flux: Some(r_flux),
    })
}

pub const NED: &str = "NED";
pub(super) const SPECTROSCOPIC: &str = "spectroscopic";
pub(super) const PHOTOMETRIC: &str = "photometric";
const Z_INDEPENDENT: &str = "zIndependent";
pub const LS_DR10: &str = "LSDR10";
pub const LS_DR9: &str = "LSDR9";

/// DR9 north only covers sky DR10 does not reach.
pub(super) fn legacy_rows<'a>(
    xmatches: &'a std::collections::HashMap<String, Vec<Document>>,
    config: &'a HostGalaxyConfig,
) -> Option<(&'a str, &'a [Document])> {
    [&config.ls_dr10_catalog, &config.ls_dr9_catalog]
        .into_iter()
        .find_map(|catalog| {
            xmatches
                .get(catalog)
                .filter(|rows| !rows.is_empty())
                .map(|rows| (catalog.as_str(), rows.as_slice()))
        })
}

/// NED-LVS comes first, for its curated diameters and redshift-independent
/// distances. Legacy Survey shreds large galaxies into many rows, each of which
/// would split the posterior among fragments of one galaxy, so a Legacy row
/// inside an accepted NED-LVS galaxy (d_DLR <= 1) is dropped. A DESI spectrum on
/// a galaxy's centre then replaces its missing or photometric redshift, and
/// failing that a NED spectroscopic redshift there, even from a row with no
/// diameter or of an excluded type.
pub fn collect_galaxies(
    xmatches: &std::collections::HashMap<String, Vec<Document>>,
    config: &HostGalaxyConfig,
) -> Vec<GalaxyCandidate> {
    let mut galaxies = shaped_galaxies(xmatches, config);
    let spectra = xmatches.get(&config.desi_catalog);
    let ned = xmatches.get(&config.ned_catalog);
    for galaxy in galaxies.iter_mut() {
        if let Some(spectra) = spectra {
            add_spectroscopic_redshift(galaxy, spectra, config);
        }
        if let Some(ned) = ned {
            add_ned_redshift(galaxy, ned, config);
        }
    }
    galaxies
}

fn is_good_galaxy_spectrum(doc: &Document) -> bool {
    let zwarn = match doc.get("zwarn") {
        Some(Bson::Int64(v)) => *v,
        Some(Bson::Int32(v)) => *v as i64,
        _ => return false,
    };
    zwarn == 0
        && opt_string(doc, "spectype").as_deref() == Some("GALAXY")
        && opt_f64(doc, "z").is_some_and(|z| z > 0.0)
}

pub(super) fn lacks_spectroscopic_redshift(
    redshift: Option<f64>,
    redshift_type: Option<&str>,
) -> bool {
    redshift.is_none() || redshift_type != Some(SPECTROSCOPIC)
}

fn ned_redshift_type(doc: &Document) -> Option<String> {
    match opt_string(doc, "z_tech").as_deref() {
        Some("SPEC") => Some(SPECTROSCOPIC.to_string()),
        Some("PHOT") => Some(PHOTOMETRIC.to_string()),
        _ => None,
    }
}

fn is_ned_spectroscopic(doc: &Document) -> bool {
    opt_string(doc, "z_tech").as_deref() == Some("SPEC")
        && opt_f64(doc, "z").is_some_and(|z| z > 0.0)
}

fn nearest_where(
    docs: &[Document],
    ra: f64,
    dec: f64,
    max_arcsec: f64,
    keep: impl Fn(&Document) -> bool,
) -> Option<&Document> {
    docs.iter()
        .filter(|doc| keep(doc))
        .filter_map(|doc| {
            let sep =
                great_circle_distance(ra, dec, opt_f64(doc, "ra")?, opt_f64(doc, "dec")?) * 3600.0;
            (sep <= max_arcsec).then_some((doc, sep))
        })
        .min_by(|a, b| a.1.total_cmp(&b.1))
        .map(|(doc, _)| doc)
}

pub(super) fn nearest_galaxy_spectrum(
    spectra: &[Document],
    ra: f64,
    dec: f64,
    max_arcsec: f64,
) -> Option<&Document> {
    nearest_where(spectra, ra, dec, max_arcsec, is_good_galaxy_spectrum)
}

/// The row with a `logM` for the galaxy at (`ra`, `dec`). REGALADE lists some
/// galaxies twice with different distances, and `logM` is computed at the row's
/// own distance, which its `z` follows: the row whose `z` is closest to `host_z`
/// is taken, then the nearest, then the first in the file.
pub(super) fn stellar_mass_row(
    rows: &[Document],
    ra: f64,
    dec: f64,
    max_arcsec: f64,
    host_z: Option<f64>,
) -> Option<&Document> {
    rows.iter()
        .filter_map(|doc| {
            opt_f64(doc, "logM")?;
            let sep =
                great_circle_distance(ra, dec, opt_f64(doc, "ra")?, opt_f64(doc, "dec")?) * 3600.0;
            let dz = host_z
                .zip(opt_f64(doc, "z"))
                .map_or(f64::INFINITY, |(host, row)| (row - host).abs());
            let row = match doc.get("_id") {
                Some(Bson::Int64(v)) => *v,
                Some(Bson::Int32(v)) => i64::from(*v),
                _ => i64::MAX,
            };
            (sep <= max_arcsec).then_some((doc, dz, sep, row))
        })
        .min_by(|a, b| {
            a.1.total_cmp(&b.1)
                .then(a.2.total_cmp(&b.2))
                .then(a.3.cmp(&b.3))
        })
        .map(|(doc, ..)| doc)
}

pub(super) fn drop_redshift_distance(dist_mpc: &mut Option<f64>, method: &mut Option<String>) {
    if method.as_deref() != Some(Z_INDEPENDENT) {
        *dist_mpc = None;
        *method = None;
    }
}

pub(super) fn add_spectroscopic_redshift(
    galaxy: &mut GalaxyCandidate,
    spectra: &[Document],
    config: &HostGalaxyConfig,
) {
    if !lacks_spectroscopic_redshift(galaxy.redshift, galaxy.redshift_type.as_deref()) {
        return;
    }
    let spectrum =
        nearest_galaxy_spectrum(spectra, galaxy.ra, galaxy.dec, config.spectrum_match_arcsec);
    if let Some(doc) = spectrum {
        galaxy.redshift = opt_f64(doc, "z");
        galaxy.redshift_err = opt_f64(doc, "zerr");
        galaxy.redshift_type = Some(SPECTROSCOPIC.to_string());
        galaxy.redshift_catalog = Some(config.desi_catalog.clone());
        galaxy.redshift_source_id = opt_objname(doc, "_id");
        drop_redshift_distance(&mut galaxy.dist_mpc, &mut galaxy.dist_mpc_method);
    }
}

fn add_ned_redshift(galaxy: &mut GalaxyCandidate, ned: &[Document], config: &HostGalaxyConfig) {
    if !lacks_spectroscopic_redshift(galaxy.redshift, galaxy.redshift_type.as_deref()) {
        return;
    }
    let Some(doc) = nearest_where(
        ned,
        galaxy.ra,
        galaxy.dec,
        config.spectrum_match_arcsec,
        is_ned_spectroscopic,
    ) else {
        return;
    };
    galaxy.redshift = opt_f64(doc, "z");
    galaxy.redshift_err = opt_f64(doc, "z_unc");
    galaxy.redshift_type = Some(SPECTROSCOPIC.to_string());
    galaxy.redshift_catalog = Some(config.ned_catalog.clone());
    galaxy.redshift_source_id = opt_objname(doc, "_id");
    if galaxy.dist_mpc.is_none() {
        galaxy.dist_mpc = opt_f64(doc, "DistMpc");
        galaxy.dist_mpc_method = opt_string(doc, "DistMpc_method");
    }
}

fn shaped_galaxies(
    xmatches: &std::collections::HashMap<String, Vec<Document>>,
    config: &HostGalaxyConfig,
) -> Vec<GalaxyCandidate> {
    let mut galaxies: Vec<GalaxyCandidate> = xmatches
        .get(&config.ned_catalog)
        .map(|docs| {
            docs.iter()
                .filter_map(|d| galaxy_from_ned(d, config))
                .collect()
        })
        .unwrap_or_default();

    let Some((ls_catalog, ls_docs)) = legacy_rows(xmatches, config) else {
        return galaxies;
    };

    let ned_ellipses: Vec<(f64, f64, Ellipse)> = galaxies
        .iter()
        .filter_map(|g| {
            Ellipse::from_candidate(g, config.min_axis_arcsec)
                .ok()
                .map(|e| (g.ra, g.dec, e))
        })
        .collect();

    for doc in ls_docs {
        let Some(candidate) = galaxy_from_legacy(doc, ls_catalog, config) else {
            continue;
        };
        let is_fragment = ned_ellipses.iter().any(|(ra, dec, ellipse)| {
            compute_dlr(candidate.ra, candidate.dec, *ra, *dec, ellipse).fractional_offset <= 1.0
        });
        if !is_fragment {
            galaxies.push(candidate);
        }
    }

    galaxies
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A measured non-positive flux is a row with no signal, not a row with no
    /// measurement, so it must not pass the S/N cut by skipping it.
    #[test]
    fn test_rex_with_no_positive_flux_is_rejected() {
        let config = HostGalaxyConfig::default();
        let usable = doc! {
            "shape_r": config.rex_min_shape_r_arcsec + 1.0,
            "flux_r": 100.0,
            "flux_ivar_r": 100.0,
        };
        assert_eq!(
            credible_rex_band(&usable, &config),
            Some("r"),
            "a bright, well-measured REX should survive"
        );

        for flux in [0.0, -5.0] {
            let mut doc = usable.clone();
            doc.insert("flux_r", flux);
            assert!(
                credible_rex_band(&doc, &config).is_none(),
                "flux_r {flux} was accepted"
            );
        }

        let unmeasured = doc! { "shape_r": config.rex_min_shape_r_arcsec + 1.0 };
        assert!(credible_rex_band(&unmeasured, &config).is_none());
    }

    #[test]
    fn test_legacy_redshift_rejects_the_absent_sentinel() {
        let doc = doc! { "z_spec": -99.0, "z_phot_median": 0.21, "z_phot_std": -99.0 };
        assert_eq!(legacy_redshift(&doc, "z_spec"), None);
        assert_eq!(legacy_redshift(&doc, "z_phot_median"), Some(0.21));
        assert_eq!(legacy_redshift(&doc, "z_phot_std"), None);
        assert_eq!(legacy_redshift(&doc, "missing"), None);
    }

    use mongodb::bson::doc;
    use std::collections::HashMap;

    fn ned_doc() -> Document {
        doc! {
            "_id": "NGC 4321",
            "ra": 185.728_75,
            "dec": 15.822_3,
            "objtype": "G",
            "z": 0.005_24,
            "z_unc": 0.000_01,
            "Diam": 444.0_f64,
            "Diam_ba": 0.87_f64,
            "Diam_pa": 30.0_f64,
            "Diam_survey": "SGA",
        }
    }

    fn ls_doc(id: &str, ra: f64, dec: f64) -> Document {
        doc! {
            "_id": id,
            "ra": ra,
            "dec": dec,
            "objtype": "SER",
            "shape_r": 1.5_f64,
            "shape_e1": 0.2_f64,
            "shape_e2": 0.0_f64,
        }
    }

    #[test]
    fn test_from_ned_maps_diameter_to_semi_major() {
        let g = galaxy_from_ned(&ned_doc(), &HostGalaxyConfig::default()).unwrap();
        assert_close!(g.a_arcsec, 222.0);
        assert_close!(g.b_arcsec, 222.0 * 0.87);
        assert_close!(g.pa_deg, 30.0);
        assert_close!(g.redshift.unwrap(), 0.005_24);
        assert_eq!(g.objname.as_deref(), Some("NGC 4321"));
        assert_eq!(g.catalog.as_deref(), Some(NED));
    }

    #[test]
    fn test_from_ned_rejects_rows_without_a_diameter() {
        // The ~19% of NED-LVS with no diameter arrives as explicit nulls.
        let mut d = ned_doc();
        d.insert("Diam", Bson::Null);
        d.insert("Diam_ba", Bson::Null);
        d.insert("Diam_pa", Bson::Null);
        assert!(galaxy_from_ned(&d, &HostGalaxyConfig::default()).is_none());

        let mut d = ned_doc();
        d.remove("Diam");
        assert!(galaxy_from_ned(&d, &HostGalaxyConfig::default()).is_none());

        let mut d = ned_doc();
        d.insert("Diam", 0.0_f64);
        assert!(galaxy_from_ned(&d, &HostGalaxyConfig::default()).is_none());
    }

    #[test]
    fn test_from_ned_missing_axis_ratio_is_circular() {
        let mut d = ned_doc();
        d.insert("Diam_ba", Bson::Null);
        d.insert("Diam_pa", Bson::Null);
        let g = galaxy_from_ned(&d, &HostGalaxyConfig::default()).unwrap();
        assert_close!(g.b_arcsec, g.a_arcsec);
        assert_close!(g.pa_deg, 0.0);
    }

    #[test]
    fn test_from_ned_requires_a_position() {
        let mut d = ned_doc();
        d.insert("ra", Bson::Null);
        assert!(galaxy_from_ned(&d, &HostGalaxyConfig::default()).is_none());
    }

    #[test]
    fn test_from_ned_empty_strings_are_absent() {
        // Absent string columns arrive as "" from the ingest.
        let mut d = ned_doc();
        d.insert("objtype", "");
        let g = galaxy_from_ned(&d, &HostGalaxyConfig::default()).unwrap();
        assert!(g.objtype.is_none());
    }

    #[test]
    fn test_from_ned_carries_distance_and_its_method() {
        // NED-LVS fills dist_mpc for every row, only ~1% redshift-independently.
        let mut d = ned_doc();
        d.insert("DistMpc", 16.8_f64);
        d.insert("DistMpc_method", "zIndependent");
        let g = galaxy_from_ned(&d, &HostGalaxyConfig::default()).unwrap();
        assert_close!(g.dist_mpc.unwrap(), 16.8);
        assert_eq!(g.dist_mpc_method.as_deref(), Some("zIndependent"));

        let mut d = ned_doc();
        d.insert("DistMpc", 3200.0_f64);
        d.insert("DistMpc_method", "Redshift");
        let g = galaxy_from_ned(&d, &HostGalaxyConfig::default()).unwrap();
        assert_eq!(g.dist_mpc_method.as_deref(), Some("Redshift"));

        let g = galaxy_from_ned(&ned_doc(), &HostGalaxyConfig::default()).unwrap();
        assert!(g.dist_mpc.is_none());
        assert!(g.dist_mpc_method.is_none());
    }

    #[test]
    fn test_from_ls_dr10_uses_tractor_shape() {
        let g = galaxy_from_legacy(
            &ls_doc("ls-1", 10.0, 20.0),
            LS_DR10,
            &HostGalaxyConfig::default(),
        )
        .unwrap();
        assert_close!(g.a_arcsec, 1.5);
        assert_close!(g.b_arcsec, 1.5 * (0.8 / 1.2), epsilon = 1e-9);
        assert_eq!(g.catalog.as_deref(), Some(LS_DR10));
    }

    #[test]
    fn test_from_ls_dr10_excludes_point_sources() {
        let config = HostGalaxyConfig::default();
        let mut d = ls_doc("ls-1", 10.0, 20.0);
        d.insert("objtype", "PSF");
        assert!(galaxy_from_legacy(&d, LS_DR10, &config).is_none());

        let config = HostGalaxyConfig {
            exclude_star_like: false,
            ..Default::default()
        };
        assert!(galaxy_from_legacy(&d, LS_DR10, &config).is_some());
    }

    #[test]
    fn test_from_ls_dr10_requires_a_shape() {
        let config = HostGalaxyConfig::default();
        let mut d = ls_doc("ls-1", 10.0, 20.0);
        d.insert("shape_r", Bson::Null);
        assert!(galaxy_from_legacy(&d, LS_DR10, &config).is_none());
    }

    #[test]
    fn test_collect_prefers_ned_and_drops_shredded_fragments() {
        let config = HostGalaxyConfig::default();
        // NGC 4321 spans a = 222 arcsec, so rows landing inside it are fragments.
        let inside_a = ls_doc("frag-1", 185.728_75, 15.822_3 + 20.0 / 3600.0);
        let inside_b = ls_doc("frag-2", 185.728_75 + 25.0 / 3600.0, 15.822_3);
        let outside = ls_doc("other", 185.728_75 + 600.0 / 3600.0, 15.822_3);

        let mut xmatches = HashMap::new();
        xmatches.insert(config.ned_catalog.clone(), vec![ned_doc()]);
        xmatches.insert(
            config.ls_dr10_catalog.clone(),
            vec![inside_a, inside_b, outside],
        );

        let galaxies = collect_galaxies(&xmatches, &config);

        assert_eq!(galaxies.len(), 2, "fragments should be absorbed");
        assert_eq!(galaxies[0].catalog.as_deref(), Some(NED));
        assert_eq!(galaxies[1].objname.as_deref(), Some("other"));
    }

    #[test]
    fn test_collect_falls_back_to_ls_when_ned_has_no_shape() {
        let config = HostGalaxyConfig::default();
        let mut no_diam = ned_doc();
        no_diam.insert("Diam", Bson::Null);

        let mut xmatches = HashMap::new();
        xmatches.insert(config.ned_catalog.clone(), vec![no_diam]);
        xmatches.insert(
            config.ls_dr10_catalog.clone(),
            vec![ls_doc("ls-1", 185.728_75, 15.822_3)],
        );

        let galaxies = collect_galaxies(&xmatches, &config);
        assert_eq!(galaxies.len(), 1);
        assert_eq!(galaxies[0].catalog.as_deref(), Some(LS_DR10));
    }

    #[test]
    fn test_collect_handles_missing_catalogs() {
        let config = HostGalaxyConfig::default();
        assert!(collect_galaxies(&HashMap::new(), &config).is_empty());
    }
}

#[cfg(test)]
mod projection_tests {
    use super::NED_REQUIRED_KEYS;

    /// Every config a deployment actually runs, not just the base one.
    fn deployment_configs() -> Vec<(String, String)> {
        let root = concat!(env!("CARGO_MANIFEST_DIR"));
        let mut out = vec![(
            "config.yaml".to_string(),
            std::fs::read_to_string(format!("{root}/config.yaml")).expect("config.yaml"),
        )];
        let prod = std::path::Path::new(root).join("config/prod");
        let Ok(entries) = std::fs::read_dir(&prod) else {
            return out;
        };
        for entry in entries.flatten() {
            let path = entry.path().join("config.yaml");
            if let Ok(text) = std::fs::read_to_string(&path) {
                out.push((path.display().to_string(), text));
            }
        }
        out
    }

    /// Body of every `NED:` crossmatch entry, one per survey that declares it.
    fn ned_entries(config: &str) -> Vec<String> {
        let mut out = Vec::new();
        let mut lines = config.lines();
        while let Some(line) = lines.next() {
            if line.trim_end() != "    NED:" {
                continue;
            }
            let mut body = String::new();
            for next in lines.by_ref() {
                // The entry ends at the next key on the survey's own indent.
                if !next.trim().is_empty() && !next.starts_with("      ") {
                    break;
                }
                body.push_str(next);
                body.push('\n');
            }
            out.push(body);
        }
        out
    }

    // These drifted once (`diam` vs `Diam`) and nothing failed: absent reads as 0.
    #[test]
    fn test_config_projects_every_key_the_reader_needs() {
        let mut checked = 0;
        for (name, config) in deployment_configs() {
            for entry in ned_entries(&config) {
                checked += 1;
                for key in NED_REQUIRED_KEYS {
                    assert!(
                        entry.contains(&format!("{key}: 1")),
                        "{name}: NED projection is missing `{key}`, which the reader depends on"
                    );
                }
            }
        }
        // Without this the test passed by finding no entries at all.
        assert!(checked > 0, "no NED crossmatch entries found to check");
    }

    /// Size matching was added for host association, but the same entry feeds
    /// the filters, which read `distance_kpc` and expect a distance-scaled
    /// radius. Dropping `use_distance` silently takes both away.
    #[test]
    fn test_sized_entries_still_match_on_distance() {
        for (name, config) in deployment_configs() {
            for entry in ned_entries(&config) {
                if !entry.contains("angular_size_key:") {
                    continue;
                }
                assert!(
                    entry.contains("use_distance: true") && entry.contains("distance_key:"),
                    "{name}: NED matches on size only, so rows with a redshift and no \
                     measured extent are lost and no match carries distance_kpc"
                );
            }
        }
    }

    /// Without a floor the per-row radius clamps up to the query cone, so every
    /// row in it matches whatever its size.
    #[test]
    fn test_sized_entries_set_a_radius_floor() {
        for (name, config) in deployment_configs() {
            for entry in ned_entries(&config) {
                if !entry.contains("angular_size_key:") {
                    continue;
                }
                assert!(
                    entry.contains("angular_size_radius_min:"),
                    "{name}: NED scales its radius by size but sets no \
                     angular_size_radius_min, so the cone becomes a flat floor"
                );
            }
        }
    }

    /// A misspelled key is dropped in silence, leaving the default in force.
    #[test]
    fn test_host_galaxy_keys_match_the_config_struct() {
        let known = [
            "enabled",
            "ned_catalog",
            "ls_dr10_catalog",
            "ls_dr9_catalog",
            "max_dlr",
            "min_axis_arcsec",
            "max_candidates",
            "exclude_star_like",
            "star_type_values",
            "rex_min_shape_r_arcsec",
            "rex_min_snr",
            "rex_max_fracflux",
            "isophote_mag",
            "ps1_catalog",
            "photometry_match_arcsec",
            "ps1_fallback",
            "stellar_mass_catalog",
            "p_unobserved",
            "require_host_over_none",
            "surveys",
        ];
        for (name, config) in deployment_configs() {
            let Some(block) = config.split("\nhost_galaxy:").nth(1) else {
                continue;
            };
            for line in block.lines().skip(1) {
                // The block ends at the next top-level key.
                if !line.starts_with("  ") && !line.trim().is_empty() {
                    break;
                }
                let trimmed = line.trim();
                if line.starts_with("   ")
                    || trimmed.is_empty()
                    || trimmed.starts_with('#')
                    || !trimmed.contains(':')
                {
                    continue;
                }
                let key = trimmed.split(':').next().unwrap().trim();
                assert!(
                    known.contains(&key),
                    "{name}: host_galaxy key `{key}` is not on HostGalaxyConfig, so it is ignored"
                );
            }
        }
    }
}

#[cfg(test)]
mod legacy_shape_tests {
    use super::*;
    use mongodb::bson::doc;

    /// A REX row that passes every cut: resolved, well measured, unblended.
    fn good_rex() -> Document {
        doc! {
            "_id": "ls-rex",
            "ra": 10.0,
            "dec": 20.0,
            "objtype": "REX",
            "shape_r": 1.2_f64,
            "shape_e1": 0.0_f64,
            "shape_e2": 0.0_f64,
            "flux_r": 100.0_f64,
            "flux_ivar_r": 1.0_f64,
            "fracflux_r": 0.1_f64,
        }
    }

    fn accepted(doc: &Document) -> bool {
        galaxy_from_legacy(doc, LS_DR10, &HostGalaxyConfig::default()).is_some()
    }

    #[test]
    fn test_well_measured_rex_is_kept() {
        assert!(accepted(&good_rex()));
    }

    #[test]
    fn test_small_rex_is_rejected() {
        let mut d = good_rex();
        d.insert("shape_r", 0.2_f64);
        assert!(!accepted(&d));
    }

    #[test]
    fn test_low_snr_rex_is_rejected() {
        let mut d = good_rex();
        // snr = flux * sqrt(ivar) = 2, below the default cut of 5.
        d.insert("flux_r", 2.0_f64);
        d.insert("flux_ivar_r", 1.0_f64);
        assert!(!accepted(&d));
    }

    #[test]
    fn test_blended_rex_is_rejected() {
        let mut d = good_rex();
        d.insert("fracflux_r", 0.9_f64);
        assert!(!accepted(&d));
    }

    #[test]
    fn test_rex_without_r_is_judged_in_its_best_other_band() {
        let mut d = good_rex();
        d.insert("flux_ivar_r", 0.0_f64);
        assert!(!accepted(&d), "a REX observed in no band is dropped");

        d.insert("flux_g", 3.0_f64);
        d.insert("flux_ivar_g", 1.0_f64);
        d.insert("flux_z", 50.0_f64);
        d.insert("flux_ivar_z", 1.0_f64);
        let g = galaxy_from_legacy(&d, LS_DR10, &HostGalaxyConfig::default()).expect("kept on z");
        assert_eq!(g.rex_snr_band.as_deref(), Some("z"));

        d.insert("fracflux_z", 0.9_f64);
        assert!(!accepted(&d), "blending is judged in the S/N band");
    }

    #[test]
    fn test_rex_cuts_do_not_apply_to_other_types() {
        for objtype in ["EXP", "DEV", "SER"] {
            let mut d = good_rex();
            d.insert("objtype", objtype);
            d.insert("shape_r", 0.2_f64);
            d.insert("flux_r", 2.0_f64);
            assert!(accepted(&d), "{objtype} should not face the REX cuts");
        }
    }

    #[test]
    fn test_legacy_shape_is_rescaled_to_the_isophote() {
        let mut d = good_rex();
        d.insert("shape_r", 2.0_f64);
        d.insert("flux_r", 1000.0_f64); // ~15 mag, comfortably above the isophote
        let g = galaxy_from_legacy(&d, LS_DR10, &HostGalaxyConfig::default()).expect("kept");
        assert!(
            g.a_arcsec > 2.0,
            "semi-major {} should exceed R_e = 2 after conversion",
            g.a_arcsec
        );
    }

    #[test]
    fn test_row_without_flux_keeps_its_half_light_radius() {
        let mut d = good_rex();
        d.insert("objtype", "EXP");
        d.remove("flux_r");
        let g = galaxy_from_legacy(&d, LS_DR10, &HostGalaxyConfig::default()).expect("kept");
        assert!((g.a_arcsec - 1.2).abs() < 1e-9, "got {}", g.a_arcsec);
    }

    #[test]
    fn test_conversion_preserves_the_axis_ratio() {
        let mut d = good_rex();
        d.insert("objtype", "EXP");
        d.insert("shape_e1", 0.3_f64);
        d.insert("flux_r", 1000.0_f64);
        let mut unconverted = d.clone();
        unconverted.remove("flux_r");

        let converted = galaxy_from_legacy(&d, LS_DR10, &HostGalaxyConfig::default()).unwrap();
        let plain =
            galaxy_from_legacy(&unconverted, LS_DR10, &HostGalaxyConfig::default()).unwrap();
        let q_converted = converted.b_arcsec / converted.a_arcsec;
        let q_plain = plain.b_arcsec / plain.a_arcsec;
        assert!(
            (q_converted - q_plain).abs() < 1e-9,
            "axis ratio changed: {q_converted} vs {q_plain}"
        );
        assert!(converted.a_arcsec > plain.a_arcsec);
    }
}

#[cfg(test)]
mod review_tests {
    use super::*;
    use mongodb::bson::doc;

    fn ned(objtype: &str, ba: f64, survey: &str) -> Document {
        doc! {
            "_id": "NGC 1234", "ra": 10.0, "dec": 20.0,
            "Diam": 60.0, "Diam_ba": ba, "Diam_pa": 90.0,
            "objtype": objtype, "Diam_survey": survey,
        }
    }

    #[test]
    fn test_non_host_object_types_are_excluded() {
        let config = HostGalaxyConfig::default();
        for objtype in ["QSO", "AbLS", "EmLS", "EmObj", "Q_Lens", "G_Lens"] {
            assert!(
                galaxy_from_ned(&ned(objtype, 0.5, "SDSS"), &config).is_none(),
                "{objtype} should not be a host candidate"
            );
        }
        assert!(galaxy_from_ned(&ned("G", 0.5, "SDSS"), &config).is_some());
    }

    #[test]
    fn test_axis_ratio_is_bounded_rather_than_the_minor_axis() {
        let config = HostGalaxyConfig::default();

        assert!(galaxy_from_ned(&ned("G", 0.02, "SDSS"), &config).is_none());

        let pinned = galaxy_from_ned(&ned("G", 0.07, "SDSS"), &config).expect("pinned");
        assert_close!(pinned.a_arcsec, 30.0);
        assert_close!(pinned.b_arcsec, 30.0 * config.pinned_axis_ratio);

        let kept = galaxy_from_ned(&ned("G", 0.4, "SDSS"), &config).expect("kept");
        assert_close!(kept.b_arcsec, 30.0 * 0.4);
    }

    #[test]
    fn test_a_2mass_orientation_is_flagged_as_nominal() {
        let config = HostGalaxyConfig::default();

        let two_mass = galaxy_from_ned(&ned("G", 0.4, "2MASS"), &config).expect("2mass");
        assert_eq!(two_mass.diam_survey.as_deref(), Some("2MASS"));
        assert!(two_mass.orientation_is_nominal);

        // Round: the position angle carries no information either way.
        let round = galaxy_from_ned(&ned("G", 1.0, "2MASS"), &config).expect("round");
        assert!(!round.orientation_is_nominal);

        let sdss = galaxy_from_ned(&ned("G", 0.4, "SDSS"), &config).expect("sdss");
        assert!(!sdss.orientation_is_nominal);
    }

    #[test]
    fn test_duplicate_rows_are_excluded_with_point_sources() {
        let config = HostGalaxyConfig::default();
        for objtype in ["PSF", "DUP"] {
            let d = doc! {
                "_id": "x", "ra": 10.0, "dec": 20.0, "objtype": objtype,
                "shape_r": 2.0, "shape_e1": 0.1, "shape_e2": 0.0, "flux_r": 100.0,
            };
            assert!(
                galaxy_from_legacy(&d, LS_DR10, &config).is_none(),
                "{objtype} has no galaxy extent"
            );
        }
    }

    #[test]
    fn test_a_half_light_fallback_is_reported() {
        let config = HostGalaxyConfig::default();
        let base = doc! {
            "_id": "x", "ra": 10.0, "dec": 20.0, "objtype": "EXP",
            "shape_r": 2.0, "shape_e1": 0.1, "shape_e2": 0.0, "flux_r": 100.0,
        };
        let converted = galaxy_from_legacy(&base, LS_DR10, &config).expect("converted");
        assert!(converted.size_is_isophotal);

        // No flux, so no total magnitude, so no isophote.
        let mut no_flux = base.clone();
        no_flux.remove("flux_r");
        let fallback = galaxy_from_legacy(&no_flux, LS_DR10, &config).expect("still a candidate");
        assert!(!fallback.size_is_isophotal);

        // A SER row without a Sersic index falls back to its half-light radius.
        let mut ser = base.clone();
        ser.insert("objtype", "SER");
        let ser = galaxy_from_legacy(&ser, LS_DR10, &config).expect("ser");
        assert!(!ser.size_is_isophotal);
    }
}

#[cfg(test)]
mod stellar_mass_tests {
    use super::*;
    use mongodb::bson::doc;

    const RA: f64 = 148.20647;
    const DEC: f64 = 2.7405443;

    /// DESI J095249.55+024426.0, which REGALADE lists twice.
    fn rows() -> Vec<Document> {
        vec![
            doc! { "_id": 30_000_001_i64, "ra": RA, "dec": DEC, "z": 0.2374, "logM": 9.48 },
            doc! { "_id": 30_000_000_i64, "ra": RA, "dec": DEC, "z": 0.0977, "logM": 9.63 },
            // A neighbour with no mass, closest to every redshift.
            doc! { "_id": 1_i64, "ra": RA, "dec": DEC, "z": 0.1 },
            doc! { "_id": 2_i64, "ra": RA, "dec": DEC + 3.0 / 3600.0, "z": 0.1, "logM": 11.0 },
        ]
    }

    fn picked(host_z: Option<f64>) -> Option<i64> {
        let rows = rows();
        stellar_mass_row(&rows, RA, DEC, 2.0, host_z).map(|row| row.get_i64("_id").unwrap())
    }

    #[test]
    fn a_duplicate_is_resolved_by_the_host_redshift() {
        assert_eq!(picked(Some(0.1)), Some(30_000_000));
        assert_eq!(picked(Some(0.23)), Some(30_000_001));
    }

    #[test]
    fn without_a_host_redshift_the_first_row_in_the_file_wins() {
        assert_eq!(picked(None), Some(30_000_000));
    }

    #[test]
    fn nothing_beyond_the_match_radius_is_taken() {
        let rows = rows();
        let far = stellar_mass_row(&rows[3..], RA, DEC, 2.0, Some(0.1));
        assert!(far.is_none());
    }
}
