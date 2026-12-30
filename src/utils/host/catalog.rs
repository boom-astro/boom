//! Turning cross-match documents into [`GalaxyCandidate`]s.
//!
//! NED-LVS gives an angular diameter with an axis ratio and position angle,
//! Legacy Survey gives a Tractor half-light radius plus ellipticity components.
//! Both end up as the same semi-axes and PA.

use flare::spatial::great_circle_distance;
use mongodb::bson::{Bson, Document};
use std::collections::HashMap;

use crate::utils::spatial::get_opt_f64_from_doc as opt_f64;

use super::config::{DeepFieldCatalog, HostGalaxyConfig};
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
    "Diam_ra",
    "Diam_dec",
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
/// inside an accepted NED-LVS galaxy (d_DLR <= 1) is dropped, unless it has its
/// own spectroscopic redshift and passes the cuts of `is_separate_galaxy`. A
/// DESI spectrum on
/// a galaxy's centre then replaces its missing or photometric redshift, and
/// failing that a NED spectroscopic redshift there, even from a row with no
/// diameter or of an excluded type, and failing that a deep-field photo-z.
/// Deep-field galaxies with sizes that none of these covers come last. Last,
/// a galaxy listed twice in one catalog is reduced to its larger listing.
pub fn collect_galaxies(
    xmatches: &std::collections::HashMap<String, Vec<Document>>,
    config: &HostGalaxyConfig,
) -> Vec<GalaxyCandidate> {
    let mut galaxies = shaped_galaxies(xmatches, config);
    let shaped = galaxies.len();
    add_deep_field_galaxies(&mut galaxies, xmatches, config);
    let spectra = xmatches.get(&config.desi_catalog);
    let ned = xmatches.get(&config.ned_catalog);
    for (i, galaxy) in galaxies.iter_mut().enumerate() {
        if let Some(spectra) = spectra {
            add_spectroscopic_redshift(galaxy, spectra, config);
        }
        if let Some(ned) = ned {
            add_ned_redshift(galaxy, ned, config);
        }
        if i < shaped {
            add_deep_field_redshift(galaxy, xmatches, config);
        }
    }
    let off_centre = ned
        .map(|rows| offsets_from_ellipse_centre(rows))
        .unwrap_or_default();
    merge_duplicate_listings(galaxies, &off_centre, config)
}

/// NED-LVS lists some galaxies under several names, and Legacy Survey and
/// Pan-STARRS split some into a core and a disk, so each listing would take a
/// share of one galaxy's posterior. A listing centred within `duplicate_max_dlr`
/// of a larger listing from the same catalog is dropped, unless both have
/// spectroscopic redshifts more than `duplicate_max_dz` apart (a background
/// galaxy seen through a foreground one). The larger listing takes the dropped
/// one's spectroscopic redshift when it has none.
///
/// NED-LVS also lists galaxy pairs and triplets (`GPair`, `GTrpl`). These are
/// considered after every other listing, so they never absorb a galaxy. Two
/// numbered members of one system (`NED01`, `NED02`) are never merged.
pub(super) fn merge_duplicate_listings(
    galaxies: Vec<GalaxyCandidate>,
    ned_off_centre: &HashMap<String, f64>,
    config: &HostGalaxyConfig,
) -> Vec<GalaxyCandidate> {
    let mut largest_first: Vec<usize> = (0..galaxies.len()).collect();
    // Among listings of exactly the same size, numbered members listed with another
    // member go first, then the one nearest the centre of the ellipse, then one with a
    // spectroscopic redshift, and then they are ordered by position, so which one is kept
    // does not depend on the order the catalogs returned them in.
    let is_paired_member: Vec<bool> = galaxies
        .iter()
        .map(|g| galaxies.iter().any(|other| are_different_members(other, g)))
        .collect();
    let off_centre: Vec<f64> = galaxies
        .iter()
        .map(|g| {
            g.objname
                .as_ref()
                .filter(|_| g.catalog.as_deref() == Some(NED))
                .and_then(|name| ned_off_centre.get(name))
                .copied()
                .unwrap_or(f64::INFINITY)
        })
        .collect();
    largest_first.sort_by(|&i, &j| {
        let (a, b) = (&galaxies[i], &galaxies[j]);
        is_galaxy_group(a)
            .cmp(&is_galaxy_group(b))
            .then_with(|| b.a_arcsec.total_cmp(&a.a_arcsec))
            .then_with(|| is_paired_member[j].cmp(&is_paired_member[i]))
            .then_with(|| off_centre[i].total_cmp(&off_centre[j]))
            .then_with(|| {
                spectroscopic_redshift(b)
                    .is_some()
                    .cmp(&spectroscopic_redshift(a).is_some())
            })
            .then_with(|| a.ra.total_cmp(&b.ra))
            .then_with(|| a.dec.total_cmp(&b.dec))
    });
    let mut slots: Vec<Option<GalaxyCandidate>> = galaxies.into_iter().map(Some).collect();
    let mut kept: Vec<(usize, Ellipse)> = Vec::new();
    // The numbered members each kept listing has absorbed.
    let mut absorbed: Vec<(usize, GalaxyCandidate)> = Vec::new();
    for i in largest_first {
        let Some(galaxy) = slots[i].as_ref() else {
            continue;
        };
        let larger = kept.iter().find_map(|(k, ellipse)| {
            let other = slots[*k].as_ref()?;
            (other.catalog == galaxy.catalog
                && !are_different_members(other, galaxy)
                && !absorbed
                    .iter()
                    .any(|(by, member)| by == k && are_different_members(member, galaxy))
                && compute_dlr(galaxy.ra, galaxy.dec, other.ra, other.dec, ellipse)
                    .fractional_offset
                    <= config.duplicate_max_dlr
                && !spectroscopic_redshifts_differ(other, galaxy, config.duplicate_max_dz))
            .then_some(*k)
        });
        match larger {
            Some(k) => {
                let duplicate = slots[i].take().expect("listing visited once");
                if let Some(galaxy) = slots[k].as_mut() {
                    if system_member(&duplicate).is_some() {
                        absorbed.push((k, duplicate.clone()));
                    }
                    adopt_spectroscopic_redshift(galaxy, duplicate);
                }
            }
            None => {
                if let Ok(ellipse) = Ellipse::from_candidate(galaxy, config.min_axis_arcsec) {
                    kept.push((i, ellipse));
                }
            }
        }
    }
    slots.into_iter().flatten().collect()
}

/// How far in arcsec each NED-LVS listing lies from the centre of its ellipse
/// (`Diam_ra`, `Diam_dec`), by name. Rows without a centre are left out.
fn offsets_from_ellipse_centre(rows: &[Document]) -> HashMap<String, f64> {
    rows.iter()
        .filter_map(|doc| {
            let offset = great_circle_distance(
                opt_f64(doc, "ra")?,
                opt_f64(doc, "dec")?,
                opt_f64(doc, "Diam_ra")?,
                opt_f64(doc, "Diam_dec")?,
            ) * 3600.0;
            Some((opt_objname(doc, "_id")?, offset))
        })
        .collect()
}

fn is_galaxy_group(galaxy: &GalaxyCandidate) -> bool {
    matches!(galaxy.objtype.as_deref(), Some("GPair" | "GTrpl"))
}

/// Whether two names are different numbered members of one system, such as
/// `NGC 3690 NED01` and `NGC 3690 NED02`.
fn are_different_members(a: &GalaxyCandidate, b: &GalaxyCandidate) -> bool {
    matches!(
        (system_member(a), system_member(b)),
        (Some((system_a, a)), Some((system_b, b))) if system_a == system_b && a != b
    )
}

/// The system and number of a numbered member, such as (`NGC 3690`, `01`).
fn system_member(galaxy: &GalaxyCandidate) -> Option<(&str, &str)> {
    let (system, number) = galaxy.objname.as_deref()?.rsplit_once(" NED")?;
    let numbered = !number.is_empty() && number.bytes().all(|c| c.is_ascii_digit());
    numbered.then_some((system, number))
}

fn spectroscopic_redshift(galaxy: &GalaxyCandidate) -> Option<f64> {
    if lacks_spectroscopic_redshift(galaxy.redshift, galaxy.redshift_type.as_deref()) {
        None
    } else {
        galaxy.redshift
    }
}

fn spectroscopic_redshifts_differ(a: &GalaxyCandidate, b: &GalaxyCandidate, max_dz: f64) -> bool {
    match (spectroscopic_redshift(a), spectroscopic_redshift(b)) {
        (Some(za), Some(zb)) => (za - zb).abs() > max_dz,
        _ => false,
    }
}

fn adopt_spectroscopic_redshift(galaxy: &mut GalaxyCandidate, duplicate: GalaxyCandidate) {
    if spectroscopic_redshift(galaxy).is_some() || spectroscopic_redshift(&duplicate).is_none() {
        return;
    }
    galaxy.redshift = duplicate.redshift;
    galaxy.redshift_err = duplicate.redshift_err;
    galaxy.redshift_type = duplicate.redshift_type;
    galaxy.redshift_catalog = duplicate.redshift_catalog;
    galaxy.redshift_source_id = duplicate.redshift_source_id;
    drop_redshift_distance(&mut galaxy.dist_mpc, &mut galaxy.dist_mpc_method);
    if galaxy.dist_mpc.is_none() {
        galaxy.dist_mpc = duplicate.dist_mpc;
        galaxy.dist_mpc_method = duplicate.dist_mpc_method;
    }
}

/// Deep-field galaxies, from the catalogs with an `r_half` column, that no
/// earlier candidate covers (d_DLR <= 1): the hosts too faint for Legacy Survey.
/// Each is circular, because the deep catalogs' position-angle conventions are
/// not documented, with its catalog's half-light radius and photo-z.
fn add_deep_field_galaxies(
    galaxies: &mut Vec<GalaxyCandidate>,
    xmatches: &std::collections::HashMap<String, Vec<Document>>,
    config: &HostGalaxyConfig,
) {
    for source in &config.deep_fields {
        let Some(rows) = xmatches.get(&source.catalog) else {
            continue;
        };
        for doc in rows {
            let Some(candidate) = galaxy_from_deep_field(doc, source) else {
                continue;
            };
            let covered = galaxies.iter().any(|g| {
                Ellipse::from_candidate(g, config.min_axis_arcsec).is_ok_and(|e| {
                    compute_dlr(candidate.ra, candidate.dec, g.ra, g.dec, &e).fractional_offset
                        <= 1.0
                })
            });
            if !covered {
                galaxies.push(candidate);
            }
        }
    }
}

fn galaxy_from_deep_field(doc: &Document, source: &DeepFieldCatalog) -> Option<GalaxyCandidate> {
    let r_half = opt_f64(doc, source.r_half.as_deref()?)
        .filter(|r| *r > 0.0)?
        .max(source.min_r_half_arcsec.unwrap_or(0.0));
    let redshift = opt_f64(doc, &source.z).filter(|z| *z > 0.0)?;
    Some(GalaxyCandidate {
        ra: opt_f64(doc, "ra")?,
        dec: opt_f64(doc, "dec")?,
        a_arcsec: r_half,
        b_arcsec: r_half,
        pa_deg: 0.0,
        redshift: Some(redshift),
        redshift_err: interval_half_width(doc, source),
        redshift_type: Some(PHOTOMETRIC.to_string()),
        redshift_catalog: Some(source.catalog.clone()),
        redshift_source_id: opt_objname(doc, "_id"),
        dist_mpc: None,
        dist_mpc_method: None,
        mag: source.mag.as_deref().and_then(|key| opt_f64(doc, key)),
        mag_err: None,
        objtype: None,
        objname: opt_objname(doc, "_id"),
        catalog: Some(source.catalog.clone()),
        size_is_isophotal: false,
        diam_survey: None,
        orientation_is_nominal: true,
        rex_snr_band: None,
        r_flux: None,
    })
}

fn interval_half_width(doc: &Document, source: &DeepFieldCatalog) -> Option<f64> {
    match (opt_f64(doc, &source.z_low), opt_f64(doc, &source.z_high)) {
        (Some(low), Some(high)) if high > low => Some(0.5 * (high - low)),
        _ => None,
    }
}

/// The first deep-field photo-z, in `config.deep_fields` order, with a row on the
/// galaxy's centre. These come from tens of bands, so they replace the Legacy,
/// PS1-STRM or NED photo-z a galaxy may carry; a spectroscopic redshift is kept.
pub(super) fn add_deep_field_redshift(
    galaxy: &mut GalaxyCandidate,
    xmatches: &std::collections::HashMap<String, Vec<Document>>,
    config: &HostGalaxyConfig,
) {
    if !lacks_spectroscopic_redshift(galaxy.redshift, galaxy.redshift_type.as_deref()) {
        return;
    }
    for source in &config.deep_fields {
        let Some(rows) = xmatches.get(&source.catalog) else {
            continue;
        };
        let Some(doc) = nearest_where(
            rows,
            galaxy.ra,
            galaxy.dec,
            config.deep_field_match_arcsec,
            |d| opt_f64(d, &source.z).is_some_and(|z| z > 0.0),
        ) else {
            continue;
        };
        galaxy.redshift = opt_f64(doc, &source.z);
        galaxy.redshift_err = interval_half_width(doc, source);
        galaxy.redshift_type = Some(PHOTOMETRIC.to_string());
        galaxy.redshift_catalog = Some(source.catalog.clone());
        galaxy.redshift_source_id = opt_objname(doc, "_id");
        drop_redshift_distance(&mut galaxy.dist_mpc, &mut galaxy.dist_mpc_method);
        return;
    }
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
    let radius = config.host_match_arcsec(galaxy.catalog.as_deref(), config.spectrum_match_arcsec);
    let spectrum = nearest_galaxy_spectrum(spectra, galaxy.ra, galaxy.dec, radius);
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
        config.host_match_arcsec(galaxy.catalog.as_deref(), config.spectrum_match_arcsec),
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
        if !is_fragment
            || is_separate_galaxy(&candidate, doc, ls_docs, &ned_ellipses, xmatches, config)
        {
            galaxies.push(candidate);
        }
    }

    galaxies
}

/// How far from a NED-LVS galaxy's centre a Legacy row must lie to be anything
/// but that galaxy's core.
const CORE_RADIUS_ARCSEC: f64 = 3.0;
/// The faintest a second galaxy may be, as a fraction of the r-band flux of the
/// NED-LVS galaxy's core. Fainter rows with a spectrum are mostly bright knots.
const MIN_FLUX_RATIO: f64 = 0.1;
/// Above this multiple of the core's flux the row is the NED-LVS galaxy itself,
/// fitted off its catalogued centre.
const MAX_FLUX_RATIO: f64 = 10.0;

/// Whether a Legacy row inside a NED-LVS ellipse is a galaxy in its own right:
/// it has a spectroscopic redshift from Legacy or DESI, its r-band flux is not
/// mostly its neighbours' (`rex_max_fracflux`, as for REX rows), it lies off
/// every NED-LVS centre, and its flux is comparable to that of the core of any
/// galaxy containing it. A core with no Legacy flux leaves nothing to compare
/// with, so the row is dropped.
fn is_separate_galaxy(
    candidate: &GalaxyCandidate,
    doc: &Document,
    ls_docs: &[Document],
    ned_ellipses: &[(f64, f64, Ellipse)],
    xmatches: &std::collections::HashMap<String, Vec<Document>>,
    config: &HostGalaxyConfig,
) -> bool {
    let arcsec = |ra: f64, dec: f64, to_ra: f64, to_dec: f64| {
        great_circle_distance(ra, dec, to_ra, to_dec) * 3600.0
    };
    let has_spectrum = spectroscopic_redshift(candidate).is_some()
        || xmatches.get(&config.desi_catalog).is_some_and(|spectra| {
            nearest_galaxy_spectrum(
                spectra,
                candidate.ra,
                candidate.dec,
                config.spectrum_match_arcsec,
            )
            .is_some()
        });
    let Some(flux) = opt_f64(doc, "flux_r") else {
        return false;
    };
    let blended = opt_f64(doc, "fracflux_r").is_some_and(|f| f > config.rex_max_fracflux);
    has_spectrum
        && !blended
        && ned_ellipses.iter().all(|(ra, dec, ellipse)| {
            if arcsec(candidate.ra, candidate.dec, *ra, *dec) <= CORE_RADIUS_ARCSEC {
                return false;
            }
            if compute_dlr(candidate.ra, candidate.dec, *ra, *dec, ellipse).fractional_offset > 1.0
            {
                return true;
            }
            let core_flux = ls_docs
                .iter()
                .filter(|row| {
                    opt_f64(row, "ra")
                        .zip(opt_f64(row, "dec"))
                        .is_some_and(|(r, d)| arcsec(r, d, *ra, *dec) <= CORE_RADIUS_ARCSEC)
                })
                .filter_map(|row| opt_f64(row, "flux_r"))
                .fold(0.0, f64::max);
            core_flux > 0.0
                && (MIN_FLUX_RATIO * core_flux..=MAX_FLUX_RATIO * core_flux).contains(&flux)
        })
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
    fn only_a_separate_galaxy_with_a_spectrum_survives_inside_a_ned_galaxy() {
        let config = HostGalaxyConfig::default();
        let row = |name: &str, north_arcsec: f64, flux: f64, z_spec: Option<f64>| {
            let mut doc = ls_doc(name, 185.728_75, 15.822_3 + north_arcsec / 3600.0);
            doc.insert("flux_r", flux);
            if let Some(z) = z_spec {
                doc.insert("z_spec", z);
            }
            doc
        };

        let mut xmatches = HashMap::new();
        xmatches.insert(config.ned_catalog.clone(), vec![ned_doc()]);
        xmatches.insert(
            config.ls_dr10_catalog.clone(),
            vec![
                row("core", 0.0, 100.0, Some(0.005)),
                row("off-centre core", 2.0, 100.0, Some(0.005)),
                row("knot", 30.0, 2.0, Some(0.005)),
                row("no spectrum", 40.0, 60.0, None),
                row("companion", 20.0, 60.0, Some(0.059)),
                row("the galaxy itself", 25.0, 1001.0, Some(0.005)),
                {
                    let mut blended = row("blended", 35.0, 60.0, Some(0.059));
                    blended.insert("fracflux_r", 0.51);
                    blended
                },
            ],
        );

        let names: Vec<_> = collect_galaxies(&xmatches, &config)
            .into_iter()
            .filter(|g| g.catalog.as_deref() == Some(LS_DR10))
            .filter_map(|g| g.objname)
            .collect();

        assert_eq!(names, ["companion"]);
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

    fn deep_config() -> HostGalaxyConfig {
        let source = |catalog: &str, z: &str, low: &str, high: &str| DeepFieldCatalog {
            catalog: catalog.to_string(),
            z: z.to_string(),
            z_low: low.to_string(),
            z_high: high.to_string(),
            r_half: None,
            min_r_half_arcsec: None,
            mag: None,
        };
        HostGalaxyConfig {
            deep_fields: vec![
                source("COSMOS_Web", "zfinal", "zpdf_l68", "zpdf_u68"),
                source(
                    "Euclid_DR1_PHZ",
                    "phz_median",
                    "phz_70_int_1",
                    "phz_70_int_2",
                ),
            ],
            ..Default::default()
        }
    }

    /// A Legacy galaxy with a 5-band photo-z, and deep-field rows 0.2" and 2" off it.
    fn deep_xmatches(config: &HostGalaxyConfig) -> HashMap<String, Vec<Document>> {
        let (ra, dec) = (150.1, 2.2);
        let mut galaxy = ls_doc("ls-1", ra, dec);
        galaxy.insert("z_phot_median", 0.9);
        galaxy.insert("z_phot_std", 0.3);
        let near = 0.2 / 3600.0;
        let mut xmatches = HashMap::new();
        xmatches.insert(config.ls_dr10_catalog.clone(), vec![galaxy]);
        xmatches.insert(
            "Euclid_DR1_PHZ".to_string(),
            vec![
                doc! { "_id": 7_i64, "ra": ra + near, "dec": dec, "phz_median": 1.31,
                "phz_70_int_1": 1.2, "phz_70_int_2": 1.4 },
                doc! { "_id": 8_i64, "ra": ra + 2.0 / 3600.0, "dec": dec, "phz_median": 0.4,
                "phz_70_int_1": 0.3, "phz_70_int_2": 0.5 },
            ],
        );
        xmatches
    }

    #[test]
    fn a_deep_field_photo_z_replaces_a_legacy_one() {
        let config = deep_config();
        let galaxies = collect_galaxies(&deep_xmatches(&config), &config);
        let g = &galaxies[0];
        assert_close!(g.redshift.unwrap(), 1.31);
        assert_close!(g.redshift_err.unwrap(), 0.1);
        assert_eq!(g.redshift_type.as_deref(), Some(PHOTOMETRIC));
        assert_eq!(g.redshift_catalog.as_deref(), Some("Euclid_DR1_PHZ"));
        assert_eq!(g.redshift_source_id.as_deref(), Some("7"));
    }

    #[test]
    fn the_first_deep_catalog_with_a_row_wins() {
        let config = deep_config();
        let mut xmatches = deep_xmatches(&config);
        xmatches.insert(
            "COSMOS_Web".to_string(),
            vec![
                doc! { "_id": 5_i64, "ra": 150.1, "dec": 2.2, "zfinal": 1.25,
                "zpdf_l68": 1.21, "zpdf_u68": 1.29 },
            ],
        );
        let galaxies = collect_galaxies(&xmatches, &config);
        assert_eq!(galaxies[0].redshift_catalog.as_deref(), Some("COSMOS_Web"));
        assert_close!(galaxies[0].redshift.unwrap(), 1.25);
    }

    #[test]
    fn a_spectroscopic_redshift_outranks_a_deep_field_photo_z() {
        let config = deep_config();
        let mut xmatches = deep_xmatches(&config);
        let ls = &mut xmatches.get_mut(&config.ls_dr10_catalog).unwrap()[0];
        ls.insert("z_spec", 1.302);
        let galaxies = collect_galaxies(&xmatches, &config);
        assert_eq!(galaxies[0].redshift_type.as_deref(), Some(SPECTROSCOPIC));
        assert_close!(galaxies[0].redshift.unwrap(), 1.302);
    }

    /// COSMOS-Web and COSMOS2020 with sizes, Euclid without.
    fn sized_config() -> HostGalaxyConfig {
        let mut config = deep_config();
        config.deep_fields[0].r_half = Some("r_half_arcsec".to_string());
        config.deep_fields[0].mag = Some("mag_model_f444w".to_string());
        config.deep_fields.insert(
            1,
            DeepFieldCatalog {
                catalog: "COSMOS2020".to_string(),
                z: "lp_zpdf".to_string(),
                z_low: "lp_zpdf_l68".to_string(),
                z_high: "lp_zpdf_u68".to_string(),
                r_half: Some("r_half_arcsec".to_string()),
                min_r_half_arcsec: None,
                mag: None,
            },
        );
        config
    }

    #[test]
    fn a_faint_deep_field_galaxy_becomes_a_circular_candidate() {
        let config = sized_config();
        let (ra, dec) = (150.1, 2.2);
        let mut xmatches = HashMap::new();
        xmatches.insert(
            "COSMOS_Web".to_string(),
            vec![doc! { "_id": 11_i64, "ra": ra, "dec": dec, "zfinal": 1.8,
            "zpdf_l68": 1.6, "zpdf_u68": 2.0, "r_half_arcsec": 0.3,
            "mag_model_f444w": 25.6 }],
        );
        // The same galaxy in COSMOS2020, 0.1" away, is not a second candidate.
        xmatches.insert(
            "COSMOS2020".to_string(),
            vec![
                doc! { "_id": 12_i64, "ra": ra + 0.1 / 3600.0, "dec": dec, "lp_zpdf": 1.7,
                "lp_zpdf_l68": 1.5, "lp_zpdf_u68": 1.9, "r_half_arcsec": 0.6 },
            ],
        );
        let galaxies = collect_galaxies(&xmatches, &config);
        assert_eq!(galaxies.len(), 1);
        let g = &galaxies[0];
        assert_eq!(g.catalog.as_deref(), Some("COSMOS_Web"));
        assert_close!(g.a_arcsec, 0.3);
        assert_close!(g.b_arcsec, 0.3);
        assert!(g.orientation_is_nominal && !g.size_is_isophotal);
        assert_close!(g.redshift.unwrap(), 1.8);
        assert_close!(g.redshift_err.unwrap(), 0.2);
        assert_close!(g.mag.unwrap(), 25.6);
    }

    #[test]
    fn a_deep_field_row_inside_a_legacy_galaxy_only_gives_its_redshift() {
        let config = sized_config();
        let mut xmatches = deep_xmatches(&config);
        xmatches.insert(
            "COSMOS_Web".to_string(),
            vec![
                doc! { "_id": 5_i64, "ra": 150.1, "dec": 2.2, "zfinal": 1.25,
                "zpdf_l68": 1.21, "zpdf_u68": 1.29, "r_half_arcsec": 0.4 },
            ],
        );
        let galaxies = collect_galaxies(&xmatches, &config);
        assert_eq!(galaxies.len(), 1);
        assert_eq!(galaxies[0].catalog.as_deref(), Some(LS_DR10));
        assert_eq!(galaxies[0].redshift_catalog.as_deref(), Some("COSMOS_Web"));
    }

    #[test]
    fn a_deep_field_galaxy_takes_its_own_spectrum_but_not_a_neighbors() {
        let config = sized_config();
        let (ra, dec) = (150.1, 2.2);
        let redshift = |offset_arcsec: f64| {
            let mut xmatches = HashMap::new();
            xmatches.insert(
                "COSMOS_Web".to_string(),
                vec![doc! { "_id": 11_i64, "ra": ra, "dec": dec, "zfinal": 1.8,
                "zpdf_l68": 1.6, "zpdf_u68": 2.0, "r_half_arcsec": 0.3 }],
            );
            xmatches.insert(
                config.desi_catalog.clone(),
                vec![
                    doc! { "_id": 3_i64, "ra": ra, "dec": dec + offset_arcsec / 3600.0,
                    "z": 0.35, "zerr": 0.0001, "zwarn": 0_i64, "spectype": "GALAXY" },
                ],
            );
            collect_galaxies(&xmatches, &config)[0].redshift.unwrap()
        };
        assert_close!(redshift(0.2), 0.35);
        assert_close!(redshift(0.8), 1.8);
    }

    #[test]
    fn a_catalog_without_sizes_adds_no_candidates() {
        let config = sized_config();
        let mut xmatches = HashMap::new();
        xmatches.insert(
            "Euclid_DR1_PHZ".to_string(),
            vec![
                doc! { "_id": 7_i64, "ra": 150.1, "dec": 2.2, "phz_median": 1.31,
                "phz_70_int_1": 1.2, "phz_70_int_2": 1.4 },
            ],
        );
        assert!(collect_galaxies(&xmatches, &config).is_empty());
    }

    #[test]
    fn a_deep_field_row_off_the_centre_is_not_taken() {
        let mut config = deep_config();
        config.deep_field_match_arcsec = 0.1;
        let galaxies = collect_galaxies(&deep_xmatches(&config), &config);
        assert_eq!(galaxies[0].redshift_catalog.as_deref(), Some(LS_DR10));
        assert_close!(galaxies[0].redshift.unwrap(), 0.9);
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
            "desi_sed_catalog",
            "deep_fields",
            "deep_field_match_arcsec",
            "duplicate_max_dlr",
            "duplicate_max_dz",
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

#[cfg(test)]
mod duplicate_tests {
    use super::*;
    use mongodb::bson::doc;
    use std::collections::HashMap;

    const RA: f64 = 185.728_75;
    const DEC: f64 = 15.822_3;

    /// A NED-LVS row `dec_arcsec` north of RA, DEC with a 60 arcsec semi-major axis.
    fn ned(name: &str, dec_arcsec: f64, z: Option<(f64, &str)>) -> Document {
        let mut row = doc! {
            "_id": name,
            "ra": RA,
            "dec": DEC + dec_arcsec / 3600.0,
            "objtype": "G",
            "Diam": 120.0_f64,
            "Diam_ba": 0.8_f64,
            "Diam_pa": 0.0_f64,
        };
        if let Some((z, tech)) = z {
            row.insert("z", z);
            row.insert("z_tech", tech);
        }
        row
    }

    fn collect_ned(rows: Vec<Document>) -> Vec<GalaxyCandidate> {
        let config = HostGalaxyConfig::default();
        let mut xmatches = HashMap::new();
        xmatches.insert(config.ned_catalog.clone(), rows);
        collect_galaxies(&xmatches, &config)
    }

    fn names(galaxies: &[GalaxyCandidate]) -> Vec<&str> {
        galaxies
            .iter()
            .filter_map(|g| g.objname.as_deref())
            .collect()
    }

    #[test]
    fn aliases_of_one_ned_galaxy_become_one_candidate_with_the_spectroscopic_redshift() {
        // The alias is beyond spectrum_match_arcsec, so only the merge can carry its redshift.
        let mut alias = ned("SDSS J104504.40+000617.2", 3.0, Some((0.0393, "SPEC")));
        alias.insert("Diam", 100.0_f64);
        let galaxies = collect_ned(vec![ned("UGC 05867", 0.0, Some((0.0401, "PHOT"))), alias]);
        assert_eq!(names(&galaxies), ["UGC 05867"]);
        let host = &galaxies[0];
        assert_eq!(host.redshift, Some(0.0393));
        assert_eq!(host.redshift_type.as_deref(), Some(SPECTROSCOPIC));
        assert_eq!(
            host.redshift_source_id.as_deref(),
            Some("SDSS J104504.40+000617.2")
        );
    }

    #[test]
    fn the_larger_listing_is_kept() {
        let mut small = ned("small", 5.0, None);
        small.insert("Diam", 20.0_f64);
        let galaxies = collect_ned(vec![small, ned("large", 0.0, None)]);
        assert_eq!(names(&galaxies), ["large"]);
    }

    #[test]
    fn a_background_galaxy_with_another_spectroscopic_redshift_stays() {
        let galaxies = collect_ned(vec![
            ned("foreground", 0.0, Some((0.027, "SPEC"))),
            ned("background", 10.0, Some((0.115, "SPEC"))),
        ]);
        assert_eq!(names(&galaxies), ["foreground", "background"]);
    }

    #[test]
    fn pair_members_beyond_duplicate_max_dlr_stay_separate() {
        // 45 arcsec along a 60 arcsec major axis is d_DLR 0.75.
        let galaxies = collect_ned(vec![ned("NED01", 0.0, None), ned("NED02", 45.0, None)]);
        assert_eq!(names(&galaxies), ["NED01", "NED02"]);
    }

    #[test]
    fn equal_sized_duplicates_keep_the_same_listing_whatever_the_input_order() {
        // Both listings have the same Diam, so only the tie-break decides which one stays.
        let forward = collect_ned(vec![ned("A", 0.0, None), ned("B", 3.0, None)]);
        let backward = collect_ned(vec![ned("B", 3.0, None), ned("A", 0.0, None)]);
        assert_eq!(names(&forward).len(), 1);
        assert_eq!(names(&forward), names(&backward));
    }

    #[test]
    fn among_equal_sizes_the_listing_nearest_the_ellipse_centre_is_kept() {
        // "elsewhere" is first by position and has the only spectrum, so only the
        // ellipse centre ranks it second.
        let rows = || {
            [
                ned("elsewhere", 0.0, Some((0.05, "SPEC"))),
                ned("centre", 8.0, None),
            ]
            .map(|mut row| {
                row.insert("Diam_ra", RA);
                row.insert("Diam_dec", DEC + 8.0 / 3600.0);
                row
            })
        };
        let [elsewhere, centre] = rows();
        let forward = collect_ned(vec![elsewhere, centre]);
        let [elsewhere, centre] = rows();
        let backward = collect_ned(vec![centre, elsewhere]);
        for galaxies in [forward, backward] {
            assert_eq!(names(&galaxies), ["centre"]);
            assert_eq!(galaxies[0].redshift, Some(0.05));
        }
    }

    #[test]
    fn a_listing_absorbs_only_one_numbered_member_of_a_system() {
        let mut alias = ned("alias", 0.0, None);
        alias.insert("Diam", 130.0_f64);
        let galaxies = collect_ned(vec![
            alias,
            ned("MCG -01-03-008 NED01", 3.0, None),
            ned("MCG -01-03-008 NED02", 6.0, None),
        ]);
        assert_eq!(galaxies.len(), 2);
        assert!(names(&galaxies).contains(&"alias"));
    }

    #[test]
    fn among_equal_sizes_the_listing_with_a_spectroscopic_redshift_is_kept() {
        // "photometric" is first by position, so only its redshift type ranks it second.
        let rows = || {
            [
                ned("photometric", 0.0, Some((0.0401, "PHOT"))),
                ned("spectroscopic", 3.0, Some((0.0393, "SPEC"))),
            ]
        };
        let [phot, spec] = rows();
        let forward = collect_ned(vec![phot, spec]);
        let [phot, spec] = rows();
        let backward = collect_ned(vec![spec, phot]);
        for galaxies in [forward, backward] {
            assert_eq!(names(&galaxies), ["spectroscopic"]);
            assert_eq!(galaxies[0].redshift, Some(0.0393));
        }
    }

    #[test]
    fn a_tie_between_three_listings_is_resolved_the_same_way_in_every_order() {
        let rows = || {
            vec![
                ned("A", 0.0, Some((0.0401, "PHOT"))),
                ned("B", 2.0, Some((0.0393, "SPEC"))),
                ned("C", 4.0, None),
            ]
        };
        let expected = collect_ned(rows());
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let base = rows();
            let galaxies = collect_ned(order.iter().map(|&i| base[i].clone()).collect());
            assert_eq!(names(&galaxies), names(&expected), "order {order:?}");
            assert_eq!(
                galaxies[0].redshift, expected[0].redshift,
                "order {order:?}"
            );
        }
    }

    fn listing(name: &str, objtype: &str, diam_arcsec: f64, z: Option<f64>) -> Document {
        let mut row = ned(name, 0.0, z.map(|z| (z, "SPEC")));
        row.insert("objtype", objtype);
        row.insert("Diam", diam_arcsec);
        row
    }

    #[test]
    fn a_pair_or_triplet_does_not_absorb_a_galaxy() {
        for group in ["GPair", "GTrpl"] {
            for diam in [60.0, 90.0] {
                let galaxies = collect_ned(vec![
                    listing("IC 1008", group, diam, Some(0.022)),
                    listing("IC 1008 NED02", "G", 60.0, None),
                ]);
                assert_eq!(names(&galaxies), ["IC 1008 NED02"], "{group} {diam}");
                // The galaxy takes the redshift of the pair it absorbs.
                assert_eq!(galaxies[0].redshift, Some(0.022), "{group} {diam}");
            }
        }
    }

    #[test]
    fn numbered_members_of_one_system_are_not_merged() {
        let rows = |second: &str| {
            vec![
                listing("UGC 03141 NED01", "G", 60.0, None),
                listing(second, "G", 40.0, None),
            ]
        };
        assert_eq!(collect_ned(rows("UGC 03141 NED02")).len(), 2);
        // Another name for the same galaxy is still merged, member or not.
        assert_eq!(collect_ned(rows("UGC 03141")).len(), 1);
        assert_eq!(collect_ned(rows("MCG +00-00-001 NED02")).len(), 1);
    }

    #[test]
    fn an_equal_sized_alias_does_not_absorb_two_numbered_members() {
        let galaxies = collect_ned(vec![
            ned("6dF J0045192-034136", 0.0, Some((0.0684, "SPEC"))),
            ned("MCG -01-03-008 NED01", 3.0, None),
            ned("MCG -01-03-008 NED02", 6.0, None),
        ]);
        assert_eq!(
            names(&galaxies),
            ["MCG -01-03-008 NED01", "MCG -01-03-008 NED02"]
        );
    }

    #[test]
    fn listings_from_different_catalogs_are_not_merged() {
        let config = HostGalaxyConfig::default();
        let ned_galaxy = galaxy_from_ned(&ned("NED", 0.0, None), &config).unwrap();
        let mut other = ned_galaxy.clone();
        other.catalog = Some(crate::catalogs::PS1_HOSTS_COLLECTION.to_string());
        other.a_arcsec /= 2.0;
        assert_eq!(
            merge_duplicate_listings(vec![ned_galaxy, other], &HashMap::new(), &config).len(),
            2
        );
    }

    #[test]
    fn a_legacy_core_inside_its_disk_is_merged() {
        let config = HostGalaxyConfig::default();
        let row = |id: &str, dec_arcsec: f64, shape_r: f64| {
            doc! {
                "_id": id,
                "ra": RA,
                "dec": DEC + dec_arcsec / 3600.0,
                "objtype": "SER",
                "shape_r": shape_r,
                "shape_e1": 0.0_f64,
                "shape_e2": 0.0_f64,
            }
        };
        let mut xmatches = HashMap::new();
        xmatches.insert(
            config.ls_dr10_catalog.clone(),
            vec![
                row("core", 0.3, 0.8),
                row("disk", 0.0, 4.0),
                row("neighbour", 30.0, 1.0),
            ],
        );
        let galaxies = collect_galaxies(&xmatches, &config);
        assert_eq!(names(&galaxies), ["disk", "neighbour"]);
    }
}
