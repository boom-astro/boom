//! Shape-aware host-galaxy association.
//!
//! Scores each galaxy cross-match by its directional light radius (DLR), the
//! galaxy's radius along the direction of the transient, rather than by a fixed
//! circular aperture. `d_DLR = separation / DLR` says how many galaxy-radii out
//! the transient sits.

use std::collections::HashMap;

use mongodb::bson::Document;

#[cfg(test)]
macro_rules! assert_close {
    ($a:expr, $b:expr) => {
        assert_close!($a, $b, epsilon = 1e-9)
    };
    ($a:expr, $b:expr, epsilon = $eps:expr) => {{
        let (a, b, eps): (f64, f64, f64) = ($a, $b, $eps);
        assert!(
            (a - b).abs() <= eps,
            "{} !~= {} (|delta| = {} > {})",
            a,
            b,
            (a - b).abs(),
            eps
        );
    }};
}

mod associate;
mod association;
mod catalog;
mod config;
mod dlr;
mod ellipse;
mod error;
mod likelihood;
mod photometry;
mod prior;
mod properties;
mod ps1;
mod rband;
mod redshift;
mod sersic;
mod types;

pub use associate::{associate_host, AssociationConfig, AssociationResult};
pub use association::{HostGalaxyAssociation, HostSummary, StoredHostCandidate};
pub use catalog::{collect_galaxies, galaxy_from_legacy, galaxy_from_ned, LS_DR10, LS_DR9, NED};
pub use config::{DeepFieldCatalog, HostGalaxyConfig, Ps1FallbackConfig};
pub use dlr::{compute_dlr, DlrResult};
pub use ellipse::Ellipse;
pub use error::HostError;
pub use photometry::{attach_photometry, HostPhotometry};
pub use redshift::{redshift_likelihood, RedshiftTermConfig, SourceWidths};
pub use types::{GalaxyCandidate, HostCandidate, Transient};

/// Run host association for one alert from its cross-match results.
///
/// `None` when association is disabled, so callers leave the field off the aux
/// document entirely; an empty association when it ran and matched nothing.
pub fn associate_from_xmatches(
    ra: f64,
    dec: f64,
    xmatches: &HashMap<String, Vec<Document>>,
    config: &HostGalaxyConfig,
) -> Option<HostGalaxyAssociation> {
    if !config.enabled {
        return None;
    }

    let galaxies = collect_galaxies(xmatches, config);
    if galaxies.is_empty() {
        return Some(HostGalaxyAssociation::empty());
    }

    let transient = Transient::new(ra, dec);
    Some(
        associate_host(&transient, &galaxies, &config.association_config())
            .map(|result| HostGalaxyAssociation::from_result(&result))
            // The only error is "no candidates", which the guard above rules out.
            .unwrap_or_else(|_| HostGalaxyAssociation::empty()),
    )
}

#[allow(clippy::too_many_arguments)]
pub async fn associate_with_photometry(
    ra: f64,
    dec: f64,
    xmatches: &HashMap<String, Vec<Document>>,
    config: &HostGalaxyConfig,
    xmatch_configs: &[crate::conf::CatalogXmatchConfig],
    survey: &crate::utils::enums::Survey,
    object_id: &str,
    db: &mongodb::Database,
) -> Option<HostGalaxyAssociation> {
    let mut association = associate_from_xmatches(ra, dec, xmatches, config)?;
    if association.best_host.is_none() {
        if let Some(fallback) =
            ps1::associate(ra, dec, xmatches, config, survey, object_id, db).await
        {
            if fallback.best_host.is_some() || association.candidates.is_empty() {
                association = fallback;
            }
        }
    }
    add_spectrum_at_host_center(
        &mut association,
        xmatches,
        config,
        xmatch_configs,
        survey,
        object_id,
        db,
    )
    .await;
    attach_photometry(
        &mut association,
        xmatches,
        config,
        xmatch_configs,
        survey,
        object_id,
        db,
    )
    .await;
    // DESI's SED fit first (its mass only from DESI_SED_MASS_MIN_Z up), then the
    // Legacy relations and NED-LVS SFRs, then the REGALADE and NED-LVS masses, which
    // run ~0.2 dex above SED fits. Each step fills only what is still missing.
    let sed = desi_sed_fit(&association, xmatches, config, object_id, db).await;
    let sed_mass_first = association
        .best_host
        .as_ref()
        .and_then(|best| best.z)
        .is_none_or(|z| z >= DESI_SED_MASS_MIN_Z);
    if let Some(sed) = &sed {
        let mass = sed.mass.filter(|_| sed_mass_first);
        fill_desi_sed(&mut association, mass, sed.sfr, &sed.catalog);
    }
    add_derived_properties(&mut association, xmatches, config);
    if let Some(sed) = &sed {
        fill_desi_sed(&mut association, sed.mass, None, &sed.catalog);
    }
    add_stellar_mass(&mut association, config, survey, object_id, db).await;
    add_ned_stellar_mass(&mut association, xmatches, config);
    Some(association)
}

/// The mass from scaling relations on the host's Legacy row; the SFR is NED-LVS's
/// for its own galaxies, else the Legacy W3 one.
fn add_derived_properties(
    association: &mut HostGalaxyAssociation,
    xmatches: &HashMap<String, Vec<Document>>,
    config: &HostGalaxyConfig,
) {
    let Some(best) = association.best_host.as_ref() else {
        return;
    };
    let ned = ned_row(best, xmatches, config);
    let legacy = photometry::legacy_row(best, xmatches, config).map(|(_, row, _)| row);
    let mass = legacy
        .filter(|_| best.log_mstar.is_none())
        .and_then(|row| properties::stellar_mass(row, best.z, best.dist_mpc))
        .map(|e| (e.log_value, e.method.to_string()));
    let sfr = ned
        .and_then(|row| ned_star_formation_rate(row, &config.ned_catalog))
        .or_else(|| {
            legacy
                .and_then(|row| properties::star_formation_rate(row, best.z, best.dist_mpc))
                .map(|e| (e.log_value, e.method.to_string()))
        })
        .filter(|_| best.log_sfr.is_none());
    for host in association
        .best_host
        .iter_mut()
        .chain(association.candidates.first_mut())
    {
        if let Some((value, method)) = &mass {
            host.log_mstar = Some(*value);
            host.log_mstar_method = Some(method.clone());
        }
        if let Some((value, method)) = &sfr {
            host.log_sfr = Some(*value);
            host.log_sfr_method = Some(method.clone());
        }
    }
}

/// Median offsets of the catalog masses to FrankenBlast's SED fits on 600 supernova hosts.
const REGALADE_MASS_OFFSET_DEX: f64 = -0.17;
const NED_LVS_MASS_OFFSET_DEX: f64 = -0.20;

/// Median offsets of DESI's CIGALE fits to FrankenBlast's on the 147 of those hosts
/// with one: the mass over all of them, the SFR over the star-forming ones.
const DESI_SED_MASS_OFFSET_DEX: f64 = 0.16;
const DESI_SED_SFR_OFFSET_DEX: f64 = -0.38;

/// Best-fit over likelihood-weighted value; DESI calls a posterior clean inside this.
const DESI_SED_CLEAN_PDF: std::ops::RangeInclusive<f64> = 0.2..=5.0;

/// Below this redshift the Legacy relations' masses scatter less than CIGALE's against
/// FrankenBlast (0.12 vs 0.18 dex on the 147 hosts, all at z < 0.15), so they go first.
const DESI_SED_MASS_MIN_Z: f64 = 0.5;

struct DesiSedFit {
    mass: Option<f64>,
    sfr: Option<f64>,
    catalog: String,
}

/// The CIGALE fit to the host's own DESI spectrum, an SED fit at its spectroscopic
/// redshift, on FrankenBlast's scale.
async fn desi_sed_fit(
    association: &HostGalaxyAssociation,
    xmatches: &HashMap<String, Vec<Document>>,
    config: &HostGalaxyConfig,
    object_id: &str,
    db: &mongodb::Database,
) -> Option<DesiSedFit> {
    let catalog = config.desi_sed_catalog.as_ref()?;
    let targetid = desi_targetid(association.best_host.as_ref()?, xmatches, config)?;
    let row = match db
        .collection::<Document>(catalog)
        .find_one(mongodb::bson::doc! { "_id": targetid })
        .projection(mongodb::bson::doc! {
            "logm": 1, "logsfr": 1, "flag_masspdf": 1, "flag_sfrpdf": 1,
        })
        .await
    {
        Ok(row) => row?,
        Err(error) => {
            tracing::warn!(object_id, %error, "DESI SED fit lookup failed");
            return None;
        }
    };
    Some(DesiSedFit {
        mass: desi_sed_value(&row, "logm", "flag_masspdf").map(|m| m + DESI_SED_MASS_OFFSET_DEX),
        sfr: desi_sed_value(&row, "logsfr", "flag_sfrpdf").map(|s| s + DESI_SED_SFR_OFFSET_DEX),
        catalog: catalog.clone(),
    })
}

/// Sets the mass and SFR the best host does not have yet.
fn fill_desi_sed(
    association: &mut HostGalaxyAssociation,
    mass: Option<f64>,
    sfr: Option<f64>,
    catalog: &str,
) {
    let Some(best) = association.best_host.as_ref() else {
        return;
    };
    let mass = mass.filter(|_| best.log_mstar.is_none());
    let sfr = sfr.filter(|_| best.log_sfr.is_none());
    for host in association
        .best_host
        .iter_mut()
        .chain(association.candidates.first_mut())
    {
        if let Some(value) = mass {
            host.log_mstar = Some(value);
            host.log_mstar_method = Some(catalog.to_string());
        }
        if let Some(value) = sfr {
            host.log_sfr = Some(value);
            host.log_sfr_method = Some(catalog.to_string());
        }
    }
}

/// The DESI spectrum the host's redshift came from, else a galaxy spectrum on its
/// center in the alert's DESI cross-match.
fn desi_targetid(
    best: &StoredHostCandidate,
    xmatches: &HashMap<String, Vec<Document>>,
    config: &HostGalaxyConfig,
) -> Option<i64> {
    if best.z_catalog.as_deref() == Some(config.desi_catalog.as_str()) {
        return best.z_source_id.as_deref()?.parse().ok();
    }
    let radius = config.host_match_arcsec(best.catalog.as_deref(), config.spectrum_match_arcsec);
    let spectra = xmatches.get(&config.desi_catalog)?;
    let spectrum = catalog::nearest_galaxy_spectrum(spectra, best.ra, best.dec, radius)?;
    catalog::opt_objname(spectrum, "_id")?.parse().ok()
}

fn desi_sed_value(row: &Document, key: &str, flag: &str) -> Option<f64> {
    let get = |key| crate::utils::spatial::get_opt_f64_from_doc(row, key);
    get(key).filter(|_| get(flag).is_some_and(|f| DESI_SED_CLEAN_PDF.contains(&f)))
}

fn add_ned_stellar_mass(
    association: &mut HostGalaxyAssociation,
    xmatches: &HashMap<String, Vec<Document>>,
    config: &HostGalaxyConfig,
) {
    let Some(best) = association.best_host.as_ref() else {
        return;
    };
    if best.log_mstar.is_some() {
        return;
    }
    let Some(value) = ned_row(best, xmatches, config)
        .and_then(|row| ned_log(row, "Mstar"))
        .map(|m| m + NED_LVS_MASS_OFFSET_DEX)
    else {
        return;
    };
    for host in association
        .best_host
        .iter_mut()
        .chain(association.candidates.first_mut())
    {
        host.log_mstar = Some(value);
        host.log_mstar_method = Some(config.ned_catalog.clone());
    }
}

/// The host's own NED-LVS row, when NED supplied the host.
fn ned_row<'a>(
    best: &StoredHostCandidate,
    xmatches: &'a HashMap<String, Vec<Document>>,
    config: &HostGalaxyConfig,
) -> Option<&'a Document> {
    if best.catalog.as_deref() != Some(config.ned_catalog.as_str()) {
        return None;
    }
    let id = best.objname.as_deref()?;
    xmatches
        .get(&config.ned_catalog)?
        .iter()
        .find(|doc| catalog::opt_objname(doc, "_id").as_deref() == Some(id))
}

/// NED-LVS masses and SFRs are linear.
fn ned_log(row: &Document, key: &str) -> Option<f64> {
    crate::utils::spatial::get_opt_f64_from_doc(row, key)
        .filter(|v| *v > 0.0)
        .map(f64::log10)
}

/// FUV+W4 where NED-LVS has both bands, else W4 alone; the method names the column.
fn ned_star_formation_rate(row: &Document, catalog: &str) -> Option<(f64, String)> {
    ["SFR_hybrid", "SFR_W4"]
        .into_iter()
        .find_map(|key| ned_log(row, key).map(|value| (value, format!("{catalog}:{key}"))))
}

/// The alert's DESI cross-match is cut at a projected distance from the transient.
#[allow(clippy::too_many_arguments)]
async fn add_spectrum_at_host_center(
    association: &mut HostGalaxyAssociation,
    xmatches: &HashMap<String, Vec<Document>>,
    config: &HostGalaxyConfig,
    xmatch_configs: &[crate::conf::CatalogXmatchConfig],
    survey: &crate::utils::enums::Survey,
    object_id: &str,
    db: &mongodb::Database,
) {
    let Some(best) = association.best_host.as_ref() else {
        return;
    };
    if !catalog::lacks_spectroscopic_redshift(best.z, best.z_type.as_deref()) {
        return;
    }
    let (ra, dec) = (best.ra, best.dec);
    let radius = config.host_match_arcsec(best.catalog.as_deref(), config.spectrum_match_arcsec);
    let in_xmatches = xmatches
        .get(&config.desi_catalog)
        .and_then(|rows| catalog::nearest_galaxy_spectrum(rows, ra, dec, radius))
        .is_some();
    if in_xmatches {
        return;
    }
    let Some(rows) = photometry::rows_at(
        ra,
        dec,
        &config.desi_catalog,
        radius,
        xmatch_configs,
        survey,
        object_id,
        db,
    )
    .await
    else {
        return;
    };
    let Some(spectrum) = catalog::nearest_galaxy_spectrum(&rows, ra, dec, radius) else {
        return;
    };
    let z = crate::utils::spatial::get_opt_f64_from_doc(spectrum, "z");
    let z_err = crate::utils::spatial::get_opt_f64_from_doc(spectrum, "zerr");
    for host in association
        .best_host
        .iter_mut()
        .chain(association.candidates.first_mut())
    {
        host.z = z;
        host.z_err = z_err;
        host.z_type = Some(catalog::SPECTROSCOPIC.to_string());
        host.z_catalog = Some(config.desi_catalog.clone());
        host.z_source_id = catalog::opt_objname(spectrum, "_id");
        catalog::drop_redshift_distance(&mut host.dist_mpc, &mut host.dist_mpc_method);
    }
}

/// REGALADE lists some galaxies twice, so every row near the host's center is read.
async fn add_stellar_mass(
    association: &mut HostGalaxyAssociation,
    config: &HostGalaxyConfig,
    survey: &crate::utils::enums::Survey,
    object_id: &str,
    db: &mongodb::Database,
) {
    let (Some(catalog), Some(best)) = (
        config.stellar_mass_catalog.as_ref(),
        association.best_host.as_ref(),
    ) else {
        return;
    };
    if best.log_mstar.is_some() {
        return;
    }
    let (ra, dec, z) = (best.ra, best.dec, best.z);
    let radius =
        config.host_match_arcsec(best.catalog.as_deref(), config.stellar_mass_match_arcsec);
    let search = crate::conf::CatalogXmatchConfig {
        catalog: catalog.clone(),
        radius: crate::conf::arcsec_to_radians(radius),
        projection: mongodb::bson::doc! { "_id": 1, "ra": 1, "dec": 1, "z": 1, "logM": 1 },
        ..Default::default()
    };
    let rows = match crate::utils::spatial::xmatch(ra, dec, object_id, survey, &[search], db).await
    {
        Ok(mut matches) => matches.remove(catalog).unwrap_or_default(),
        Err(error) => {
            tracing::warn!(object_id, %error, "stellar mass lookup failed");
            return;
        }
    };
    let found = catalog::stellar_mass_row(&rows, ra, dec, radius, z)
        .and_then(|row| crate::utils::spatial::get_opt_f64_from_doc(row, "logM"))
        .map(|m| m + REGALADE_MASS_OFFSET_DEX);
    for host in association
        .best_host
        .iter_mut()
        .chain(association.candidates.first_mut())
    {
        host.log_mstar = found;
        host.log_mstar_method = found.map(|_| catalog.clone());
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::{doc, Bson};

    fn enabled_config() -> HostGalaxyConfig {
        HostGalaxyConfig {
            enabled: true,
            ..Default::default()
        }
    }

    /// M100, a large face-on spiral: a = 222 arcsec.
    fn ngc4321() -> Document {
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
            "DistMpc": 16.8_f64,
        }
    }

    #[tokio::test]
    async fn without_a_legacy_mass_the_host_takes_regalade_at_its_redshift() -> anyhow::Result<()> {
        use crate::utils::enums::Survey;
        use crate::utils::spatial::Coordinates;

        let catalog = "REGALADE_v2";
        let test_db = crate::conf::get_test_db().await;
        let db = test_db
            .client()
            .database(&format!("test_host_mass_{}", uuid::Uuid::new_v4().simple()));
        let collection = db.collection::<Document>(catalog);
        // NGC 4321 at z = 0.00524, listed twice at different distances.
        let (ra, dec) = (185.728_75, 15.822_3);
        let mut rows = vec![
            doc! { "_id": 5_i64, "ra": ra, "dec": dec, "z": 0.021, "logM": 10.1 },
            doc! { "_id": 6_i64, "ra": ra, "dec": dec, "z": 0.0053, "logM": 10.9 },
        ];
        for row in rows.iter_mut() {
            let coordinates = mongodb::bson::to_document(&Coordinates::new(ra, dec))?;
            row.insert("coordinates", coordinates);
        }
        collection.insert_many(rows).await?;
        collection
            .create_index(
                mongodb::IndexModel::builder()
                    .keys(doc! { "coordinates.radec_geojson": "2dsphere" })
                    .build(),
            )
            .await?;
        let nmgy = |mag: f64| 10f64.powf(-0.4 * (mag - 22.5));
        let legacy = doc! {
            "_id": 1_i64, "ra": ra, "dec": dec, "ebv": 0.02,
            "flux_g": nmgy(10.5), "flux_ivar_g": 1.0,
            "flux_r": nmgy(9.9), "flux_ivar_r": 1.0,
        };
        let regalade = HostGalaxyConfig {
            stellar_mass_catalog: Some(catalog.to_string()),
            ..enabled_config()
        };
        let mass = |config: &HostGalaxyConfig, xmatches: HashMap<String, Vec<Document>>| {
            let (config, db) = (config.clone(), &db);
            async move {
                let association = associate_with_photometry(
                    ra + 30.0 / 3600.0,
                    dec,
                    &xmatches,
                    &config,
                    &[],
                    &Survey::Ztf,
                    "ZTF26aaaaaaa",
                    db,
                )
                .await
                .unwrap();
                let best = HostSummary::from(association.best_host.as_ref().unwrap());
                (best.log_mstar, best.log_mstar_method)
            }
        };
        let ned_only = || HashMap::from([(NED.to_string(), vec![ngc4321()])]);
        let off = mass(&enabled_config(), ned_only()).await;
        let on = mass(&regalade, ned_only()).await;
        let with_legacy = mass(
            &regalade,
            HashMap::from([
                (NED.to_string(), vec![ngc4321()]),
                (regalade.ls_dr10_catalog.clone(), vec![legacy]),
            ]),
        )
        .await;
        db.drop().await?;

        assert_eq!(off, (None, None));
        assert_eq!(
            on,
            (
                Some(10.9 + REGALADE_MASS_OFFSET_DEX),
                Some(catalog.to_string())
            ),
            "both duplicates are compared"
        );
        assert_eq!(with_legacy.1.as_deref(), Some("bell2003_gr"));
        Ok(())
    }

    #[tokio::test]
    async fn a_host_with_a_desi_spectrum_takes_its_cigale_sfr_first_and_its_mass_at_high_z(
    ) -> anyhow::Result<()> {
        use crate::utils::enums::Survey;

        let catalog = "DESI_DR1_CIGALE";
        let test_db = crate::conf::get_test_db().await;
        let db = test_db
            .client()
            .database(&format!("test_host_sed_{}", uuid::Uuid::new_v4().simple()));
        let (ra, dec) = (185.728_75, 15.822_3);
        let (fit, flagged_sfr) = (39627848784286649_i64, 39627848784286650_i64);
        db.collection::<Document>(catalog)
            .insert_many([
                doc! {
                    "_id": fit, "logm": 10.6, "logsfr": 0.3,
                    "flag_masspdf": 1.1, "flag_sfrpdf": 1.2,
                },
                doc! {
                    "_id": flagged_sfr, "logm": 10.6, "logsfr": -5.0,
                    "flag_masspdf": 1.1, "flag_sfrpdf": 40.0,
                },
            ])
            .await?;
        let spectrum = |targetid: i64, z: f64| {
            doc! {
                "_id": targetid, "ra": ra, "dec": dec, "z": z,
                "zerr": 0.00001, "zwarn": 0, "spectype": "GALAXY",
            }
        };
        let nmgy = |mag: f64| 10f64.powf(-0.4 * (mag - 22.5));
        let legacy = doc! {
            "_id": 1_i64, "ra": ra, "dec": dec, "ebv": 0.02,
            "flux_g": nmgy(10.5), "flux_ivar_g": 1.0,
            "flux_r": nmgy(9.9), "flux_ivar_r": 1.0,
        };
        let sed = HostGalaxyConfig {
            desi_sed_catalog: Some(catalog.to_string()),
            ..enabled_config()
        };
        let properties =
            |config: &HostGalaxyConfig, z_tech: &str, targetid: i64, z: f64, with_legacy: bool| {
                let mut host = ngc4321();
                host.insert("z_tech", z_tech);
                host.insert("SFR_W4", 2.0);
                let mut xmatches = HashMap::from([
                    (NED.to_string(), vec![host]),
                    (config.desi_catalog.clone(), vec![spectrum(targetid, z)]),
                ]);
                if with_legacy {
                    xmatches.insert(config.ls_dr10_catalog.clone(), vec![legacy.clone()]);
                }
                let (config, db) = (config.clone(), &db);
                async move {
                    let association = associate_with_photometry(
                        ra + 30.0 / 3600.0,
                        dec,
                        &xmatches,
                        &config,
                        &[],
                        &Survey::Ztf,
                        "ZTF26aaaaaaa",
                        db,
                    )
                    .await
                    .unwrap();
                    HostSummary::from(association.best_host.as_ref().unwrap())
                }
            };
        let desi_z = properties(&sed, "PHOT", fit, 0.0054, true).await;
        let no_legacy = properties(&sed, "PHOT", fit, 0.0054, false).await;
        let high_z = properties(&sed, "PHOT", fit, 0.76, true).await;
        let ned_z = properties(&sed, "SPEC", fit, 0.0054, true).await;
        let flagged = properties(&sed, "PHOT", flagged_sfr, 0.0054, true).await;
        let unfitted = properties(&sed, "PHOT", 123, 0.0054, true).await;
        let off = properties(&enabled_config(), "PHOT", fit, 0.0054, true).await;
        db.drop().await?;

        assert_eq!(desi_z.z_source_id.as_deref(), Some("39627848784286649"));
        assert_eq!(
            desi_z.log_mstar_method.as_deref(),
            Some("bell2003_gr"),
            "below z = 0.5 the Legacy mass comes first"
        );
        assert_close!(desi_z.log_sfr.unwrap(), 0.3 + DESI_SED_SFR_OFFSET_DEX);
        assert_eq!(desi_z.log_sfr_method.as_deref(), Some(catalog));
        assert_close!(
            no_legacy.log_mstar.unwrap(),
            10.6 + DESI_SED_MASS_OFFSET_DEX
        );
        assert_eq!(
            no_legacy.log_mstar_method.as_deref(),
            Some(catalog),
            "without a Legacy mass, CIGALE's comes before the catalog masses"
        );
        assert_close!(high_z.z.unwrap(), 0.76);
        assert_eq!(high_z.log_mstar_method.as_deref(), Some(catalog));
        assert_eq!(high_z.log_sfr_method.as_deref(), Some(catalog));
        assert_eq!(ned_z.z_catalog.as_deref(), Some(NED));
        assert_eq!(
            ned_z.log_sfr_method.as_deref(),
            Some(catalog),
            "a spectrum on the center counts when the redshift came from NED"
        );
        for summary in [flagged, unfitted, off] {
            assert_eq!(summary.log_mstar_method.as_deref(), Some("bell2003_gr"));
            assert_eq!(summary.log_sfr_method.as_deref(), Some("NED:SFR_W4"));
        }
        Ok(())
    }

    #[test]
    fn a_ned_host_takes_the_legacy_mass_and_the_ned_lvs_sfr_first() {
        let config = enabled_config();
        let mut host = ngc4321();
        host.insert("Mstar", 7.0e10);
        host.insert("SFR_W4", 2.0);
        host.insert("SFR_hybrid", 3.0);
        let nmgy = |mag: f64| 10f64.powf(-0.4 * (mag - 22.5));
        let mut legacy = doc! {
            "_id": 1_i64, "ra": 185.728_75, "dec": 15.822_3, "ebv": 0.02,
            "flux_g": nmgy(10.5), "flux_ivar_g": 1.0,
            "flux_r": nmgy(9.9), "flux_ivar_r": 1.0,
            "flux_w1": nmgy(9.8), "flux_ivar_w1": 1.0,
            "flux_w3": nmgy(8.9), "flux_ivar_w3": 1.0,
        };
        let derive = |host: &Document, legacy: &Document| {
            let xmatches = HashMap::from([
                (NED.to_string(), vec![host.clone()]),
                (config.ls_dr10_catalog.clone(), vec![legacy.clone()]),
            ]);
            let mut association =
                associate_from_xmatches(185.728_75, 15.822_3 + 30.0 / 3600.0, &xmatches, &config)
                    .unwrap();
            add_derived_properties(&mut association, &xmatches, &config);
            add_ned_stellar_mass(&mut association, &xmatches, &config);
            association
        };

        let association = derive(&host, &legacy);
        let best = HostSummary::from(association.best_host.as_ref().unwrap());
        assert_eq!(best.log_mstar_method.as_deref(), Some("bell2003_gr"));
        assert_close!(best.log_sfr.unwrap(), 3.0_f64.log10());
        assert_eq!(best.log_sfr_method.as_deref(), Some("NED:SFR_hybrid"));
        assert_eq!(association.candidates[0].log_sfr, best.log_sfr);

        legacy.insert("flux_g", -1.0);
        let best = derive(&host, &legacy).best_host.unwrap();
        assert_close!(
            best.log_mstar.unwrap(),
            7.0e10_f64.log10() + NED_LVS_MASS_OFFSET_DEX
        );
        assert_eq!(best.log_mstar_method.as_deref(), Some(NED));

        host.insert("SFR_hybrid", Bson::Null);
        let best = derive(&host, &legacy).best_host.unwrap();
        assert_close!(best.log_sfr.unwrap(), 2.0_f64.log10());
        assert_eq!(best.log_sfr_method.as_deref(), Some("NED:SFR_W4"));

        host.insert("SFR_W4", 0.0);
        let best = derive(&host, &legacy).best_host.unwrap();
        assert_eq!(best.log_sfr_method.as_deref(), Some("cluver2017_w3"));
    }

    #[test]
    fn the_legacy_photometry_gives_a_mass() {
        let config = enabled_config();
        let nmgy = |mag: f64| 10f64.powf(-0.4 * (mag - 22.5));
        let mut legacy = doc! {
            "_id": 1_i64, "ra": 185.728_75, "dec": 15.822_3, "ebv": 0.02,
            "objtype": "SER", "shape_r": 5.0, "shape_e1": 0.0, "shape_e2": 0.0,
            "sersic": 1.0, "z_phot_median": 0.05, "z_phot_std": 0.01,
            "flux_g": nmgy(17.0), "flux_ivar_g": 100.0,
            "flux_r": nmgy(16.4), "flux_ivar_r": 100.0,
        };
        let xmatches = HashMap::from([(config.ls_dr10_catalog.clone(), vec![legacy.clone()])]);
        let mut association =
            associate_from_xmatches(185.728_75, 15.822_3 + 1.0 / 3600.0, &xmatches, &config)
                .unwrap();
        add_derived_properties(&mut association, &xmatches, &config);
        let best = association.best_host.as_ref().unwrap();
        assert!(best.z.is_some(), "the Legacy photo-z is the host redshift");
        assert_eq!(best.log_mstar_method.as_deref(), Some("bell2003_gr"));

        legacy.insert("flux_g", -1.0);
        let xmatches = HashMap::from([(config.ls_dr10_catalog.clone(), vec![legacy])]);
        let mut association =
            associate_from_xmatches(185.728_75, 15.822_3 + 1.0 / 3600.0, &xmatches, &config)
                .unwrap();
        add_derived_properties(&mut association, &xmatches, &config);
        let best = association.best_host.as_ref().unwrap();
        assert_eq!(best.log_mstar, None);
        assert_eq!(best.log_mstar_method, None);
    }

    #[test]
    fn desi_redshift_provenance_reaches_the_alert_summary() {
        let config = enabled_config();
        let mut host = ngc4321();
        host.insert("z_tech", "PHOT");
        let bad = doc! {
            "_id": 123_i64, "ra": 185.72875, "dec": 15.8223,
            "z": 0.91, "zerr": 0.00002, "zwarn": 4, "spectype": "GALAXY"
        };
        let good = doc! {
            "_id": 39627848784286649_i64, "ra": 185.72885, "dec": 15.8223,
            "z": 0.0054, "zerr": 0.00001, "zwarn": 0, "spectype": "GALAXY"
        };
        let rows = HashMap::from([
            (NED.to_string(), vec![host]),
            (config.desi_catalog.clone(), vec![bad, good]),
        ]);
        let association = associate_from_xmatches(185.72875, 15.8223, &rows, &config).unwrap();
        let summary = HostSummary::from(association.best_host.as_ref().unwrap());
        assert_eq!(summary.z, Some(0.0054));
        assert_eq!(summary.z_err, Some(0.00001));
        assert_eq!(summary.z_type.as_deref(), Some("spectroscopic"));
        assert_eq!(
            summary.z_catalog.as_deref(),
            Some(config.desi_catalog.as_str())
        );
        assert_eq!(summary.z_source_id.as_deref(), Some("39627848784286649"));
        assert_eq!(summary.ra, Some(185.72875));
        assert!(summary.posterior.is_some());
    }

    #[test]
    fn an_older_best_host_summary_has_unknown_redshift_provenance() {
        let old = doc! {
            "name": "NGC 4321", "catalog": "NED", "z": 0.0054,
            "sep_arcsec": 0.2, "d_dlr": 0.1
        };
        let summary: HostSummary = mongodb::bson::from_document(old).unwrap();
        assert_eq!(summary.z, Some(0.0054));
        assert_eq!(summary.z_type, None);
        assert_eq!(summary.z_catalog, None);
    }

    #[test]
    fn test_disabled_returns_none() {
        let mut xmatches = HashMap::new();
        xmatches.insert(NED.to_string(), vec![ngc4321()]);
        assert!(associate_from_xmatches(
            185.728_75,
            15.822_3,
            &xmatches,
            &HostGalaxyConfig::default()
        )
        .is_none());
    }

    #[test]
    fn test_end_to_end_from_crossmatch_documents() {
        let mut xmatches = HashMap::new();
        xmatches.insert(NED.to_string(), vec![ngc4321()]);

        let assoc = associate_from_xmatches(
            185.728_75,
            15.822_3 + 30.0 / 3600.0,
            &xmatches,
            &enabled_config(),
        )
        .unwrap();

        let best = assoc.best_host.as_ref().unwrap();
        assert_eq!(best.objname.as_deref(), Some("NGC 4321"));
        assert_eq!(best.catalog.as_deref(), Some(NED));
        assert_close!(best.sep_arcsec, 30.0, epsilon = 0.01);
        assert!(best.d_dlr < 1.0, "d_DLR was {}", best.d_dlr);
        assert!(best.posterior > 0.5);
        assert!(best.sep_kpc.unwrap() > 0.0);
        assert_close!(best.dist_mpc.unwrap(), 16.8);
    }

    #[test]
    fn test_no_matches_yields_empty_association() {
        let assoc =
            associate_from_xmatches(10.0, 20.0, &HashMap::new(), &enabled_config()).unwrap();
        assert!(assoc.best_host.is_none());
        assert_eq!(assoc.n_candidates_searched, 0);
        assert_close!(assoc.p_host_none, 1.0);
    }

    #[test]
    fn test_far_outside_every_galaxy_yields_no_host() {
        let mut xmatches = HashMap::new();
        xmatches.insert(NED.to_string(), vec![ngc4321()]);

        let assoc =
            associate_from_xmatches(185.728_75, 15.822_3 + 1.0, &xmatches, &enabled_config())
                .unwrap();

        assert!(assoc.best_host.is_none());
        assert_eq!(assoc.n_candidates_searched, 1);
        assert_eq!(assoc.n_candidates_after_dlr_cut, 0);
        assert_close!(assoc.p_host_none, 1.0);
    }

    #[test]
    fn test_m31_scale_host_is_found_far_from_centre() {
        let m31 = doc! {
            "_id": "MESSIER 031",
            "ra": 10.684_7,
            "dec": 41.269_1,
            "objtype": "G",
            "z": -0.001_001_f64,
            "Diam": 11_400.0_f64,   // ~3.2 deg major axis
            "Diam_ba": 0.32_f64,
            "Diam_pa": 35.0_f64,
            "DistMpc": 0.79_f64,
        };
        let mut xmatches = HashMap::new();
        xmatches.insert(NED.to_string(), vec![m31]);

        // 0.4 deg north of centre = 1440 arcsec, far past any 100 arcsec circle.
        let assoc = associate_from_xmatches(10.684_7, 41.269_1 + 0.4, &xmatches, &enabled_config())
            .unwrap();

        let best = assoc.best_host.as_ref().unwrap();
        assert_eq!(best.objname.as_deref(), Some("MESSIER 031"));
        assert_close!(best.sep_arcsec, 1440.0, epsilon = 1.0);
        assert!(
            best.d_dlr < 5.0,
            "M31 should still be the host at 0.4 deg, d_DLR was {}",
            best.d_dlr
        );
    }
}
