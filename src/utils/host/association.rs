//! The stored form of a host association: the fields a filter cuts on, at the
//! top level of each candidate rather than nested behind `galaxy`.

use apache_avro_macros::serdavro;
use serde::{Deserialize, Serialize};

use super::associate::AssociationResult;
use super::photometry::HostPhotometry;
use super::rband::RFlux;

const ARCSEC_PER_RADIAN: f64 = 206_264.806_247_096_36;

#[serdavro]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StoredHostCandidate {
    pub objname: Option<String>,
    pub catalog: Option<String>,
    pub objtype: Option<String>,
    /// Whether the size is an isophotal diameter rather than a half-light radius.
    pub size_is_isophotal: bool,
    /// False when the catalogue gave a real position angle. 2MASS diameters carry
    /// a fixed 90 degrees, which makes `d_dlr` directionally meaningless.
    pub orientation_is_nominal: bool,
    /// REX only: band of the S/N and blending cuts, r unless r was not observed.
    pub rex_snr_band: Option<String>,
    #[serde(default)]
    pub r_flux: Option<RFlux>,
    pub ra: f64,
    pub dec: f64,
    /// Angular separation from the transient, arcsec.
    pub sep_arcsec: f64,
    /// Projected separation in kpc, when a distance is available.
    pub sep_kpc: Option<f64>,
    /// Galaxy light radius toward the transient, arcsec.
    pub dlr_arcsec: f64,
    /// Separation in units of `dlr_arcsec`. This is what filters cut on.
    pub d_dlr: f64,
    /// Rank by `d_dlr`, 1 = the galaxy the transient sits deepest inside.
    pub dlr_rank: u32,
    /// Normalised over all candidates considered, not just the stored ones.
    pub posterior: f64,
    pub z: Option<f64>,
    #[serde(default)]
    pub z_err: Option<f64>,
    #[serde(default)]
    pub z_type: Option<String>,
    #[serde(default)]
    pub z_catalog: Option<String>,
    #[serde(default)]
    pub z_source_id: Option<String>,
    /// Adopted distance in Mpc, redshift-independent only when
    /// `dist_mpc_method` says so.
    pub dist_mpc: Option<f64>,
    pub dist_mpc_method: Option<String>,
    /// log10 of the stellar mass in solar masses: a scaling relation on the
    /// Legacy photometry, else the stellar-mass catalog's, else NED-LVS's.
    #[serde(default)]
    pub log_mstar: Option<f64>,
    /// The catalog `log_mstar` came from, or the relation that produced it.
    #[serde(default)]
    pub log_mstar_method: Option<String>,
    /// log10 of the star formation rate in solar masses per year: NED-LVS's,
    /// else one from the Legacy W3 flux.
    #[serde(default)]
    pub log_sfr: Option<f64>,
    #[serde(default)]
    pub log_sfr_method: Option<String>,
    pub a_arcsec: f64,
    pub b_arcsec: f64,
    pub pa_deg: f64,
    #[serde(default)]
    pub photometry: Option<HostPhotometry>,
}

#[serdavro]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, utoipa::ToSchema)]
pub struct HostSummary {
    pub name: Option<String>,
    pub catalog: Option<String>,
    pub z: Option<f64>,
    #[serde(default)]
    pub z_err: Option<f64>,
    #[serde(default)]
    pub z_type: Option<String>,
    #[serde(default)]
    pub z_catalog: Option<String>,
    #[serde(default)]
    pub z_source_id: Option<String>,
    #[serde(default)]
    pub ra: Option<f64>,
    #[serde(default)]
    pub dec: Option<f64>,
    #[serde(default)]
    pub posterior: Option<f64>,
    pub dist_mpc: Option<f64>,
    pub dist_mpc_method: Option<String>,
    #[serde(default)]
    pub log_mstar: Option<f64>,
    #[serde(default)]
    pub log_mstar_method: Option<String>,
    #[serde(default)]
    pub log_sfr: Option<f64>,
    #[serde(default)]
    pub log_sfr_method: Option<String>,
    pub sep_arcsec: f64,
    pub sep_kpc: Option<f64>,
    pub d_dlr: f64,
}

impl From<&StoredHostCandidate> for HostSummary {
    fn from(host: &StoredHostCandidate) -> Self {
        Self {
            name: host.objname.clone(),
            catalog: host.catalog.clone(),
            z: host.z,
            z_err: host.z_err,
            z_type: host.z_type.clone(),
            z_catalog: host.z_catalog.clone(),
            z_source_id: host.z_source_id.clone(),
            ra: Some(host.ra),
            dec: Some(host.dec),
            posterior: Some(host.posterior),
            dist_mpc: host.dist_mpc,
            dist_mpc_method: host.dist_mpc_method.clone(),
            log_mstar: host.log_mstar,
            log_mstar_method: host.log_mstar_method.clone(),
            log_sfr: host.log_sfr,
            log_sfr_method: host.log_sfr_method.clone(),
            sep_arcsec: host.sep_arcsec,
            sep_kpc: host.sep_kpc,
            d_dlr: host.d_dlr,
        }
    }
}

/// Host association for one object, as stored under `aux.host_galaxy`.
#[serdavro]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct HostGalaxyAssociation {
    /// `candidates[0]` when it is more likely than no host, so consumers need not index the array.
    pub best_host: Option<StoredHostCandidate>,
    pub candidates: Vec<StoredHostCandidate>,
    /// Galaxies supplied by the cross-match, before any shape or offset cut.
    pub n_candidates_searched: u32,
    /// Galaxies surviving the d_DLR cut.
    pub n_candidates_after_dlr_cut: u32,
    pub p_host_none: f64,
}

impl HostGalaxyAssociation {
    pub fn from_result(result: &AssociationResult) -> Self {
        let candidates: Vec<StoredHostCandidate> = result
            .candidates
            .iter()
            .map(|c| StoredHostCandidate {
                objname: c.galaxy.objname.clone(),
                catalog: c.galaxy.catalog.clone(),
                objtype: c.galaxy.objtype.clone(),
                size_is_isophotal: c.galaxy.size_is_isophotal,
                orientation_is_nominal: c.galaxy.orientation_is_nominal,
                rex_snr_band: c.galaxy.rex_snr_band.clone(),
                r_flux: c.galaxy.r_flux.clone(),
                ra: c.galaxy.ra,
                dec: c.galaxy.dec,
                sep_arcsec: c.separation_arcsec,
                // theta[rad] * D is the projected separation; Mpc -> kpc is 1000.
                sep_kpc: c
                    .galaxy
                    .dist_mpc
                    .filter(|d| *d > 0.0)
                    .map(|d| c.separation_arcsec / ARCSEC_PER_RADIAN * d * 1000.0),
                dlr_arcsec: c.dlr,
                d_dlr: c.fractional_offset,
                dlr_rank: c.dlr_rank,
                posterior: c.posterior,
                z: c.galaxy.redshift,
                z_err: c.galaxy.redshift_err,
                z_type: c.galaxy.redshift_type.clone(),
                z_catalog: c.galaxy.redshift_catalog.clone(),
                z_source_id: c.galaxy.redshift_source_id.clone(),
                dist_mpc: c.galaxy.dist_mpc,
                dist_mpc_method: c.galaxy.dist_mpc_method.clone(),
                log_mstar: None,
                log_mstar_method: None,
                log_sfr: None,
                log_sfr_method: None,
                a_arcsec: c.galaxy.a_arcsec,
                b_arcsec: c.galaxy.b_arcsec,
                pa_deg: c.galaxy.pa_deg,
                photometry: None,
            })
            .collect();

        Self {
            // `candidates` is already sorted by descending posterior.
            best_host: candidates.first().filter(|_| result.best_accepted).cloned(),
            n_candidates_searched: result.n_considered as u32,
            n_candidates_after_dlr_cut: result.n_passed_dlr as u32,
            p_host_none: result.p_none,
            candidates,
        }
    }

    pub fn empty() -> Self {
        Self {
            best_host: None,
            candidates: Vec::new(),
            n_candidates_searched: 0,
            n_candidates_after_dlr_cut: 0,
            p_host_none: 1.0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::associate::{associate_host, AssociationConfig};
    use super::super::types::{GalaxyCandidate, Transient};
    use super::*;

    fn galaxy(dec_offset_arcsec: f64, dist_mpc: Option<f64>) -> GalaxyCandidate {
        GalaxyCandidate {
            ra: 180.0,
            dec: 45.0 + dec_offset_arcsec / 3600.0,
            a_arcsec: 20.0,
            b_arcsec: 10.0,
            pa_deg: 0.0,
            redshift: Some(0.004),
            redshift_err: Some(0.000_1),
            redshift_type: None,
            redshift_catalog: None,
            redshift_source_id: None,
            dist_mpc,
            dist_mpc_method: dist_mpc.map(|_| "zIndependent".to_string()),
            mag: None,
            mag_err: None,
            objtype: Some("G".to_string()),
            objname: Some("test-galaxy".to_string()),
            catalog: Some("NED".to_string()),
            size_is_isophotal: true,
            diam_survey: None,
            orientation_is_nominal: false,
            rex_snr_band: None,
            r_flux: None,
        }
    }

    #[test]
    fn test_flattens_and_picks_best_host() {
        let transient = Transient::new(180.0, 45.0);
        let result = associate_host(
            &transient,
            &[galaxy(5.0, None), galaxy(15.0, None)],
            &AssociationConfig::default(),
        )
        .unwrap();

        let stored = HostGalaxyAssociation::from_result(&result);

        assert_eq!(stored.candidates.len(), 2);
        assert_eq!(stored.n_candidates_searched, 2);
        assert_eq!(stored.n_candidates_after_dlr_cut, 2);
        let best = stored.best_host.as_ref().unwrap();
        assert_eq!(best, &stored.candidates[0]);
        assert!(best.posterior >= stored.candidates[1].posterior);
        assert_eq!(best.dlr_rank, 1);
        assert_eq!(best.catalog.as_deref(), Some("NED"));
    }

    #[test]
    fn test_sep_kpc_computed_only_with_a_distance() {
        let transient = Transient::new(180.0, 45.0);

        let without = HostGalaxyAssociation::from_result(
            &associate_host(
                &transient,
                &[galaxy(5.0, None)],
                &AssociationConfig::default(),
            )
            .unwrap(),
        );
        assert!(without.best_host.unwrap().sep_kpc.is_none());

        let with = HostGalaxyAssociation::from_result(
            &associate_host(
                &transient,
                &[galaxy(5.0, Some(16.8))],
                &AssociationConfig::default(),
            )
            .unwrap(),
        );
        let best = with.best_host.unwrap();
        assert_close!(
            best.sep_kpc.unwrap(),
            5.0 / ARCSEC_PER_RADIAN * 16.8 * 1000.0,
            epsilon = 1e-9
        );
        assert!(best.sep_kpc.unwrap() < 1.0);
        assert_eq!(best.dist_mpc_method.as_deref(), Some("zIndependent"));
    }

    #[test]
    fn test_empty_association_is_well_formed() {
        let empty = HostGalaxyAssociation::empty();
        assert!(empty.best_host.is_none());
        assert!(empty.candidates.is_empty());
        assert_close!(empty.p_host_none, 1.0);
    }

    #[test]
    fn test_bson_round_trip() {
        let transient = Transient::new(180.0, 45.0);
        let stored = HostGalaxyAssociation::from_result(
            &associate_host(
                &transient,
                &[galaxy(5.0, Some(16.8)), galaxy(15.0, None)],
                &AssociationConfig::default(),
            )
            .unwrap(),
        );

        let bson = mongodb::bson::to_bson(&stored).unwrap();
        let back: HostGalaxyAssociation = mongodb::bson::from_bson(bson).unwrap();
        assert_eq!(back, stored);

        let empty = HostGalaxyAssociation::empty();
        let bson = mongodb::bson::to_bson(&empty).unwrap();
        let back: HostGalaxyAssociation = mongodb::bson::from_bson(bson).unwrap();
        assert_eq!(back, empty);
    }

    #[test]
    fn test_no_surviving_candidates_reports_p_none_one() {
        let transient = Transient::new(180.0, 45.0);
        // 500 arcsec from a 20 arcsec galaxy: far beyond the cutoff.
        let result = associate_host(
            &transient,
            &[galaxy(500.0, None)],
            &AssociationConfig::default(),
        )
        .unwrap();

        let stored = HostGalaxyAssociation::from_result(&result);
        assert!(stored.best_host.is_none());
        assert_eq!(stored.n_candidates_searched, 1);
        assert_eq!(stored.n_candidates_after_dlr_cut, 0);
        assert_close!(stored.p_host_none, 1.0);
    }
}
