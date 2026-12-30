use crate::alert::{LsstCandidate, SsSource};
use crate::conf::AppConfig;
use crate::enrichment::{
    babamul::{Babamul, BabamulLsstAlert},
    decam::{add_decam_match, DecamMatch},
    fetch_alerts,
    known::KnownObjects,
    ztf::{ztf_detections, ztf_nondetections},
    EnrichmentWorker, EnrichmentWorkerError, ZtfMatch,
};
use crate::gcn::{ActiveGwLocalizations, GcnCollections, GwMatch};
use crate::utils::db::mongify;
use crate::utils::enums::Survey;
use crate::utils::host::{HostGalaxyAssociation, HostSummary};
use crate::utils::identify::{IdentifyConfig, OrbitEntry};
use crate::utils::lightcurves::{
    analyze_photometry, is_stationary, moves_within_night, prepare_photometry, signed_snr,
    summarise_detections, ActivityMetrics, Band, DetectionHistory, EpisodeHistory,
    MultisurveyDetectionHistory, PerBandProperties, PhotometryMag, EPISODE_GAP_DAYS,
    STATIONARY_MIN_FORCED_SNR,
};
use crate::utils::linking::Detection;
use crate::utils::sso_geometry::{geometry_at, RUBIN};
use crate::utils::variability::PerBandVariability;
use apache_avro_derive::AvroSchema;
use apache_avro_macros::serdavro;
use mongodb::bson::{doc, Document};
use mongodb::options::{UpdateOneModel, WriteModel};
use std::collections::HashMap;
use std::sync::OnceLock;
use tracing::{error, instrument, warn};

use crate::utils::moc::{is_in_moc, moc_from_fits_bytes, HpxMoc};

pub const IS_STELLAR_DISTANCE_THRESH_ARCSEC: f64 = 1.0;
pub const IS_NEAR_BRIGHTSTAR_DISTANCE_THRESH_ARCSEC: f64 = 20.0;
pub const IS_NEAR_BRIGHTSTAR_MAG_THRESH: f64 = 15.0;
pub const IS_HOSTED_SCORE_THRESH: f64 = 0.5;
const MOC_FOOTPRINT_PATH: &str = "./data/ls_footprint_moc.fits";
const SSO_MATCH_RADIUS_ARCSEC: f64 = 5.0;
const COMET_MATCH_RADIUS_ARCSEC: f64 = 15.0;

// Lazy-loaded footprint MOC
static FOOTPRINT_MOC: OnceLock<HpxMoc> = OnceLock::new();

fn load_footprint_moc() -> HpxMoc {
    let bytes = std::fs::read(MOC_FOOTPRINT_PATH).expect("Failed to read footprint MOC file");
    moc_from_fits_bytes(&bytes).expect("Failed to parse footprint MOC")
}

pub fn is_in_footprint(ra_deg: f64, dec_deg: f64) -> bool {
    let moc = FOOTPRINT_MOC.get_or_init(load_footprint_moc);
    is_in_moc(moc, ra_deg, dec_deg)
}

#[serdavro]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct LsstPhotometry {
    pub jd: f64,
    pub magpsf: Option<f32>,
    pub sigmapsf: Option<f32>,
    pub diffmaglim: f32,
    #[serde(rename = "psfFlux")]
    pub flux: Option<f64>, // in nJy
    #[serde(rename = "psfFluxErr")]
    pub flux_err: f64, // in nJy
    pub band: Band,
    pub ra: Option<f64>,
    pub dec: Option<f64>,
    pub snr_psf: Option<f64>,
}

impl LsstPhotometry {
    pub fn to_photometry_mag(&self, min_snr: Option<f64>) -> Option<PhotometryMag> {
        match (self.snr_psf, self.magpsf, self.sigmapsf) {
            (Some(snr), Some(mag), Some(sig)) => match min_snr {
                Some(thresh) if snr.abs() < thresh => None,
                _ => Some(PhotometryMag {
                    time: self.jd,
                    mag,
                    mag_err: sig,
                    band: self.band.clone(),
                }),
            },
            _ => None,
        }
    }

    pub fn to_positive_mag(&self) -> Option<PhotometryMag> {
        if self.flux.is_some_and(|f| f < 0.0) {
            return None;
        }
        self.to_photometry_mag(None)
    }
}

pub fn lsst_detections(
    prv_candidates: &[LsstPhotometry],
) -> impl Iterator<Item = (f64, Survey, &Band)> {
    prv_candidates
        .iter()
        .filter(|p| p.flux.is_some_and(|f| f >= 0.0))
        .map(|p| (p.jd, Survey::Lsst, &p.band))
}

pub fn lsst_nondetections(
    fp_hists: &[LsstPhotometry],
) -> impl Iterator<Item = (f64, f32, Survey, &Band)> {
    fp_hists
        .iter()
        .filter(|p| p.magpsf.is_none() && p.flux.is_some())
        .map(|p| (p.jd, p.diffmaglim, Survey::Lsst, &p.band))
}

pub fn create_lsst_alert_pipeline() -> Vec<Document> {
    vec![
        doc! {
            "$match": {
                "_id": {"$in": []}
            }
        },
        doc! {
            "$lookup": {
                "from": "LSST_alerts_aux",
                "localField": "objectId",
                "foreignField": "_id",
                "as": "aux"
            }
        },
        doc! {
            "$unwind": {
                "path": "$aux",
                "preserveNullAndEmptyArrays": false
            }
        },
        doc! {
            "$lookup": {
                "from": "ZTF_alerts_aux",
                "localField": "aux.aliases.ZTF.0",
                "foreignField": "_id",
                "as": "ztf_aux"
            }
        },
        doc! {
            "$project": {
                "objectId": 1,
                "ssObjectId": 1,
                "ss_source": 1,
                "candidate": 1,
                "prv_candidates": "$aux.prv_candidates",
                "cosmic_ray_jds": {
                    "$map": {
                        "input": {
                            "$filter": {
                                "input": { "$ifNull": [ "$aux.prv_candidates", [] ] },
                                "as": "p",
                                "cond": { "$eq": [ "$$p.pixelFlags_cr", true ] }
                            }
                        },
                        "as": "p",
                        "in": "$$p.jd"
                    }
                },
                "fp_hists": "$aux.fp_hists",
                "cross_matches": "$aux.cross_matches",
                "host_galaxy": "$aux.host_galaxy",
                "survey_matches": {
                    "ztf": {
                        "$cond": {
                            "if": { "$gt": [ { "$size": "$ztf_aux" }, 0 ] },
                            "then": {
                                "objectId": { "$arrayElemAt": [ "$ztf_aux._id", 0 ] },
                                "prv_candidates": { "$arrayElemAt": [ "$ztf_aux.prv_candidates", 0 ] },
                                "prv_nondetections": { "$arrayElemAt": [ "$ztf_aux.prv_nondetections", 0 ] },
                                "fp_hists": { "$arrayElemAt": [ "$ztf_aux.fp_hists", 0 ] },
                                "ra": { "$add": [
                                    { "$arrayElemAt": [{ "$arrayElemAt": [ "$ztf_aux.coordinates.radec_geojson.coordinates", 0 ] }, 0]},
                                    180
                                ]},
                                "dec": { "$arrayElemAt": [{ "$arrayElemAt": [ "$ztf_aux.coordinates.radec_geojson.coordinates", 0 ] }, 1]},
                            },
                            "else": null
                        }
                    }
                }
            }
        },
    ]
}

#[derive(serde::Deserialize, serde::Serialize, Debug, Clone, AvroSchema)]
pub struct LsstSurveyMatches {
    pub ztf: Option<ZtfMatch>,
}

#[serdavro]
#[derive(serde::Deserialize, serde::Serialize, Debug, Clone)]
pub struct LsstMatch {
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub ra: f64,
    pub dec: f64,
    pub prv_candidates: Vec<LsstPhotometry>,
    pub fp_hists: Vec<LsstPhotometry>,
}

/// LSST alert structure used to deserialize alerts
/// from the database, used by the enrichment worker
/// to compute features and ML scores
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct LsstAlertForEnrichment {
    #[serde(rename = "_id")]
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    #[serde(rename = "ssObjectId")]
    pub ss_object_id: Option<String>,
    pub ss_source: Option<SsSource>,
    pub candidate: LsstCandidate,
    pub prv_candidates: Vec<LsstPhotometry>,
    #[serde(default)]
    pub cosmic_ray_jds: Vec<f64>,
    pub fp_hists: Vec<LsstPhotometry>,
    pub cross_matches: Option<HashMap<String, Vec<serde_json::Value>>>,
    #[serde(default)]
    pub host_galaxy: Option<HostGalaxyAssociation>,
    pub survey_matches: Option<LsstSurveyMatches>,
    #[serde(default)]
    pub decam_match: Option<DecamMatch>,
}

/// Solar system association for a single LSST detection, mirroring the ZTF block so
/// a filter reads identically on both surveys.
///
/// Filled from Rubin's `ssSource` when Rubin made the association. Otherwise BOOM
/// matches the detection to the MPC orbits, and leaves the predicted magnitude and
/// sky motion empty.
#[derive(
    Debug, Clone, Default, serde::Deserialize, serde::Serialize, AvroSchema, utoipa::ToSchema,
)]
#[serde(default)]
pub struct LsstSsoAssociation {
    /// Whether Rubin, or else BOOM, associated this detection with a solar system object.
    pub is_sso: bool,
    /// MPC designation of the associated object.
    pub designation: Option<String>,
    /// Observed versus predicted angular separation (`ssSource.ephOffset`). The LSST
    /// analogue of ZTF's `ssdistnr`, and worth monitoring in aggregate: a drifting
    /// distribution means the upstream orbits are going stale.
    pub separation_arcsec: Option<f32>,
    /// Predicted V-band magnitude from the orbit's H/G (`ssSource.ephVmag`).
    /// Against the measured magnitude this gives an activity indicator directly.
    pub predicted_mag: Option<f32>,
    /// Predicted total on-sky rate of motion (`ssSource.ephRate`). Needed to tell
    /// genuine extension from trailing, which inflates every morphology metric in
    /// proportion to how fast the object moves.
    pub sky_motion: Option<f32>,
    /// Sun-object-observer angle (`ssSource.phaseAngle`), which sets how much of the
    /// brightness is geometry rather than activity. Degrees.
    pub phase_angle: Option<f32>,
    /// Sun-to-object distance (`ssSource.helioRange`), au.
    pub helio_dist: Option<f32>,
    /// Observer-to-object distance (`ssSource.topoRange`), au. With `helio_dist`
    /// and `phase_angle` this is the geometry needed to reduce an apparent
    /// magnitude to an absolute one.
    pub topo_dist: Option<f32>,
    /// Who made the association.
    pub source: Option<String>,
}

impl LsstSsoAssociation {
    /// Build from Rubin's own association. `ss_object_id` decides `is_sso` so this
    /// agrees with `rock`; `ss_source` may be absent even when it is set.
    pub fn from_rubin(ss_object_id: Option<&str>, ss_source: Option<&SsSource>) -> Self {
        // Gated on ss_object_id so is_sso agrees with `rock`, and so a stray
        // ss_source can never populate an ephemeris under is_sso: false.
        let Some(_) = ss_object_id else {
            return LsstSsoAssociation::default();
        };
        LsstSsoAssociation {
            is_sso: true,
            designation: ss_source.and_then(|s| s.designation.clone()),
            separation_arcsec: ss_source.and_then(|s| s.eph_offset),
            predicted_mag: ss_source.and_then(|s| s.eph_vmag),
            sky_motion: ss_source.and_then(|s| s.eph_rate),
            phase_angle: ss_source.and_then(|s| s.phase_angle),
            helio_dist: ss_source.and_then(|s| s.helio_range),
            topo_dist: ss_source.and_then(|s| s.topo_range),
            source: Some("rubin".to_string()),
        }
    }

    fn from_known(orbit: &OrbitEntry, separation_arcsec: f64, jd: f64) -> Self {
        let geometry = geometry_at(&orbit.elements, jd, &RUBIN);
        LsstSsoAssociation {
            is_sso: true,
            designation: Some(orbit.designation.clone()),
            separation_arcsec: Some(separation_arcsec as f32),
            phase_angle: Some(geometry.phase_angle as f32),
            helio_dist: Some(geometry.helio_dist as f32),
            topo_dist: Some(geometry.topo_dist as f32),
            source: Some("boom".to_string()),
            ..LsstSsoAssociation::default()
        }
    }
}

fn lsst_identify_config() -> IdentifyConfig {
    IdentifyConfig {
        site: RUBIN,
        match_radius_arcsec: SSO_MATCH_RADIUS_ARCSEC,
        comet_match_radius_arcsec: Some(COMET_MATCH_RADIUS_ARCSEC),
        ..IdentifyConfig::default()
    }
}

fn lsst_known_associations(
    known: &KnownObjects,
    alerts: &[LsstAlertForEnrichment],
    cfg: &IdentifyConfig,
) -> HashMap<i64, LsstSsoAssociation> {
    let detections: Vec<Detection> = alerts
        .iter()
        .filter(|alert| alert.ss_object_id.is_none())
        .map(|alert| Detection {
            id: alert.candid,
            jd: alert.candidate.jd,
            ra: alert.candidate.dia_source.ra,
            dec: alert.candidate.dia_source.dec,
            mag: None,
            mag_err: None,
            band: None,
            site: Some(RUBIN),
        })
        .collect();
    if detections.is_empty() {
        return HashMap::new();
    }
    let jds: HashMap<i64, f64> = detections.iter().map(|d| (d.id, d.jd)).collect();
    known
        .closest(&detections, cfg)
        .into_iter()
        .map(|(id, (idx, separation))| {
            let sso = LsstSsoAssociation::from_known(&known.orbits[idx], separation, jds[&id]);
            (id, sso)
        })
        .collect()
}

/// LSST alert properties computed during enrichment and inserted back into the alert document
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize, AvroSchema, utoipa::ToSchema)]
pub struct LsstAlertProperties {
    /// Deprecated alias for `sso.is_sso`, kept so existing filters keep working.
    pub rock: bool,
    /// Detections at this position span more than 0.01 day (about 15 minutes).
    pub stationary: bool,
    /// An LSPSC point source (score > 0.5) within 1". `None` outside the LSPSC footprint.
    pub star: Option<bool>,
    /// Within 20" of an LSPSC point source brighter than 15 mag. `None` outside the LSPSC
    /// footprint.
    pub near_brightstar: Option<bool>,
    /// Absent means never evaluated for a host, not evaluated and hostless.
    #[serde(default)]
    pub hosted: Option<bool>,
    /// Copy of `host_galaxy.best_host`, so alert searches can cut on it without reading aux.
    #[serde(default)]
    #[avro(default = "null")]
    pub best_host: Option<HostSummary>,
    pub photstats: PerBandProperties,
    pub multisurvey_photstats: PerBandProperties,
    /// `None` on alerts enriched before this existed: never evaluated, which is not
    /// the same as evaluated and found not to be a solar system object.
    #[serde(default)]
    pub sso: Option<LsstSsoAssociation>,
    /// `None` on alerts enriched before this existed.
    #[serde(default)]
    pub activity: Option<ActivityMetrics>,
    /// Per-object detection-history summary for history-aware filters.
    /// `None` on alerts enriched before this field existed.
    #[serde(default)]
    pub detection_history: Option<DetectionHistory>,
    #[serde(default)]
    pub multisurvey_detection_history: Option<MultisurveyDetectionHistory>,
    /// Detection episodes, for finding sources that outburst more than once.
    /// `None` on alerts enriched before this field existed.
    pub episode_history: Option<EpisodeHistory>,
    #[serde(default)]
    pub variability: Option<PerBandVariability>,
    /// Significant GW events whose skymap holds the alert; see [`crate::gcn::matching`].
    #[serde(default)]
    #[avro(default = "[]")]
    pub gw_matches: Vec<GwMatch>,
}

pub struct LsstEnrichmentWorker {
    input_queue: String,
    output_queue: String,
    client: mongodb::Client,
    db: mongodb::Database,
    alert_collection: mongodb::Collection<Document>,
    alert_pipeline: Vec<Document>,
    babamul: Option<Babamul>,
    gw_localizations: ActiveGwLocalizations,
}

#[async_trait::async_trait]
impl EnrichmentWorker for LsstEnrichmentWorker {
    #[instrument(err)]
    async fn new(
        config_path: &str,
        _shared_models: Option<std::sync::Arc<crate::enrichment::models::SharedModels>>,
    ) -> Result<Self, EnrichmentWorkerError> {
        let config = AppConfig::from_path(config_path)?;
        let db = config.build_db().await?;
        let client = db.client().clone();
        let alert_collection = db.collection("LSST_alerts");

        let input_queue = "LSST_alerts_enrichment_queue".to_string();
        let output_queue = "LSST_alerts_filter_queue".to_string();

        // Detect if Babamul is enabled from the config
        let babamul_enabled = config.babamul.enabled;
        // If enabled, we need to ensure we have LSPSC cross-matches configured
        // and that the catalog exists in the database
        if babamul_enabled {
            // Require LSST cross-match config to include LSPSC
            let Some(lsst_crossmatch_config) = config.crossmatch.get(&Survey::Lsst) else {
                return Err(EnrichmentWorkerError::ConfigurationError(
                    "Babamul is enabled but no LSST cross-match configuration is present"
                        .to_string(),
                ));
            };
            let lspsc_found = lsst_crossmatch_config
                .iter()
                .any(|xmatch_config| xmatch_config.catalog == "LSPSC");
            if !lspsc_found {
                return Err(EnrichmentWorkerError::ConfigurationError(
                    "Babamul is enabled but LSPSC cross-match is not configured for LSST alerts"
                        .to_string(),
                ));
            }
            // Also require the LSPSC catalog collection to exist in the database
            let collections = db.list_collection_names().await?;
            if !collections.contains(&"LSPSC".to_string()) {
                return Err(EnrichmentWorkerError::ConfigurationError(
                    "Babamul is enabled but the LSPSC catalog does not exist in the database"
                        .to_string(),
                ));
            }
        }
        let babamul: Option<Babamul> = if babamul_enabled {
            Some(Babamul::new(&config))
        } else {
            None
        };
        let gw_localizations = ActiveGwLocalizations::new(GcnCollections::new(&db));

        Ok(LsstEnrichmentWorker {
            input_queue,
            output_queue,
            client,
            db,
            alert_collection,
            alert_pipeline: add_decam_match(create_lsst_alert_pipeline()),
            babamul,
            gw_localizations,
        })
    }

    fn survey() -> Survey {
        Survey::Lsst
    }

    fn disable_babamul(&mut self) {
        self.babamul = None;
    }

    fn input_queue_name(&self) -> String {
        self.input_queue.clone()
    }

    fn output_queue_name(&self) -> String {
        self.output_queue.clone()
    }

    #[instrument(skip_all, err)]
    async fn process_alerts(
        &mut self,
        candids: &[i64],
    ) -> Result<Vec<String>, EnrichmentWorkerError> {
        let alerts: Vec<LsstAlertForEnrichment> =
            fetch_alerts(&candids, &self.alert_pipeline, &self.alert_collection).await?;

        if alerts.len() != candids.len() {
            warn!(
                "only {} alerts fetched from {} candids",
                alerts.len(),
                candids.len()
            );
        }

        if alerts.is_empty() {
            return Ok(vec![]);
        }

        let now = flare::Time::now().to_jd();
        self.gw_localizations.refresh_if_stale().await;

        let mut associations = HashMap::new();
        if let Some(jd) = alerts
            .iter()
            .find(|alert| alert.ss_object_id.is_none())
            .map(|alert| alert.candidate.jd)
        {
            if let Some(known) = KnownObjects::shared(&self.db, jd).await {
                associations = lsst_known_associations(&known, &alerts, &lsst_identify_config());
            }
        }

        // we keep it very simple for now, let's run on 1 alert at a time
        // we will move to batch processing later
        let mut updates = Vec::new();
        let mut processed_alerts = Vec::new();
        let mut enriched_alerts: Vec<(
            BabamulLsstAlert,
            std::collections::HashMap<String, Vec<serde_json::Value>>,
        )> = Vec::new();
        for alert in alerts {
            let candid = alert.candid;

            // Compute numerical and boolean features from lightcurve and candidate analysis
            let mut properties = self
                .get_alert_properties(&alert, associations.remove(&candid))
                .await?;
            properties.gw_matches = self.gw_localizations.matches(
                alert.candidate.dia_source.ra,
                alert.candidate.dia_source.dec,
                alert.candidate.jd,
            );

            let update_alert_document = doc! {
                "$set": {
                    "properties": mongify(&properties),
                    "updated_at": now,
                }
            };

            let update = WriteModel::UpdateOne(
                UpdateOneModel::builder()
                    .namespace(self.alert_collection.namespace())
                    .filter(doc! {"_id": candid})
                    .update(update_alert_document)
                    .build(),
            );

            updates.push(update);
            processed_alerts.push(format!("{}", candid));

            // If Babamul is enabled, add the enriched alert to the batch
            if self.babamul.is_some() {
                let (enriched_alert, cross_matches) =
                    BabamulLsstAlert::from_alert_and_properties(alert, properties);
                enriched_alerts.push((enriched_alert, cross_matches));
            }
        }

        let _ = self.client.bulk_write(updates).await?.modified_count;

        // Send to Babamul for batch processing
        match self.babamul.as_ref() {
            Some(babamul) => {
                if let Err(e) = babamul.process_lsst_alerts(enriched_alerts).await {
                    error!("Failed to process enriched alerts in Babamul: {}", e);
                }
            }
            None => {}
        }

        Ok(processed_alerts)
    }
}

impl LsstEnrichmentWorker {
    pub async fn get_alert_properties(
        &self,
        alert: &LsstAlertForEnrichment,
        known: Option<LsstSsoAssociation>,
    ) -> Result<LsstAlertProperties, EnrichmentWorkerError> {
        Ok(lsst_alert_properties(alert, known))
    }
}

pub fn lsst_alert_properties(
    alert: &LsstAlertForEnrichment,
    known: Option<LsstSsoAssociation>,
) -> LsstAlertProperties {
    let sso = if alert.ss_object_id.is_some() {
        LsstSsoAssociation::from_rubin(alert.ss_object_id.as_deref(), alert.ss_source.as_ref())
    } else {
        known.unwrap_or_default()
    };
    let activity = ActivityMetrics::from_fluxes(
        alert.candidate.dia_source.psf_flux,
        alert.candidate.dia_source.ap_flux,
    );

    // Determine if this is a star based on LSPSC cross-matches
    let mut is_star = Some(false);
    let mut is_near_brightstar = Some(false);

    let empty_vec = vec![];
    let lspsc_matches = alert
        .cross_matches
        .as_ref()
        .and_then(|xmatches| xmatches.get("LSPSC"))
        .unwrap_or(&empty_vec);
    if lspsc_matches.is_empty() {
        if !is_in_footprint(
            alert.candidate.dia_source.ra,
            alert.candidate.dia_source.dec,
        ) {
            is_star = None;
            is_near_brightstar = None;
        }
    } else {
        // Check each LSPSC match for a nearby stellar-like object
        // and for bright stars within a larger radius
        for m in lspsc_matches {
            let distance = match m.get("distance_arcsec").and_then(|v| v.as_f64()) {
                Some(d) => d,
                None => continue,
            };
            let score = match m.get("score").and_then(|v| v.as_f64()) {
                Some(s) => s,
                None => continue,
            };
            if distance <= IS_STELLAR_DISTANCE_THRESH_ARCSEC && score > IS_HOSTED_SCORE_THRESH {
                is_star = Some(true);
            }
            let mag_white = match m.get("mag_white").and_then(|v| v.as_f64()) {
                Some(m) => m,
                None => continue,
            };
            if distance <= IS_NEAR_BRIGHTSTAR_DISTANCE_THRESH_ARCSEC
                && score > IS_HOSTED_SCORE_THRESH
                && mag_white <= IS_NEAR_BRIGHTSTAR_MAG_THRESH
            {
                is_near_brightstar = Some(true);
            }

            // if the 2 properties we are evaluating are true, we can stop checking
            if is_star == Some(true) && is_near_brightstar == Some(true) {
                break;
            }
        }
    }

    let prv_candidates: Vec<PhotometryMag> = alert
        .prv_candidates
        .iter()
        .filter(|p| p.jd <= alert.candidate.jd)
        .filter_map(|p| p.to_positive_mag())
        .collect();
    let fp_hists: Vec<PhotometryMag> = alert
        .fp_hists
        .iter()
        .filter(|p| p.jd <= alert.candidate.jd)
        .filter_map(|p| p.to_positive_mag())
        .collect();

    // lightcurve is prv_candidates + fp_hists, no need for parse_photometry here
    let mut lightcurve = [prv_candidates, fp_hists].concat();

    prepare_photometry(&mut lightcurve);
    let (photstats, _, _) = analyze_photometry(&lightcurve);
    let times = || {
        alert
            .prv_candidates
            .iter()
            .filter(|p| p.jd <= alert.candidate.jd)
            .filter_map(|p| p.to_photometry_mag(None))
            .chain(
                alert
                    .fp_hists
                    .iter()
                    .filter(|p| p.jd <= alert.candidate.jd)
                    .filter_map(|p| p.to_photometry_mag(Some(STATIONARY_MIN_FORCED_SNR))),
            )
            .map(|p| p.time)
    };
    let positions: Vec<(f64, f64, f64)> = alert
        .prv_candidates
        .iter()
        .filter(|p| p.jd <= alert.candidate.jd && !alert.cosmic_ray_jds.contains(&p.jd))
        .filter_map(|p| Some((p.jd, p.ra?, p.dec?)))
        .collect();
    let stationary = is_stationary(times())
        && !moves_within_night(times(), &positions, RUBIN.astrometric_sigma_arcsec);

    // Compute multisurvey photstats (including ZTF if available, other surveys can be added later)
    let mut has_matches = false;
    if let Some(survey_matches) = &alert.survey_matches {
        if let Some(ztf_match) = &survey_matches.ztf {
            let ztf_prv_candidates: Vec<PhotometryMag> = ztf_match
                .prv_candidates
                .iter()
                .filter(|p| p.jd <= alert.candidate.jd)
                .filter_map(|p| p.to_positive_mag())
                .collect();
            let ztf_fp_hists: Vec<PhotometryMag> = ztf_match
                .fp_hists
                .iter()
                .filter(|p| p.jd <= alert.candidate.jd)
                .filter_map(|p| p.to_positive_mag())
                .collect();
            lightcurve.extend([ztf_prv_candidates, ztf_fp_hists].concat());
            prepare_photometry(&mut lightcurve);
            has_matches = true;
        }
    }
    let multisurvey_photstats = if has_matches {
        analyze_photometry(&lightcurve).0
    } else {
        photstats.clone()
    };
    let decam_lightcurve = alert
        .decam_match
        .as_ref()
        .map(|m| m.lightcurve(alert.candidate.jd))
        .unwrap_or_default();
    let multisurvey_photstats = if decam_lightcurve.is_empty() {
        multisurvey_photstats
    } else {
        let mut with_decam = [lightcurve, decam_lightcurve].concat();
        prepare_photometry(&mut with_decam);
        analyze_photometry(&with_decam).0
    };

    // Per-object detection history for history-aware filters (positive/negative
    // by psfFlux sign; LSST difference psfFlux is signed natively).
    let (mut detection_history, episode_history) = summarise_detections(
        alert
            .prv_candidates
            .iter()
            .map(|p| (p.jd, p.flux.filter(|f| !f.is_nan()).map(|f| f < 0.0))),
        // magpsf is set only above SNT, so it marks a forced detection.
        alert
            .fp_hists
            .iter()
            .filter(|p| p.magpsf.is_some())
            .map(|p| (p.jd, signed_snr(p.snr_psf, p.flux))),
        alert.candidate.jd,
        EPISODE_GAP_DAYS,
    );
    detection_history.add_nondetections(
        lsst_nondetections(&alert.fp_hists).map(|(jd, maglim, ..)| (jd, maglim)),
        alert.candidate.jd,
    );

    let ztf_match = alert.survey_matches.as_ref().and_then(|m| m.ztf.as_ref());
    let multisurvey_detection_history = MultisurveyDetectionHistory::from_points(
        lsst_detections(&alert.prv_candidates)
            .chain(
                ztf_match
                    .into_iter()
                    .flat_map(|m| ztf_detections(&m.prv_candidates)),
            )
            .chain(alert.decam_match.iter().flat_map(|m| m.detections())),
        lsst_nondetections(&alert.fp_hists)
            .chain(
                ztf_match
                    .into_iter()
                    .flat_map(|m| ztf_nondetections(&m.prv_nondetections, &m.fp_hists)),
            )
            .chain(alert.decam_match.iter().flat_map(|m| m.nondetections())),
        alert.candidate.jd,
    );

    let variability = PerBandVariability::from_points(
        alert
            .fp_hists
            .iter()
            .filter(|p| p.jd <= alert.candidate.jd)
            .filter_map(|p| Some((p.jd, p.flux?, p.flux_err, p.band.clone()))),
    );

    LsstAlertProperties {
        rock: sso.is_sso,
        hosted: alert.host_galaxy.as_ref().map(|h| h.best_host.is_some()),
        best_host: alert
            .host_galaxy
            .as_ref()
            .and_then(|h| h.best_host.as_ref())
            .map(HostSummary::from),
        sso: Some(sso),
        activity: Some(activity),
        star: is_star,
        near_brightstar: is_near_brightstar,
        stationary,
        photstats,
        multisurvey_photstats,
        detection_history: Some(detection_history),
        multisurvey_detection_history: Some(multisurvey_detection_history),
        episode_history: Some(episode_history),
        variability: Some(variability),
        gw_matches: Vec::new(),
    }
}

#[cfg(test)]
mod sso_tests {
    use super::*;

    #[test]
    fn test_rubin_ephemeris_is_surfaced() {
        let mut ss = SsSource::default();
        ss.designation = Some("2026 XX1".to_string());
        ss.eph_vmag = Some(19.4);
        ss.eph_offset = Some(0.3);
        ss.eph_rate = Some(42.0);
        ss.phase_angle = Some(12.5);
        ss.helio_range = Some(3.0114);
        ss.topo_range = Some(2.2049);

        let sso = LsstSsoAssociation::from_rubin(Some("123"), Some(&ss));
        assert!(sso.is_sso);
        assert_eq!(sso.designation.as_deref(), Some("2026 XX1"));
        assert_eq!(sso.predicted_mag, Some(19.4));
        assert_eq!(sso.separation_arcsec, Some(0.3));
        assert_eq!(sso.sky_motion, Some(42.0));
        assert_eq!(sso.phase_angle, Some(12.5));
        assert_eq!(sso.helio_dist, Some(3.0114));
        assert_eq!(sso.topo_dist, Some(2.2049));
        assert_eq!(sso.source.as_deref(), Some("rubin"));
    }

    // Rubin can link a detection to an ssObject without supplying ssSource, so
    // is_sso must follow ssObjectId and agree with `rock`.
    #[test]
    fn test_is_sso_follows_ss_object_id_not_the_ephemeris() {
        let sso = LsstSsoAssociation::from_rubin(Some("123"), None);
        assert!(sso.is_sso, "must agree with rock");
        assert!(sso.predicted_mag.is_none());
        assert!(sso.designation.is_none());

        let not_sso = LsstSsoAssociation::from_rubin(None, None);
        assert!(!not_sso.is_sso);
        assert!(not_sso.source.is_none());
    }

    // An ephemeris without an ssObjectId would otherwise yield is_sso: false with a
    // designation and predicted magnitude attached, which filters would disagree
    // about depending on which field they cut on.
    #[test]
    fn test_ephemeris_without_ss_object_id_is_not_surfaced() {
        let mut ss = SsSource::default();
        ss.designation = Some("2026 XX1".to_string());
        ss.eph_vmag = Some(19.4);

        let sso = LsstSsoAssociation::from_rubin(None, Some(&ss));
        assert!(!sso.is_sso);
        assert!(sso.designation.is_none());
        assert!(sso.predicted_mag.is_none());
        assert!(sso.source.is_none());
    }
}
