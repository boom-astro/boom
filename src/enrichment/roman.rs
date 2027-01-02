use crate::alert::{
    own_light_curve, Jwst, RapidSurvey, Roman, RomanCandidate, RomanSsMatch, ZtfSkydiff,
};
use crate::conf::AppConfig;
use crate::enrichment::babamul::{Babamul, BabamulRomanAlert};
use crate::enrichment::{
    fetch_alerts, EnrichmentWorker, EnrichmentWorkerError, LsstMatch, ZtfMatch,
};
use crate::utils::db::mongify;
use crate::utils::enums::Survey;
use crate::utils::host::HostGalaxyAssociation;
use crate::utils::lightcurves::{
    analyze_photometry, photstats_by_band, prepare_photometry, Band, BandProperties,
    PerBandProperties, PhotometryMag,
};
use crate::utils::microlensing::{self, MicrolensingInput, Observer};
use apache_avro_derive::AvroSchema;
use apache_avro_macros::serdavro;
use mongodb::bson::{doc, Document};
use mongodb::options::{UpdateOneModel, WriteModel};
use std::collections::HashMap;
use std::marker::PhantomData;
use tracing::{error, instrument, warn};

#[serdavro]
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RomanPhotometry {
    pub jd: f64,
    pub magpsf: Option<f32>,
    pub sigmapsf: Option<f32>,
    pub diffmaglim: f32,
    #[serde(rename = "psfFlux")]
    pub flux: Option<f64>, // in nJy
    #[serde(rename = "psfFluxErr")]
    pub flux_err: f64, // in nJy
    #[serde(default)]
    pub band: Option<Band>,
    pub ra: Option<f64>,
    pub dec: Option<f64>,
    pub snr_psf: Option<f64>,
    /// Length of the stack in seconds; single images have none.
    #[serde(default)]
    pub cadence: Option<i32>,
    /// ZTF only.
    pub programid: Option<i32>,
}

impl RomanPhotometry {
    fn to_positive_mag(&self) -> Option<PhotometryMag> {
        if self.flux.is_some_and(|flux| flux < 0.0) {
            return None;
        }
        match (self.magpsf, self.sigmapsf, self.band.clone()) {
            (Some(mag), Some(mag_err), Some(band)) => Some(PhotometryMag {
                time: self.jd,
                mag,
                mag_err,
                band,
            }),
            _ => None,
        }
    }
}

pub fn create_roman_alert_pipeline(survey: &Survey) -> Vec<Document> {
    vec![
        doc! {
            "$match": {
                "_id": {"$in": []}
            }
        },
        doc! {
            "$lookup": {
                "from": format!("{survey}_alerts_aux"),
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
            "$lookup": {
                "from": "LSST_alerts_aux",
                "localField": "aux.aliases.LSST.0",
                "foreignField": "_id",
                "as": "lsst_aux"
            }
        },
        doc! {
            "$project": {
                "objectId": 1,
                "candidate": 1,
                "ss_matches": 1,
                "prv_candidates": own_light_curve("$aux.prv_candidates", "$aux.stack_candidates"),
                "fp_hists": own_light_curve("$aux.fp_hists", "$aux.stack_fp_hists"),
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
                    },
                    "lsst": {
                        "$cond": {
                            "if": { "$gt": [ { "$size": "$lsst_aux" }, 0 ] },
                            "then": {
                                "objectId": { "$arrayElemAt": [ "$lsst_aux._id", 0 ] },
                                "prv_candidates": { "$arrayElemAt": [ "$lsst_aux.prv_candidates", 0 ] },
                                "fp_hists": { "$arrayElemAt": [ "$lsst_aux.fp_hists", 0 ] },
                                "ra": { "$add": [
                                    { "$arrayElemAt": [{ "$arrayElemAt": [ "$lsst_aux.coordinates.radec_geojson.coordinates", 0 ] }, 0]},
                                    180
                                ]},
                                "dec": { "$arrayElemAt": [{ "$arrayElemAt": [ "$lsst_aux.coordinates.radec_geojson.coordinates", 0 ] }, 1]},
                            },
                            "else": null
                        }
                    }
                }
            }
        },
    ]
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct RomanSurveyMatches {
    pub ztf: Option<ZtfMatch>,
    pub lsst: Option<LsstMatch>,
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct RomanAlertForEnrichment {
    #[serde(rename = "_id")]
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: RomanCandidate,
    #[serde(default)]
    pub ss_matches: Vec<RomanSsMatch>,
    #[serde(default)]
    pub prv_candidates: Vec<RomanPhotometry>,
    #[serde(default)]
    pub fp_hists: Vec<RomanPhotometry>,
    pub cross_matches: Option<std::collections::HashMap<String, Vec<serde_json::Value>>>,
    #[serde(default)]
    pub host_galaxy: Option<HostGalaxyAssociation>,
    #[serde(default)]
    pub survey_matches: Option<RomanSurveyMatches>,
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize, AvroSchema, utoipa::ToSchema)]
pub struct RomanAlertProperties {
    /// Matches a known solar-system object, or RAPID flags it as a moving-object candidate.
    pub rock: bool,
    /// Detections at this position, or the images of the stack, span more than 0.01 day (about 15 minutes).
    pub stationary: bool,
    pub photstats: PerBandProperties,
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize, AvroSchema, utoipa::ToSchema)]
pub struct JwstAlertProperties {
    pub rock: bool,
    /// Detections at this position, or the images of the stack, span more than 0.01 day (about 15 minutes).
    pub stationary: bool,
    /// Light-curve fits by lowercase filter name, such as `f200w`.
    pub photstats: HashMap<String, BandProperties>,
}

/// Alert then forced difference fluxes up to this alert, for the microlensing fit.
pub fn microlensing_input(survey: &Survey, alert: &RomanAlertForEnrichment) -> MicrolensingInput {
    let photometry = alert.prv_candidates.iter().chain(&alert.fp_hists);
    MicrolensingInput {
        ra: alert.candidate.dia_source.ra,
        dec: alert.candidate.dia_source.dec,
        observer: match survey {
            Survey::ZtfSkydiff => Observer::Earth,
            _ => Observer::SunEarthL2,
        },
        points: microlensing::flux_points(
            photometry.map(|p| (p.jd, p.flux, p.flux_err, p.band.as_ref())),
            alert.candidate.jd,
        ),
    }
}

pub struct RapidEnrichmentWorker<S: RapidSurvey> {
    input_queue: String,
    output_queue: String,
    client: mongodb::Client,
    alert_collection: mongodb::Collection<Document>,
    alert_pipeline: Vec<Document>,
    babamul: Option<Babamul>,
    _survey: PhantomData<S>,
}

pub type RomanEnrichmentWorker = RapidEnrichmentWorker<Roman>;
pub type JwstEnrichmentWorker = RapidEnrichmentWorker<Jwst>;
pub type ZtfSkydiffEnrichmentWorker = RapidEnrichmentWorker<ZtfSkydiff>;

#[async_trait::async_trait]
impl<S: RapidSurvey> EnrichmentWorker for RapidEnrichmentWorker<S> {
    #[instrument(err)]
    async fn new(
        config_path: &str,
        _shared_models: Option<std::sync::Arc<crate::enrichment::models::SharedModels>>,
    ) -> Result<Self, EnrichmentWorkerError> {
        let config = AppConfig::from_path(config_path)?;
        let db: mongodb::Database = config.build_db().await?;
        let client = db.client().clone();
        let alert_collection = db.collection(&format!("{}_alerts", S::SURVEY));
        microlensing::load_ephemeris().await;

        let input_queue = format!("{}_alerts_enrichment_queue", S::SURVEY);
        let output_queue = format!("{}_alerts_filter_queue", S::SURVEY);

        Ok(RapidEnrichmentWorker {
            input_queue,
            output_queue,
            client,
            alert_collection,
            alert_pipeline: create_roman_alert_pipeline(&S::SURVEY),
            // The others have no Babamul topics.
            babamul: (config.babamul.enabled && S::SURVEY == Survey::Roman)
                .then(|| Babamul::new(&config)),
            _survey: PhantomData,
        })
    }

    fn survey() -> Survey {
        S::SURVEY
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
        let alerts: Vec<RomanAlertForEnrichment> =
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

        // CPU-only, so the fits run on the Rayon pool.
        let microlensing_inputs: Vec<MicrolensingInput> = (alerts
            .iter()
            .map(|alert| microlensing_input(&S::SURVEY, alert)))
        .collect();
        let mut microlensing_fits =
            tokio::task::spawn_blocking(move || microlensing::fit_many(&microlensing_inputs))
                .await
                .inspect_err(|e| warn!("microlensing fitting failed for the whole batch: {}", e))
                .ok()
                .map(Vec::into_iter);

        let mut updates = Vec::new();
        let mut processed_alerts = Vec::new();
        let mut babamul_alerts = Vec::new();
        for alert in alerts {
            let candid = alert.candid;

            let properties = self.get_alert_properties(&alert).await?;
            let stored_properties = match S::SURVEY {
                Survey::Jwst => mongify(&JwstAlertProperties {
                    rock: properties.rock,
                    stationary: properties.stationary,
                    photstats: photstats_by_band(&light_curve(&alert)),
                }),
                _ => mongify(&properties),
            };

            let mut set_doc = doc! {
                "properties": stored_properties,
                "updated_at": now,
            };
            if let Some(fit) = microlensing_fits.as_mut().and_then(Iterator::next) {
                set_doc.insert("microlensing_fit", microlensing::to_bson(fit.as_ref()));
            }
            let update_alert_document = doc! { "$set": set_doc };

            let update = WriteModel::UpdateOne(
                UpdateOneModel::builder()
                    .namespace(self.alert_collection.namespace())
                    .filter(doc! {"_id": candid})
                    .update(update_alert_document)
                    .build(),
            );

            updates.push(update);
            processed_alerts.push(format!("{}", candid));

            if self.babamul.is_some() && alert.candidate.stack.is_none() {
                babamul_alerts.push(BabamulRomanAlert::from_alert_and_properties(
                    alert, properties,
                ));
            }
        }

        let _ = self.client.bulk_write(updates).await?.modified_count;

        if let Some(babamul) = self.babamul.as_ref() {
            if let Err(e) = babamul.process_roman_alerts(babamul_alerts).await {
                error!("Failed to process enriched alerts in Babamul: {}", e);
            }
        }

        Ok(processed_alerts)
    }
}

/// Positive detections and forced measurements up to this alert, in order of time.
fn light_curve(alert: &RomanAlertForEnrichment) -> Vec<PhotometryMag> {
    let mut light_curve: Vec<PhotometryMag> = alert
        .prv_candidates
        .iter()
        .chain(&alert.fp_hists)
        .filter(|p| p.jd <= alert.candidate.jd)
        .filter_map(RomanPhotometry::to_positive_mag)
        .collect();
    prepare_photometry(&mut light_curve);
    light_curve
}

impl<S: RapidSurvey> RapidEnrichmentWorker<S> {
    pub async fn get_alert_properties(
        &self,
        alert: &RomanAlertForEnrichment,
    ) -> Result<RomanAlertProperties, EnrichmentWorkerError> {
        let is_rock = !alert.ss_matches.is_empty()
            || alert.candidate.dia_source.is_ss_candidate == Some(true);

        let (photstats, _, stationary) = analyze_photometry(&light_curve(alert));
        let long = alert.candidate.stack.as_ref().is_some_and(|s| s.is_long());

        Ok(RomanAlertProperties {
            rock: is_rock,
            stationary: stationary || long,
            photstats,
        })
    }
}
