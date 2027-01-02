use mongodb::bson::{doc, Document};
use std::collections::HashMap;
use tracing::{debug, info, instrument, warn};

use crate::alert::WinterCandidate;
use crate::conf::AppConfig;
use crate::enrichment::fetch_alerts;
use crate::filter::{
    add_survey_matches, aux_lookup, build_loaded_filters, record_filter_result, run_filters,
    uses_field_in_filter, validate_filter_pipeline, watchlist_projections, without_track_filters,
    Alert, Classification, FetchedSurveyMatches, Filter, FilterError, FilterResults, FilterWorker,
    FilterWorkerError, LoadedFilter, Origin, Photometry, SurveyMatch,
};
use crate::utils::cutouts::CutoutStorage;
use crate::utils::db::{fetch_timeseries_op, get_array_dict_element};
use crate::utils::enums::Survey;
use crate::utils::lightcurves::{mag2flux, Band, LSST_ZP_AB_NJY};

/// Lightcurve point as fetched from the WINTER aux collection for building the
/// alert packet sent downstream.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct WinterPhotometry {
    pub jd: f64,
    pub magpsf: f32,
    pub sigmapsf: f32,
    pub band: Band,
    pub ra: Option<f64>,
    pub dec: Option<f64>,
}

impl WinterPhotometry {
    /// Convert PSF magnitude to flux (nJy) so the downstream photometry packet
    /// is consistent with the other surveys (which emit fluxes).
    fn to_flux(&self) -> (Option<f64>, f64) {
        let (flux, flux_err) = mag2flux(self.magpsf, self.sigmapsf, LSST_ZP_AB_NJY);
        (Some(flux as f64), flux_err as f64)
    }
}

fn winter_photometry(prv_candidates: &[WinterPhotometry]) -> Vec<Photometry> {
    let mut photometry = Vec::new();
    for doc in prv_candidates {
        let (flux, flux_err) = doc.to_flux();
        photometry.push(Photometry {
            jd: doc.jd,
            flux,
            flux_err,
            band: format!("winter{}", doc.band),
            origin: Origin::Alert,
            programid: 1,
            survey: Survey::Winter,
            ra: doc.ra,
            dec: doc.dec,
            cadence: None,
        });
    }
    photometry.sort_by(|a, b| a.jd.partial_cmp(&b.jd).unwrap());
    photometry
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct WinterMatch {
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub ra: f64,
    pub dec: f64,
    #[serde(default)]
    pub prv_candidates: Vec<WinterPhotometry>,
}

pub fn winter_survey_match(winter_match: &WinterMatch) -> SurveyMatch {
    SurveyMatch {
        object_id: winter_match.object_id.clone(),
        ra: winter_match.ra,
        dec: winter_match.dec,
        photometry: winter_photometry(&winter_match.prv_candidates),
    }
}

/// WINTER alert as fetched from the database to build the outgoing alert packet.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct WinterAlertForFilter {
    #[serde(rename = "_id")]
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: WinterCandidate,
    pub prv_candidates: Vec<WinterPhotometry>,
    #[serde(default)]
    pub survey_matches: Option<FetchedSurveyMatches>,
}

/// Pipeline used to fetch full WINTER alert data (candidate + lightcurve) to
/// build the alert packets emitted after filtering.
pub fn create_winter_filter_alert_pipeline() -> Vec<Document> {
    let mut pipeline = vec![
        doc! {
            "$match": {
                "_id": {"$in": []}
            }
        },
        doc! {
            "$project": {
                "objectId": 1,
                "candidate": 1,
            }
        },
        doc! {
            "$lookup": {
                "from": "WINTER_alerts_aux",
                "localField": "objectId",
                "foreignField": "_id",
                "as": "aux"
            }
        },
        doc! {
            "$project": doc! {
                "objectId": 1,
                "candidate": 1,
                "prv_candidates": fetch_timeseries_op(
                    "aux.prv_candidates",
                    "candidate.jd",
                    1000,
                    None
                ),
            }
        },
    ];
    add_survey_matches(
        &mut pipeline,
        &[
            Survey::Ztf,
            Survey::Lsst,
            Survey::Decam,
            Survey::Askap,
            Survey::Roman,
        ],
    );
    pipeline.push(doc! {
        "$project": doc! {
            "objectId": 1,
            "candidate": 1,
            "prv_candidates.jd": 1,
            "prv_candidates.magpsf": 1,
            "prv_candidates.sigmapsf": 1,
            "prv_candidates.band": 1,
            "prv_candidates.ra": 1,
            "prv_candidates.dec": 1,
            "survey_matches": 1,
        }
    });
    pipeline
}

/// Builds WINTER Alert packets from the provided filter results.
#[instrument(skip_all, err)]
pub async fn build_winter_alerts(
    alerts_with_filter_results: &HashMap<i64, Vec<FilterResults>>,
    alert_pipeline: &Vec<Document>,
    alert_collection: &mongodb::Collection<Document>,
    alert_cutout_storage: &CutoutStorage,
) -> Result<Vec<Alert>, FilterWorkerError> {
    let candids: Vec<i64> = alerts_with_filter_results.keys().cloned().collect();
    if candids.is_empty() {
        return Ok(Vec::new());
    }

    let alerts: Vec<WinterAlertForFilter> =
        fetch_alerts(&candids, &alert_pipeline, alert_collection)
            .await
            .map_err(|e| FilterWorkerError::FetchAlertsError(e.to_string()))?;

    if alerts.len() != candids.len() {
        let nb_total = candids.len();
        let mut missing_candids: Vec<&i64> = candids
            .iter()
            .filter(|c| !alerts.iter().any(|a| a.candid == **c))
            .collect();
        missing_candids.sort();
        warn!(
            "Only fetched {} alerts from {} candids. Missing candids: {:?}",
            alerts.len(),
            nb_total,
            missing_candids
        );
    }

    let mut candid_to_cutouts = alert_cutout_storage
        .retrieve_multiple_cutouts(&candids, false)
        .await?;

    if candid_to_cutouts.len() != alerts.len() {
        let mut missing_cutouts_candids: Vec<&i64> = alerts
            .iter()
            .filter(|a| !candid_to_cutouts.contains_key(&a.candid))
            .map(|a| &a.candid)
            .collect();
        missing_cutouts_candids.sort();
        warn!(
            "Only fetched cutouts for {} alerts from {} candids. Missing cutouts for candids: {:?}",
            candid_to_cutouts.len(),
            alerts.len(),
            missing_cutouts_candids
        );
        return Err(FilterWorkerError::MissingCutoutsBatch(
            missing_cutouts_candids.len(),
        ));
    }

    let mut alerts_output = Vec::new();
    for alert in alerts {
        let candid = alert.candid;

        let mut classifications = Vec::new();
        if let Some(rb) = alert.candidate.rb {
            classifications.push(Classification {
                classifier: "rb".to_string(),
                score: rb,
                distance_arcsec: None,
            });
        }
        if let (Some(sgscore), Some(distpsnr1)) =
            (alert.candidate.sgscore1, alert.candidate.distpsnr1)
        {
            classifications.push(Classification {
                classifier: "sgscore1".to_string(),
                score: sgscore,
                distance_arcsec: Some(distpsnr1),
            });
        }

        let photometry = winter_photometry(&alert.prv_candidates);

        let cutouts = candid_to_cutouts
            .remove(&candid)
            .ok_or_else(|| FilterWorkerError::MissingCutouts(candid))?;

        let alert = Alert {
            spectrum: None,
            candid: alert.candid,
            object_id: alert.object_id,
            jd: alert.candidate.jd,
            ra: alert.candidate.ra,
            dec: alert.candidate.dec,
            filters: alerts_with_filter_results
                .get(&candid)
                .cloned()
                .unwrap_or_else(Vec::new),
            classifications,
            photometry,
            cutout_science: cutouts.cutout_science,
            cutout_template: cutouts.cutout_template,
            cutout_difference: cutouts.cutout_difference,
            survey: Survey::Winter,
            survey_matches: alert.survey_matches.unwrap_or_default().to_survey_matches(),
            host_galaxy: None,
        };

        alerts_output.push(alert);
    }

    Ok(alerts_output)
}

/// Builds a MongoDB aggregation pipeline for WINTER filter execution.
///
/// Augments the user filter pipeline with WINTER aux lookups (prv_candidates,
/// cross_matches, aliases) based on which fields the filter references.
pub async fn build_winter_filter_pipeline(
    filter_pipeline: &Vec<serde_json::Value>,
    _permissions: &HashMap<Survey, Vec<i32>>,
) -> Result<Vec<Document>, FilterError> {
    validate_filter_pipeline(&filter_pipeline)?;

    let use_prv_candidates_index = uses_field_in_filter(filter_pipeline, "prv_candidates");
    let use_cross_matches_index = uses_field_in_filter(filter_pipeline, "cross_matches");
    let use_host_galaxy_index = uses_field_in_filter(filter_pipeline, "host_galaxy");
    let use_aliases_index = uses_field_in_filter(filter_pipeline, "aliases");

    let mut aux_add_fields = doc! {
        "aux": mongodb::bson::Bson::Null,
    };

    if use_prv_candidates_index.is_some() {
        aux_add_fields.insert(
            "prv_candidates".to_string(),
            fetch_timeseries_op("aux.prv_candidates", "candidate.jd", 1000, None),
        );
    }
    if use_cross_matches_index.is_some() {
        aux_add_fields.insert(
            "cross_matches".to_string(),
            get_array_dict_element("aux.cross_matches"),
        );
    }
    if use_host_galaxy_index.is_some() {
        aux_add_fields.insert(
            "host_galaxy".to_string(),
            get_array_dict_element("aux.host_galaxy"),
        );
    }
    if use_aliases_index.is_some() {
        aux_add_fields.insert("aliases".to_string(), get_array_dict_element("aux.aliases"));
    }

    let insert_aux_pipeline = use_prv_candidates_index.is_some()
        || use_cross_matches_index.is_some()
        || use_host_galaxy_index.is_some()
        || use_aliases_index.is_some();

    let mut insert_aux_index = usize::MAX;
    if let Some(index) = use_prv_candidates_index {
        insert_aux_index = insert_aux_index.min(index);
    }
    if let Some(index) = use_cross_matches_index {
        insert_aux_index = insert_aux_index.min(index);
    }
    if let Some(index) = use_host_galaxy_index {
        insert_aux_index = insert_aux_index.min(index);
    }
    if let Some(index) = use_aliases_index {
        insert_aux_index = insert_aux_index.min(index);
    }

    if insert_aux_index == usize::MAX && insert_aux_pipeline {
        return Err(FilterError::InvalidFilterPipeline(
            "could not determine where to insert aux pipeline".to_string(),
        ));
    }

    let mut pipeline = vec![
        doc! {
            "$match": doc! {
                "_id": doc! {
                    "$in": [] // candids will be inserted here
                }
            }
        },
        doc! {
            "$project": doc! {
                "objectId": 1,
                "candidate": 1,
                "properties": 1,
                "coordinates": 1,
                "track": 1,
            }
        },
    ];

    let mut insert_aux_pipeline = insert_aux_pipeline;
    for i in 0..filter_pipeline.len() {
        let x = mongodb::bson::to_document(&filter_pipeline[i])?;

        if insert_aux_pipeline && i == insert_aux_index {
            pipeline.push(aux_lookup("WINTER_alerts_aux", &aux_add_fields));
            pipeline.push(doc! {
                "$addFields": &aux_add_fields
            });
            insert_aux_pipeline = false; // only insert once
        }

        pipeline.push(x);
    }
    Ok(pipeline)
}

pub struct WinterFilterWorker {
    alert_pipeline: Vec<Document>,
    alert_collection: mongodb::Collection<Document>,
    alert_cutout_storage: CutoutStorage,
    filter_collection: mongodb::Collection<Filter>,
    input_queue: String,
    output_topic: String,
    filter_ids: Option<Vec<String>>,
    filters: Vec<LoadedFilter>,
    watchlist_projections: HashMap<String, Document>,
}

#[async_trait::async_trait]
impl FilterWorker for WinterFilterWorker {
    #[instrument(err)]
    async fn new(
        config_path: &str,
        filter_ids: Option<Vec<String>>,
    ) -> Result<Self, FilterWorkerError> {
        let config = AppConfig::from_path(config_path)?;
        let db: mongodb::Database = config.build_db().await?;
        let alert_collection = db.collection("WINTER_alerts");
        let filter_collection = db.collection("filters");
        let alert_cutout_storage = config.build_cutout_storage(&Survey::Winter).await?;

        let input_queue = "WINTER_alerts_filter_queue".to_string();
        let output_topic = "WINTER_alerts_results".to_string();

        let watchlist_projections = watchlist_projections(&config, &Survey::Winter);
        let filters = without_track_filters(
            build_loaded_filters(
                &filter_ids,
                &Survey::Winter,
                &filter_collection,
                &watchlist_projections,
            )
            .await?,
        );

        Ok(WinterFilterWorker {
            alert_pipeline: create_winter_filter_alert_pipeline(),
            alert_collection,
            alert_cutout_storage,
            filter_collection,
            input_queue,
            output_topic,
            filter_ids,
            filters,
            watchlist_projections,
        })
    }

    async fn refresh_filters(&mut self) -> Result<(), FilterWorkerError> {
        info!("refreshing WINTER filters from database");
        self.filters = without_track_filters(
            build_loaded_filters(
                &self.filter_ids,
                &Survey::Winter,
                &self.filter_collection,
                &self.watchlist_projections,
            )
            .await?,
        );
        info!(
            "refreshed WINTER filters from database; now tracking {} filters",
            self.filters.len()
        );
        Ok(())
    }

    fn survey() -> Survey {
        Survey::Winter
    }

    fn input_queue_name(&self) -> String {
        self.input_queue.clone()
    }

    fn output_topic_name(&self) -> String {
        self.output_topic.clone()
    }

    fn has_filters(&self) -> bool {
        !self.filters.is_empty()
    }

    #[instrument(skip_all, err)]
    async fn process_alerts(&mut self, alerts: &[String]) -> Result<Vec<Alert>, FilterWorkerError> {
        let mut alerts_output = Vec::new();

        // WINTER has a single public stream (no programids), so the queue holds
        // bare candids.
        let candids: Vec<i64> = alerts.iter().map(|alert| alert.parse().unwrap()).collect();

        let mut results_map: HashMap<i64, Vec<FilterResults>> = HashMap::new();
        let filters: Vec<&LoadedFilter> = self.filters.iter().collect();
        let outputs = run_filters(&candids, &filters, &self.alert_collection).await?;
        for (filter, out_documents) in filters.into_iter().zip(outputs) {
            record_filter_result(&Survey::Winter, filter, out_documents.len(), candids.len());
            debug!(
                "{}/{} WINTER alerts passed filter {}",
                out_documents.len(),
                candids.len(),
                filter.id,
            );

            if out_documents.is_empty() {
                continue;
            }

            let now_ts = chrono::Utc::now().timestamp_millis() as f64;

            for doc in out_documents {
                let candid = doc.get_i64("_id")?;
                let annotations =
                    serde_json::to_string(doc.get_document("annotations").unwrap_or(&doc! {}))?;
                let filter_result = FilterResults {
                    filter_id: filter.id.clone(),
                    filter_name: filter.name.clone(),
                    passed_at: now_ts,
                    annotations,
                };
                let entry = results_map.entry(candid).or_insert(Vec::new());
                entry.push(filter_result);
            }
        }

        let alerts = build_winter_alerts(
            &results_map,
            &self.alert_pipeline,
            &self.alert_collection,
            &self.alert_cutout_storage,
        )
        .await?;
        alerts_output.extend(alerts);

        self.alert_cutout_storage.evict_from_cache(&candids).await;

        Ok(alerts_output)
    }
}

#[cfg(test)]
mod host_galaxy_tests {
    use super::*;

    #[tokio::test]
    async fn test_a_filter_reading_host_galaxy_receives_it() {
        let permissions = HashMap::from([(Survey::Winter, vec![1])]);
        let pipeline = vec![
            serde_json::json!({"$match": {"host_galaxy.best_host.d_dlr": {"$lt": 4.0}}}),
            serde_json::json!({"$project": {"objectId": 1}}),
        ];
        let built = build_winter_filter_pipeline(&pipeline, &permissions)
            .await
            .expect("builds");
        let rendered = format!("{built:?}");
        assert!(
            rendered.contains("WINTER_alerts_aux"),
            "no aux lookup was inserted"
        );
        assert!(
            rendered.contains("aux.host_galaxy"),
            "host_galaxy was never projected out of aux"
        );
    }

    #[tokio::test]
    async fn test_a_filter_ignoring_host_galaxy_gets_no_lookup() {
        let permissions = HashMap::from([(Survey::Winter, vec![1])]);
        let pipeline = vec![
            serde_json::json!({"$match": {"candidate.jd": {"$gt": 0.0}}}),
            serde_json::json!({"$project": {"objectId": 1}}),
        ];
        let built = build_winter_filter_pipeline(&pipeline, &permissions)
            .await
            .expect("builds");
        assert!(!format!("{built:?}").contains("aux.host_galaxy"));
    }
}
