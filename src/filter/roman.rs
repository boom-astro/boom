use mongodb::bson::{doc, Document};
use std::collections::HashMap;
use tracing::{debug, info, instrument, warn};

use crate::alert::RomanCandidate;
use crate::conf::AppConfig;
use crate::enrichment::{fetch_alerts, LsstMatch, RomanPhotometry, ZtfMatch};
use crate::filter::{
    add_decam_survey_match, aux_lookup, build_loaded_filters, decam_survey_match,
    lsst_survey_match, record_filter_result, run_filters, survey_match_projection,
    uses_field_in_filter, validate_filter_pipeline, watchlist_projections, ztf_survey_match, Alert,
    AlertHostGalaxy, Classification, DecamMatch, Filter, FilterError, FilterResults, FilterWorker,
    FilterWorkerError, LoadedFilter, Origin, Photometry, SurveyMatches,
};
use crate::utils::cutouts::CutoutStorage;
use crate::utils::db::{fetch_timeseries_op, get_array_dict_element};
use crate::utils::enums::Survey;
use crate::utils::host::HostGalaxyAssociation;

#[derive(Debug, Clone, Default, serde::Deserialize, serde::Serialize)]
pub struct RomanSurveyMatches {
    pub ztf: Option<ZtfMatch>,
    pub lsst: Option<LsstMatch>,
    pub decam: Option<DecamMatch>,
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct RomanAlertForFilter {
    #[serde(rename = "_id")]
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: RomanCandidate,
    #[serde(default)]
    pub prv_candidates: Vec<RomanPhotometry>,
    #[serde(default)]
    pub fp_hists: Vec<RomanPhotometry>,
    #[serde(default)]
    pub survey_matches: Option<RomanSurveyMatches>,
    #[serde(default)]
    pub host_galaxy: Option<HostGalaxyAssociation>,
}

fn create_roman_filter_alert_pipeline() -> Vec<Document> {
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
                "from": "ROMAN_alerts_aux",
                "localField": "objectId",
                "foreignField": "_id",
                "as": "aux"
            }
        },
        doc! {
            "$addFields": {
                "ztf_alias": { "$arrayElemAt": [{ "$arrayElemAt": [ "$aux.aliases.ZTF", 0 ] }, 0] },
                "lsst_alias": { "$arrayElemAt": [{ "$arrayElemAt": [ "$aux.aliases.LSST", 0 ] }, 0] },
            }
        },
        doc! {
            "$lookup": {
                "from": "ZTF_alerts_aux",
                "localField": "ztf_alias",
                "foreignField": "_id",
                "as": "ztf_aux"
            }
        },
        doc! {
            "$lookup": {
                "from": "LSST_alerts_aux",
                "localField": "lsst_alias",
                "foreignField": "_id",
                "as": "lsst_aux"
            }
        },
        doc! {
            "$project": doc! {
                "objectId": 1,
                "candidate": 1,
                "survey_matches": {
                    "ztf": survey_match_projection("ztf_aux", true),
                    "lsst": survey_match_projection("lsst_aux", false),
                },
                "host_galaxy": { "$arrayElemAt": ["$aux.host_galaxy", 0] },
                "prv_candidates": fetch_timeseries_op(
                    "aux.prv_candidates",
                    "candidate.jd",
                    3650,
                    None
                ),
                "fp_hists": fetch_timeseries_op(
                    "aux.fp_hists",
                    "candidate.jd",
                    3650,
                    None
                ),
            }
        },
    ];
    add_decam_survey_match(&mut pipeline);
    pipeline
}

/// Builds Roman Alert packets from the provided filter results.
#[instrument(skip_all, err)]
pub async fn build_roman_alerts(
    alerts_with_filter_results: &HashMap<i64, Vec<FilterResults>>,
    alert_pipeline: &Vec<Document>,
    alert_collection: &mongodb::Collection<Document>,
    alert_cutout_storage: &CutoutStorage,
) -> Result<Vec<Alert>, FilterWorkerError> {
    let candids: Vec<i64> = alerts_with_filter_results.keys().cloned().collect();
    if candids.is_empty() {
        return Ok(Vec::new());
    }

    let alerts: Vec<RomanAlertForFilter> =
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
        if let Some(reliability) = alert.candidate.dia_source.reliability {
            classifications.push(Classification {
                classifier: "reliability".to_string(),
                score: reliability,
                distance_arcsec: None,
            });
        }

        let mut photometry = Vec::new();
        for (points, origin) in [
            (alert.prv_candidates.iter(), Origin::Alert),
            (alert.fp_hists.iter(), Origin::ForcedPhot),
        ] {
            for doc in points {
                let Some(band) = doc.band.as_ref() else {
                    continue;
                };
                photometry.push(Photometry {
                    jd: doc.jd,
                    flux: doc.flux,
                    flux_err: doc.flux_err,
                    band: format!("roman{}", band),
                    origin: origin.clone(),
                    programid: 1,
                    survey: Survey::Roman,
                    ra: doc.ra,
                    dec: doc.dec,
                });
            }
        }
        photometry.sort_by(|a, b| a.jd.partial_cmp(&b.jd).unwrap());

        let cutouts = candid_to_cutouts
            .remove(&candid)
            .ok_or_else(|| FilterWorkerError::MissingCutouts(candid))?;

        let survey_matches = alert.survey_matches.unwrap_or_default();
        let alert = Alert {
            spectrum: None,
            candid: alert.candid,
            object_id: alert.object_id,
            jd: alert.candidate.jd,
            ra: alert.candidate.dia_source.ra,
            dec: alert.candidate.dia_source.dec,
            filters: alerts_with_filter_results
                .get(&candid)
                .cloned()
                .unwrap_or_else(Vec::new),
            classifications,
            photometry,
            cutout_science: cutouts.cutout_science,
            cutout_template: cutouts.cutout_template,
            cutout_difference: cutouts.cutout_difference,
            survey: Survey::Roman,
            survey_matches: SurveyMatches {
                ztf: survey_matches.ztf.as_ref().map(ztf_survey_match),
                lsst: survey_matches.lsst.as_ref().map(lsst_survey_match),
                decam: survey_matches.decam.as_ref().map(decam_survey_match),
            },
            host_galaxy: alert
                .host_galaxy
                .as_ref()
                .and_then(AlertHostGalaxy::from_association),
        };

        alerts_output.push(alert);
    }

    Ok(alerts_output)
}

pub async fn build_roman_filter_pipeline(
    filter_pipeline: &Vec<serde_json::Value>,
    _permissions: &HashMap<Survey, Vec<i32>>,
) -> Result<Vec<Document>, FilterError> {
    validate_filter_pipeline(&filter_pipeline)?;

    let use_prv_candidates_index = uses_field_in_filter(filter_pipeline, "prv_candidates");
    let use_fp_hists_index = uses_field_in_filter(filter_pipeline, "fp_hists");
    let use_cross_matches_index = uses_field_in_filter(filter_pipeline, "cross_matches");
    let use_host_galaxy_index = uses_field_in_filter(filter_pipeline, "host_galaxy");
    let use_aliases_index = uses_field_in_filter(filter_pipeline, "aliases");

    let mut aux_add_fields = doc! {
        "aux": mongodb::bson::Bson::Null,
    };

    if use_prv_candidates_index.is_some() {
        aux_add_fields.insert(
            "prv_candidates".to_string(),
            fetch_timeseries_op("aux.prv_candidates", "candidate.jd", 365, None),
        );
    }
    if use_fp_hists_index.is_some() {
        aux_add_fields.insert(
            "fp_hists".to_string(),
            fetch_timeseries_op("aux.fp_hists", "candidate.jd", 365, None),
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
        || use_fp_hists_index.is_some()
        || use_cross_matches_index.is_some()
        || use_host_galaxy_index.is_some()
        || use_aliases_index.is_some();

    let mut insert_aux_index = usize::MAX;
    if let Some(index) = use_prv_candidates_index {
        insert_aux_index = insert_aux_index.min(index);
    }
    if let Some(index) = use_fp_hists_index {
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
                "ss_matches": 1,
                "properties": 1,
                "coordinates": 1,
            }
        },
    ];

    let mut insert_aux_pipeline = insert_aux_pipeline;
    for i in 0..filter_pipeline.len() {
        let x = mongodb::bson::to_document(&filter_pipeline[i])?;

        if insert_aux_pipeline && i == insert_aux_index {
            pipeline.push(aux_lookup("ROMAN_alerts_aux", &aux_add_fields));
            pipeline.push(doc! {
                "$addFields": &aux_add_fields
            });
            insert_aux_pipeline = false; // only insert once
        }

        pipeline.push(x);
    }
    Ok(pipeline)
}

pub struct RomanFilterWorker {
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
impl FilterWorker for RomanFilterWorker {
    #[instrument(err)]
    async fn new(
        config_path: &str,
        filter_ids: Option<Vec<String>>,
    ) -> Result<Self, FilterWorkerError> {
        let config = AppConfig::from_path(config_path)?;
        let db: mongodb::Database = config.build_db().await?;
        let alert_collection = db.collection("ROMAN_alerts");
        let filter_collection = db.collection("filters");
        let alert_cutout_storage = config.build_cutout_storage(&Survey::Roman).await?;

        let input_queue = "ROMAN_alerts_filter_queue".to_string();
        let output_topic = "ROMAN_alerts_results".to_string();

        let watchlist_projections = watchlist_projections(&config, &Survey::Roman);
        let filters = build_loaded_filters(
            &filter_ids,
            &Survey::Roman,
            &filter_collection,
            &watchlist_projections,
        )
        .await?;

        Ok(RomanFilterWorker {
            alert_pipeline: create_roman_filter_alert_pipeline(),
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
        info!("refreshing ROMAN filters from database");
        self.filters = build_loaded_filters(
            &self.filter_ids,
            &Survey::Roman,
            &self.filter_collection,
            &self.watchlist_projections,
        )
        .await?;
        info!(
            "refreshed ROMAN filters from database; now tracking {} filters",
            self.filters.len()
        );
        Ok(())
    }

    fn survey() -> Survey {
        Survey::Roman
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

        let candids: Vec<i64> = alerts.iter().map(|alert| alert.parse().unwrap()).collect();

        let mut results_map: HashMap<i64, Vec<FilterResults>> = HashMap::new();
        let filters: Vec<&LoadedFilter> = self.filters.iter().collect();
        let outputs = run_filters(&candids, &filters, &self.alert_collection).await?;
        for (filter, out_documents) in filters.into_iter().zip(outputs) {
            record_filter_result(&Survey::Roman, filter, out_documents.len(), candids.len());
            debug!(
                "{}/{} ROMAN alerts passed filter {}",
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

        let alerts = build_roman_alerts(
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
