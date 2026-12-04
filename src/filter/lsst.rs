use crate::utils::lightcurves::SNT;
use mongodb::bson::{doc, Document};
use std::collections::HashMap;
use tracing::{debug, info, instrument, warn};

use crate::alert::LsstCandidate;
use crate::conf::AppConfig;
use crate::enrichment::{
    create_lsst_alert_pipeline, fetch_alerts, LsstMatch, LsstPhotometry, ZtfMatch,
};
use crate::filter::{
    add_decam_survey_match, aux_lookup, build_decam_aux_data, build_loaded_filters,
    build_ztf_aux_data, decam_survey_match, insert_decam_aux_pipeline_if_needed,
    insert_ztf_aux_pipeline_if_needed, record_filter_result, run_filters,
    update_aliases_index_multiple, uses_field_in_filter, validate_filter_pipeline,
    watchlist_projections, without_track_filters, ztf_survey_match, Alert, AlertHostGalaxy,
    Classification, DecamMatch, Filter, FilterError, FilterResults, FilterWorker,
    FilterWorkerError, LoadedFilter, Origin, Photometry, SurveyMatch, SurveyMatches,
};
use crate::utils::cutouts::CutoutStorage;
use crate::utils::db::{fetch_timeseries_op, get_array_dict_element};
use crate::utils::enums::Survey;
use crate::utils::host::HostGalaxyAssociation;

/// For a filter running on another survey (e.g., ZTF), determine if we need to
/// fetch LSST auxiliary data (prv_candidates, fp_hists) based on the fields
/// used in the filter pipeline.
///
/// # Arguments
/// * `use_aliases_index` - Current index of the aliases lookup stage, if any.
/// * `filter_pipeline` - The user-defined filter pipeline stages.
///
/// Returns
/// * `Option<usize>` - Updated index of the aliases lookup stage, if any.
/// * `bool` - Whether to insert the LSST auxiliary data lookup pipeline.
/// * `Document` - The fields to add to the alert documents.
pub fn build_lsst_aux_data(
    use_aliases_index: Option<usize>,
    filter_pipeline: &Vec<serde_json::Value>,
) -> (Option<usize>, bool, Document) {
    let use_lsst_prv_candidates_index =
        uses_field_in_filter(filter_pipeline, "LSST.prv_candidates");
    let use_lsst_fp_hists_index = uses_field_in_filter(filter_pipeline, "LSST.fp_hists");

    let mut lsst_aux_add_fields = doc! {
        "lsst_aux": mongodb::bson::Bson::Null,
    };
    if use_lsst_prv_candidates_index.is_some() {
        lsst_aux_add_fields.insert(
            "LSST.prv_candidates".to_string(),
            fetch_timeseries_op("lsst_aux.prv_candidates", "candidate.jd", 365, None),
        );
    }
    if use_lsst_fp_hists_index.is_some() {
        lsst_aux_add_fields.insert(
            "LSST.fp_hists".to_string(),
            fetch_timeseries_op("lsst_aux.fp_hists", "candidate.jd", 365, None),
        );
    }

    let mut lsst_insert_aux_index = usize::MAX;
    if let Some(index) = use_lsst_prv_candidates_index {
        lsst_insert_aux_index = lsst_insert_aux_index.min(index);
    }
    if let Some(index) = use_lsst_fp_hists_index {
        lsst_insert_aux_index = lsst_insert_aux_index.min(index);
    }
    let lsst_insert_aux_pipeline = lsst_insert_aux_index != usize::MAX;

    let updated_use_aliases_index = update_aliases_index_multiple(
        use_aliases_index,
        vec![use_lsst_prv_candidates_index, use_lsst_fp_hists_index],
    );

    (
        updated_use_aliases_index,
        lsst_insert_aux_pipeline,
        lsst_aux_add_fields,
    )
}

/// Inserts the LSST auxiliary data lookup pipeline into the provided pipeline
/// if needed.
///
/// # Arguments
/// * `pipeline` - The MongoDB aggregation pipeline to modify.
/// * `lsst_insert_aux_pipeline` - Whether to insert the LSST auxiliary data lookup pipeline.
/// * `lsst_aux_add_fields` - The fields to add to the alert documents.
///
/// Returns
/// * `()` - The function modifies the pipeline in place.
pub fn insert_lsst_aux_pipeline_if_needed(
    pipeline: &mut Vec<Document>,
    lsst_insert_aux_pipeline: &mut bool,
    lsst_aux_add_fields: &Document,
) {
    if *lsst_insert_aux_pipeline {
        pipeline.push(doc! {
            "$lookup": doc! {
                "from": "LSST_alerts_aux",
                "localField": "aliases.LSST.0",
                "foreignField": "_id",
                "as": "lsst_aux"
            }
        });
        pipeline.push(doc! {
            "$addFields": lsst_aux_add_fields
        });
        *lsst_insert_aux_pipeline = false; // only insert once
    }
}

/// Converts the LSST object matched to an alert of another survey into an output survey match.
pub fn lsst_survey_match(lsst_match: &LsstMatch) -> SurveyMatch {
    let mut photometry = Vec::new();
    for doc in lsst_match.prv_candidates.iter() {
        photometry.push(Photometry {
            jd: doc.jd,
            flux: doc.flux,
            flux_err: doc.flux_err,
            band: format!("lsst{}", doc.band),
            origin: Origin::Alert,
            programid: 1,
            survey: Survey::Lsst,
            ra: doc.ra,
            dec: doc.dec,
        });
    }
    for doc in lsst_match.fp_hists.iter() {
        photometry.push(Photometry {
            jd: doc.jd,
            flux: doc.flux,
            flux_err: doc.flux_err,
            band: format!("lsst{}", doc.band),
            origin: Origin::ForcedPhot,
            programid: 1,
            survey: Survey::Lsst,
            ra: None,
            dec: None,
        });
    }

    photometry.sort_by(|a, b| a.jd.partial_cmp(&b.jd).unwrap());

    SurveyMatch {
        object_id: lsst_match.object_id.clone(),
        ra: lsst_match.ra,
        dec: lsst_match.dec,
        photometry,
    }
}

/// ZTF and DECam objects matched to an LSST alert, with their photometry.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct LsstOutputSurveyMatches {
    pub ztf: Option<ZtfMatch>,
    #[serde(default)]
    pub decam: Option<DecamMatch>,
}

/// LSST alert as fetched from the database to build the outgoing alert packet.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct LsstAlertForFilter {
    #[serde(rename = "_id")]
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: LsstCandidate,
    pub prv_candidates: Vec<LsstPhotometry>,
    pub fp_hists: Vec<LsstPhotometry>,
    #[serde(default)]
    pub host_galaxy: Option<HostGalaxyAssociation>,
    pub survey_matches: Option<LsstOutputSurveyMatches>,
}

pub fn create_lsst_filter_alert_pipeline() -> Vec<Document> {
    let mut pipeline = create_lsst_alert_pipeline();
    add_decam_survey_match(&mut pipeline);
    pipeline
}

/// Builds LSST Alert objects from the provided filter results and alert collection.
///
/// # Arguments
/// * `alerts_with_filter_results` - A mapping of alert candids to their corresponding filter results.
/// * `alert_pipeline` - The MongoDB aggregation pipeline to fetch alert data, which should be pre-populated with the necessary lookups for auxiliary data.
/// * `alert_collection` - The MongoDB collection containing LSST alert documents.
/// * `alert_cutout_storage` -  The storage for LSST alert cutouts.
/// # Returns
/// * `Result<Vec<Alert>, FilterWorkerError>` - A vector of constructed Alert objects or a FilterWorkerError.
#[instrument(skip_all, err)]
pub async fn build_lsst_alerts(
    alerts_with_filter_results: &HashMap<i64, Vec<FilterResults>>,
    alert_pipeline: &Vec<Document>,
    alert_collection: &mongodb::Collection<Document>,
    alert_cutout_storage: &CutoutStorage,
) -> Result<Vec<Alert>, FilterWorkerError> {
    let candids: Vec<i64> = alerts_with_filter_results.keys().cloned().collect();
    if candids.is_empty() {
        return Ok(Vec::new());
    }

    let alerts: Vec<LsstAlertForFilter> = fetch_alerts(&candids, &alert_pipeline, alert_collection)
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
                score: reliability as f32,
                distance_arcsec: None,
            });
        }

        let mut photometry = Vec::new();
        for doc in alert.prv_candidates.iter() {
            photometry.push(Photometry {
                jd: doc.jd,
                flux: doc.flux,
                flux_err: doc.flux_err,
                band: format!("lsst{}", doc.band),
                origin: Origin::Alert,
                programid: 1, // only one public stream for LSST
                survey: Survey::Lsst,
                ra: doc.ra,
                dec: doc.dec,
            });
        }
        for doc in alert.fp_hists.iter() {
            photometry.push(Photometry {
                jd: doc.jd,
                flux: doc.flux,
                flux_err: doc.flux_err,
                band: format!("lsst{}", doc.band),
                origin: Origin::ForcedPhot,
                programid: 1, // only one public stream for LSST
                survey: Survey::Lsst,
                ra: doc.ra,
                dec: doc.dec,
            });
        }

        photometry.sort_by(|a, b| a.jd.partial_cmp(&b.jd).unwrap());

        let mut survey_matches = SurveyMatches {
            ztf: None,
            lsst: None,
            decam: None,
        };
        if let Some(ztf_match) = alert.survey_matches.as_ref().and_then(|m| m.ztf.as_ref()) {
            survey_matches.ztf = Some(ztf_survey_match(ztf_match));
        }
        if let Some(decam_match) = alert.survey_matches.as_ref().and_then(|m| m.decam.as_ref()) {
            survey_matches.decam = Some(decam_survey_match(decam_match));
        }

        let cutouts = candid_to_cutouts
            .remove(&candid)
            .ok_or_else(|| FilterWorkerError::MissingCutouts(candid))?;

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
            survey: Survey::Lsst,
            survey_matches,
            host_galaxy: alert
                .host_galaxy
                .as_ref()
                .and_then(AlertHostGalaxy::from_association),
        };

        alerts_output.push(alert);
    }

    Ok(alerts_output)
}

/// Builds a MongoDB aggregation pipeline for LSST filter execution.
///
/// This function validates the provided filter pipeline and augments it with necessary
/// auxiliary data lookups (prv_candidates, fp_hists, cross_matches, aliases) based on
/// which fields are referenced in the filter. The resulting pipeline starts with a match stage
/// to filter by candids, and should be populated with the actual candids before execution.
///
/// # Arguments
/// * `filter_pipeline` - The user-defined filter pipeline stages
///
/// # Returns
/// * `Result<Vec<Document>, FilterError>` - A complete MongoDB aggregation pipeline ready for execution, or a `FilterError` if validation fails.
pub async fn build_lsst_filter_pipeline(
    filter_pipeline: &Vec<serde_json::Value>,
    permissions: &HashMap<Survey, Vec<i32>>,
) -> Result<Vec<Document>, FilterError> {
    // validate filter
    validate_filter_pipeline(&filter_pipeline)?;

    let use_prv_candidates_index = uses_field_in_filter(filter_pipeline, "prv_candidates");
    let use_fp_hists_index = uses_field_in_filter(filter_pipeline, "fp_hists");
    let use_cross_matches_index = uses_field_in_filter(filter_pipeline, "cross_matches");
    let use_host_galaxy_index = uses_field_in_filter(filter_pipeline, "host_galaxy");
    let use_aliases_index = uses_field_in_filter(filter_pipeline, "aliases");

    // ZTF data products
    let (use_aliases_index, mut ztf_insert_aux_pipeline, ztf_aux_add_fields) =
        build_ztf_aux_data(use_aliases_index, filter_pipeline, permissions);
    let (use_aliases_index, mut decam_insert_aux_pipeline, decam_aux_add_fields) =
        build_decam_aux_data(use_aliases_index, filter_pipeline, permissions);

    let mut aux_add_fields = doc! {
        "aux": mongodb::bson::Bson::Null,
    };

    if use_prv_candidates_index.is_some() {
        // insert it in aux addFields stage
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

    let mut insert_aux_pipeline = use_prv_candidates_index.is_some()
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

    // some sanity checks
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
                "ss_source": 1,
                "properties": 1,
                "microlensing_fit": 1,
                "coordinates": 1,
                "track": 1,
                // The threshold a forced epoch had to clear for `isdiffpos` and
                // `snr_psf` to be set, so a filter can say so rather than
                // hard-coding the number.
                "snt": doc! { "$literal": SNT },
            }
        },
    ];

    // now we loop over the base_pipeline and insert stages from the filter_pipeline
    // and when i = insert_index, we insert the aux_pipeline before the stage
    for i in 0..filter_pipeline.len() {
        let x = mongodb::bson::to_document(&filter_pipeline[i])?;

        if insert_aux_pipeline && i == insert_aux_index {
            pipeline.push(aux_lookup("LSST_alerts_aux", &aux_add_fields));
            pipeline.push(doc! {
                "$addFields": &aux_add_fields
            });
            insert_aux_pipeline = false; // only insert once

            insert_ztf_aux_pipeline_if_needed(
                &mut pipeline,
                &mut ztf_insert_aux_pipeline,
                &ztf_aux_add_fields,
            );
            insert_decam_aux_pipeline_if_needed(
                &mut pipeline,
                &mut decam_insert_aux_pipeline,
                &decam_aux_add_fields,
            );
        }

        // push the current stage
        pipeline.push(x);
    }
    Ok(pipeline)
}

pub struct LsstFilterWorker {
    alert_pipeline: Vec<Document>,
    alert_collection: mongodb::Collection<Document>,
    alert_cutout_storage: CutoutStorage,
    filter_collection: mongodb::Collection<Filter>,
    input_queue: String,
    output_topic: String,
    filter_ids: Option<Vec<String>>,
    filters: Vec<LoadedFilter>,
    /// watchlist catalog name -> config projection, used to surface watchlist
    /// fields under `annotations.watchlist` when a filter is bound to one.
    watchlist_projections: HashMap<String, Document>,
}

#[async_trait::async_trait]
impl FilterWorker for LsstFilterWorker {
    #[instrument(err)]
    async fn new(
        config_path: &str,
        filter_ids: Option<Vec<String>>,
    ) -> Result<Self, FilterWorkerError> {
        let config = AppConfig::from_path(config_path)?;
        let db: mongodb::Database = config.build_db().await?;
        let alert_collection = db.collection("LSST_alerts");
        let filter_collection = db.collection("filters");
        let alert_cutout_storage = config.build_cutout_storage(&Survey::Lsst).await?;

        let input_queue = "LSST_alerts_filter_queue".to_string();
        let output_topic = "LSST_alerts_results".to_string();

        let watchlist_projections = watchlist_projections(&config, &Survey::Lsst);
        let filters = without_track_filters(
            build_loaded_filters(
                &filter_ids,
                &Survey::Lsst,
                &filter_collection,
                &watchlist_projections,
            )
            .await?,
        );

        Ok(LsstFilterWorker {
            alert_pipeline: create_lsst_filter_alert_pipeline(),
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
        info!("refreshing LSST filters from database");
        self.filters = without_track_filters(
            build_loaded_filters(
                &self.filter_ids,
                &Survey::Lsst,
                &self.filter_collection,
                &self.watchlist_projections,
            )
            .await?,
        );
        info!(
            "refreshed LSST filters from database; now tracking {} filters",
            self.filters.len()
        );
        Ok(())
    }

    fn survey() -> Survey {
        Survey::Lsst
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

        // unlike ZTF where we get a tuple of (programid, candid) from redis
        // LSST has only one public stream, meaning there are no programids
        // so we simply convert the array of String to Vec<i64>
        let candids: Vec<i64> = alerts.iter().map(|alert| alert.parse().unwrap()).collect();

        // run the filters
        let mut results_map: HashMap<i64, Vec<FilterResults>> = HashMap::new();
        let filters: Vec<&LoadedFilter> = self.filters.iter().collect();
        let outputs = run_filters(&candids, &filters, &self.alert_collection).await?;
        for (filter, out_documents) in filters.into_iter().zip(outputs) {
            record_filter_result(&Survey::Lsst, filter, out_documents.len(), candids.len());
            debug!(
                "{}/{} LSST alerts passed filter {}",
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
                // might want to have the annotations as an optional field instead of empty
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

        let alerts = build_lsst_alerts(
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
        let permissions = HashMap::from([(Survey::Lsst, vec![1])]);
        let pipeline = vec![
            serde_json::json!({"$match": {"host_galaxy.best_host.d_dlr": {"$lt": 4.0}}}),
            serde_json::json!({"$project": {"objectId": 1}}),
        ];
        let built = build_lsst_filter_pipeline(&pipeline, &permissions)
            .await
            .expect("builds");
        let rendered = format!("{built:?}");
        assert!(
            rendered.contains("LSST_alerts_aux"),
            "no aux lookup was inserted"
        );
        assert!(
            rendered.contains("aux.host_galaxy"),
            "host_galaxy was never projected out of aux"
        );
    }

    #[tokio::test]
    async fn test_a_filter_ignoring_host_galaxy_gets_no_lookup() {
        let permissions = HashMap::from([(Survey::Lsst, vec![1])]);
        let pipeline = vec![
            serde_json::json!({"$match": {"candidate.jd": {"$gt": 0.0}}}),
            serde_json::json!({"$project": {"objectId": 1}}),
        ];
        let built = build_lsst_filter_pipeline(&pipeline, &permissions)
            .await
            .expect("builds");
        assert!(!format!("{built:?}").contains("aux.host_galaxy"));
    }
}

#[cfg(test)]
mod euclid_filter_tests {
    use super::*;

    #[tokio::test]
    async fn test_the_euclid_nuclear_filter_builds_with_cross_matches() {
        let permissions = HashMap::from([(Survey::Lsst, vec![1])]);
        let source = include_str!("../../data/filters/lsst_euclid_nuclear.json");
        let pipeline: Vec<serde_json::Value> = serde_json::from_str(source).expect("valid JSON");
        let built = build_lsst_filter_pipeline(&pipeline, &permissions)
            .await
            .expect("builds");
        assert!(format!("{built:?}").contains("aux.cross_matches"));
    }
}
