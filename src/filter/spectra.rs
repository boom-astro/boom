use std::collections::HashMap;
use std::marker::PhantomData;

use mongodb::bson::{doc, Bson, Document};
use tracing::{debug, info, instrument, warn};

use crate::alert::{SpectralSurvey, SpectrumCandidate};
use crate::conf::AppConfig;
use crate::enrichment::{fetch_alerts, LsstMatch, SpectraAlertProperties, ZtfMatch};
use crate::filter::{
    aux_lookup, build_loaded_filters, build_lsst_aux_data, build_ztf_aux_data,
    insert_lsst_aux_pipeline_if_needed, insert_ztf_aux_pipeline_if_needed, lsst_survey_match,
    record_filter_result, run_filters, survey_match_projection, uses_field_in_filter,
    validate_filter_pipeline, watchlist_projections, ztf_survey_match, Alert, AlertSpectrum,
    Filter, FilterError, FilterResults, FilterWorker, FilterWorkerError, LoadedFilter,
    SurveyMatches,
};
use crate::utils::db::get_array_dict_element;
use crate::utils::enums::Survey;

/// The Fritz groups a FRITZ filter may read; `None` for the public spectral surveys.
fn permitted_groups<'a>(
    survey: &Survey,
    permissions: &'a HashMap<Survey, Vec<i32>>,
) -> Result<Option<&'a [i32]>, FilterError> {
    if survey != &Survey::Fritz {
        return Ok(None);
    }
    match permissions.get(&Survey::Fritz) {
        Some(groups) if !groups.is_empty() => Ok(Some(groups)),
        _ => Err(FilterError::InvalidFilterPermissions),
    }
}

/// The object's spectra, keeping on FRITZ only those shared with one of `groups`.
fn visible_spectra(groups: Option<&[i32]>) -> Document {
    let spectra = doc! { "$ifNull": [{ "$arrayElemAt": ["$aux.spectra", 0] }, []] };
    match groups {
        None => spectra,
        Some(groups) => doc! {
            "$filter": {
                "input": spectra,
                "as": "s",
                "cond": { "$gt": [
                    { "$size": { "$setIntersection": [{ "$ifNull": ["$$s.groups", []] }, groups] } },
                    0,
                ]},
            }
        },
    }
}

/// Builds the aggregation pipeline that runs a filter on spectrum events.
///
/// Filters read `candidate` and `properties`, the object's `spectra`,
/// `cross_matches` and `aliases`, and the matched objects' `ZTF.*` and `LSST.*`
/// photometry. FRITZ filters see only spectra shared with their groups.
pub async fn build_spectra_filter_pipeline(
    survey: &Survey,
    filter_pipeline: &Vec<serde_json::Value>,
    permissions: &HashMap<Survey, Vec<i32>>,
) -> Result<Vec<Document>, FilterError> {
    validate_filter_pipeline(filter_pipeline)?;
    let groups = permitted_groups(survey, permissions)?;

    let use_spectra_index = uses_field_in_filter(filter_pipeline, "spectra");
    let use_cross_matches_index = uses_field_in_filter(filter_pipeline, "cross_matches");
    let use_aliases_index = uses_field_in_filter(filter_pipeline, "aliases");
    let (use_aliases_index, mut ztf_insert_aux_pipeline, ztf_aux_add_fields) =
        build_ztf_aux_data(use_aliases_index, filter_pipeline, permissions);
    let (use_aliases_index, mut lsst_insert_aux_pipeline, lsst_aux_add_fields) =
        build_lsst_aux_data(use_aliases_index, filter_pipeline);

    let mut aux_add_fields = doc! { "aux": Bson::Null };
    if use_spectra_index.is_some() {
        aux_add_fields.insert("spectra", visible_spectra(groups));
    }
    if use_cross_matches_index.is_some() {
        aux_add_fields.insert("cross_matches", get_array_dict_element("aux.cross_matches"));
    }
    if use_aliases_index.is_some() {
        aux_add_fields.insert("aliases", get_array_dict_element("aux.aliases"));
    }
    let insert_aux_index = [
        use_spectra_index,
        use_cross_matches_index,
        use_aliases_index,
    ]
    .into_iter()
    .flatten()
    .min();

    let mut pipeline = vec![
        doc! { "$match": { "_id": { "$in": [] } } },
        doc! { "$project": {
            "objectId": 1,
            "candidate": 1,
            "properties": 1,
            "coordinates": 1,
        }},
    ];
    if let Some(groups) = groups {
        pipeline.push(doc! { "$match": { "candidate.groups": { "$in": groups } } });
    }

    let mut insert_aux_pipeline = insert_aux_index.is_some();
    for (i, stage) in filter_pipeline.iter().enumerate() {
        if insert_aux_pipeline && Some(i) == insert_aux_index {
            pipeline.push(aux_lookup(
                &format!("{}_alerts_aux", survey),
                &aux_add_fields,
            ));
            pipeline.push(doc! { "$addFields": &aux_add_fields });
            insert_aux_pipeline = false;
            insert_ztf_aux_pipeline_if_needed(
                &mut pipeline,
                &mut ztf_insert_aux_pipeline,
                &ztf_aux_add_fields,
            );
            insert_lsst_aux_pipeline_if_needed(
                &mut pipeline,
                &mut lsst_insert_aux_pipeline,
                &lsst_aux_add_fields,
            );
        }
        pipeline.push(mongodb::bson::to_document(stage)?);
    }
    Ok(pipeline)
}

#[derive(Debug, Clone, Default, serde::Deserialize, serde::Serialize)]
pub struct SpectraSurveyMatches {
    pub ztf: Option<ZtfMatch>,
    pub lsst: Option<LsstMatch>,
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct SpectrumAlertForFilter {
    #[serde(rename = "_id")]
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: SpectrumCandidate,
    #[serde(default)]
    pub properties: Option<SpectraAlertProperties>,
    #[serde(default)]
    pub survey_matches: Option<SpectraSurveyMatches>,
}

pub fn create_spectra_filter_alert_pipeline(survey: &Survey) -> Vec<Document> {
    vec![
        doc! { "$match": { "_id": { "$in": [] } } },
        doc! { "$project": { "objectId": 1, "candidate": 1, "properties": 1 } },
        doc! {
            "$lookup": {
                "from": format!("{}_alerts_aux", survey),
                "localField": "objectId",
                "foreignField": "_id",
                "as": "aux"
            }
        },
        doc! {
            "$addFields": {
                "ztf_alias": { "$arrayElemAt": [{ "$arrayElemAt": ["$aux.aliases.ZTF", 0] }, 0] },
                "lsst_alias": { "$arrayElemAt": [{ "$arrayElemAt": ["$aux.aliases.LSST", 0] }, 0] },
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
            "$project": {
                "objectId": 1,
                "candidate": 1,
                "properties": 1,
                "survey_matches": {
                    "ztf": survey_match_projection("ztf_aux", true),
                    "lsst": survey_match_projection("lsst_aux", false),
                },
            }
        },
    ]
}

/// Output packets carry the spectrum's metadata and the matched objects' photometry.
#[instrument(skip_all, err)]
pub async fn build_spectra_alerts(
    survey: &Survey,
    alerts_with_filter_results: &HashMap<i64, Vec<FilterResults>>,
    alert_pipeline: &Vec<Document>,
    alert_collection: &mongodb::Collection<Document>,
) -> Result<Vec<Alert>, FilterWorkerError> {
    let candids: Vec<i64> = alerts_with_filter_results.keys().cloned().collect();
    if candids.is_empty() {
        return Ok(Vec::new());
    }
    let alerts: Vec<SpectrumAlertForFilter> =
        fetch_alerts(&candids, alert_pipeline, alert_collection)
            .await
            .map_err(|e| FilterWorkerError::FetchAlertsError(e.to_string()))?;
    if alerts.len() != candids.len() {
        warn!(
            "Only fetched {} {} alerts from {} candids",
            alerts.len(),
            survey,
            candids.len()
        );
    }

    Ok(alerts
        .into_iter()
        .map(|alert| {
            let survey_matches = alert.survey_matches.unwrap_or_default();
            Alert {
                candid: alert.candid,
                object_id: alert.object_id,
                jd: alert.candidate.jd,
                ra: alert.candidate.ra,
                dec: alert.candidate.dec,
                survey: survey.clone(),
                filters: alerts_with_filter_results
                    .get(&alert.candid)
                    .cloned()
                    .unwrap_or_default(),
                classifications: Vec::new(),
                photometry: Vec::new(),
                cutout_science: Vec::new(),
                cutout_template: Vec::new(),
                cutout_difference: Vec::new(),
                survey_matches: SurveyMatches {
                    ztf: survey_matches.ztf.as_ref().map(ztf_survey_match),
                    lsst: survey_matches.lsst.as_ref().map(lsst_survey_match),
                    ..Default::default()
                },
                host_galaxy: None,
                spectrum: Some(AlertSpectrum {
                    candidate: alert.candidate,
                    properties: alert.properties,
                }),
            }
        })
        .collect())
}

pub struct SpectraFilterWorker<S: SpectralSurvey> {
    alert_pipeline: Vec<Document>,
    alert_collection: mongodb::Collection<Document>,
    filter_collection: mongodb::Collection<Filter>,
    filter_ids: Option<Vec<String>>,
    filters: Vec<LoadedFilter>,
    watchlist_projections: HashMap<String, Document>,
    _survey: PhantomData<S>,
}

#[async_trait::async_trait]
impl<S: SpectralSurvey> FilterWorker for SpectraFilterWorker<S> {
    #[instrument(err)]
    async fn new(
        config_path: &str,
        filter_ids: Option<Vec<String>>,
    ) -> Result<Self, FilterWorkerError> {
        let config = AppConfig::from_path(config_path)?;
        let db: mongodb::Database = config.build_db().await?;
        let filter_collection = db.collection("filters");
        let watchlist_projections = watchlist_projections(&config, &S::SURVEY);
        let filters = build_loaded_filters(
            &filter_ids,
            &S::SURVEY,
            &filter_collection,
            &watchlist_projections,
        )
        .await?;
        Ok(SpectraFilterWorker {
            alert_pipeline: create_spectra_filter_alert_pipeline(&S::SURVEY),
            alert_collection: db.collection(&format!("{}_alerts", S::SURVEY)),
            filter_collection,
            filter_ids,
            filters,
            watchlist_projections,
            _survey: PhantomData,
        })
    }

    async fn refresh_filters(&mut self) -> Result<(), FilterWorkerError> {
        self.filters = build_loaded_filters(
            &self.filter_ids,
            &S::SURVEY,
            &self.filter_collection,
            &self.watchlist_projections,
        )
        .await?;
        info!(
            "refreshed {} filters from database; now tracking {} filters",
            S::SURVEY,
            self.filters.len()
        );
        Ok(())
    }

    fn survey() -> Survey {
        S::SURVEY
    }

    fn input_queue_name(&self) -> String {
        S::SURVEY.filter_input_queue()
    }

    fn output_topic_name(&self) -> String {
        format!("{}_alerts_results", S::SURVEY)
    }

    fn has_filters(&self) -> bool {
        !self.filters.is_empty()
    }

    #[instrument(skip_all, err)]
    async fn process_alerts(&mut self, alerts: &[String]) -> Result<Vec<Alert>, FilterWorkerError> {
        // Group permissions are applied inside each FRITZ pipeline, so the queue holds bare candids.
        let candids: Vec<i64> = alerts
            .iter()
            .filter_map(|alert| alert.parse().ok())
            .collect();

        let mut results_map: HashMap<i64, Vec<FilterResults>> = HashMap::new();
        let filters: Vec<&LoadedFilter> = self.filters.iter().collect();
        let outputs = run_filters(&candids, &filters, &self.alert_collection).await?;
        let now_ts = chrono::Utc::now().timestamp_millis() as f64;
        for (filter, out_documents) in filters.into_iter().zip(outputs) {
            record_filter_result(&S::SURVEY, filter, out_documents.len(), candids.len());
            debug!(
                "{}/{} {} alerts passed filter {}",
                out_documents.len(),
                candids.len(),
                S::SURVEY,
                filter.id,
            );
            for doc in out_documents {
                let candid = doc.get_i64("_id")?;
                let annotations =
                    serde_json::to_string(doc.get_document("annotations").unwrap_or(&doc! {}))?;
                results_map.entry(candid).or_default().push(FilterResults {
                    filter_id: filter.id.clone(),
                    filter_name: filter.name.clone(),
                    passed_at: now_ts,
                    annotations,
                });
            }
        }

        build_spectra_alerts(
            &S::SURVEY,
            &results_map,
            &self.alert_pipeline,
            &self.alert_collection,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pipeline(stages: serde_json::Value) -> Vec<serde_json::Value> {
        stages.as_array().unwrap().clone()
    }

    #[tokio::test]
    async fn fritz_filters_need_group_permissions() {
        let stages = pipeline(serde_json::json!([
            { "$match": { "candidate.snr": { "$gt": 10 } } },
            { "$project": { "objectId": 1 } }
        ]));
        let result = build_spectra_filter_pipeline(&Survey::Fritz, &stages, &HashMap::new()).await;
        assert!(matches!(result, Err(FilterError::InvalidFilterPermissions)));
        // Public spectral surveys run without permissions.
        assert!(
            build_spectra_filter_pipeline(&Survey::Desi, &stages, &HashMap::new())
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn fritz_pipelines_restrict_events_and_history_to_the_groups() {
        let stages = pipeline(serde_json::json!([
            { "$match": { "properties.new_epoch": true } },
            { "$project": { "objectId": 1, "n": { "$size": "$spectra" } } }
        ]));
        let permissions = HashMap::from([(Survey::Fritz, vec![7, 9])]);
        let built = build_spectra_filter_pipeline(&Survey::Fritz, &stages, &permissions)
            .await
            .unwrap();
        assert_eq!(
            built[2],
            doc! { "$match": { "candidate.groups": { "$in": [7, 9] } } }
        );
        let lookup = built
            .iter()
            .position(|stage| stage.contains_key("$lookup"))
            .expect("the spectra history needs the aux lookup");
        // The lookup goes in just before the first stage that reads `spectra`.
        assert_eq!(lookup, 4);
        let add_fields = built[lookup + 1].get_document("$addFields").unwrap();
        assert!(add_fields
            .get_document("spectra")
            .unwrap()
            .contains_key("$filter"));
    }

    #[tokio::test]
    async fn filters_can_read_matched_ztf_photometry() {
        let stages = pipeline(serde_json::json!([
            { "$match": { "properties.rv_delta_sig": { "$gt": 5 } } },
            { "$match": { "ZTF.prv_candidates.0": { "$exists": true } } },
            { "$project": { "objectId": 1 } }
        ]));
        let built = build_spectra_filter_pipeline(&Survey::Desi, &stages, &HashMap::new())
            .await
            .unwrap();
        let froms: Vec<&str> = built
            .iter()
            .filter_map(|stage| stage.get_document("$lookup").ok())
            .filter_map(|lookup| lookup.get_str("from").ok())
            .collect();
        assert_eq!(froms, ["DESI_alerts_aux", "ZTF_alerts_aux"]);
    }
}
