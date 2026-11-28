use mongodb::bson::{doc, Document};
use std::collections::HashMap;
use tracing::{debug, info, instrument, warn};

use crate::alert::DecamCandidate;
use crate::conf::AppConfig;
use crate::enrichment::{fetch_alerts, LsstMatch, ZtfMatch};
use crate::filter::{
    build_loaded_filters, build_lsst_aux_data, build_ztf_aux_data,
    insert_lsst_aux_pipeline_if_needed, insert_ztf_aux_pipeline_if_needed, lsst_survey_match,
    record_filter_result, run_filter, update_aliases_index_multiple, uses_field_in_filter,
    validate_filter_pipeline, watchlist_projections, without_track_filters, ztf_survey_match,
    Alert, AlertHostGalaxy, Classification, Filter, FilterError, FilterResults, FilterWorker,
    FilterWorkerError, LoadedFilter, Origin, Photometry, SurveyMatch, SurveyMatches,
};
use crate::utils::cutouts::CutoutStorage;
use crate::utils::db::{fetch_timeseries_op, get_array_dict_element};
use crate::utils::enums::Survey;
use crate::utils::host::HostGalaxyAssociation;
use crate::utils::lightcurves::Band;

/// A single DECam difference-image forced-photometry point, as fetched from the
/// DECam aux collection to build the outgoing alert packet.
///
/// `prv_candidates` points carry `ra`/`dec`; `fp_hists` points do not (those
/// fields are simply absent from the aux document and deserialize to `None`).
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct DecamPhotometry {
    pub jd: f64,
    pub forcediffimflux: f64,
    pub forcediffimfluxunc: f64,
    pub band: Band,
    #[serde(default)]
    pub ra: Option<f64>,
    #[serde(default)]
    pub dec: Option<f64>,
}

impl DecamPhotometry {
    /// DECam difference fluxes are stored on the uJy scale (AB zeropoint 23.9),
    /// while the downstream photometry packet uses nJy (AB zeropoint 31.4) like
    /// the other surveys -- a fixed factor of 1000 (7.5 mag).
    fn to_flux(&self) -> (Option<f64>, f64) {
        (
            Some(self.forcediffimflux * 1000.0),
            self.forcediffimfluxunc * 1000.0,
        )
    }
}

/// DECam alert and forced photometry as output photometry, sorted by time.
fn decam_photometry(
    prv_candidates: &[DecamPhotometry],
    fp_hists: &[DecamPhotometry],
) -> Vec<Photometry> {
    let mut photometry = Vec::new();
    for (points, origin) in [
        (prv_candidates, Origin::Alert),
        (fp_hists, Origin::ForcedPhot),
    ] {
        for doc in points {
            let (flux, flux_err) = doc.to_flux();
            photometry.push(Photometry {
                jd: doc.jd,
                flux,
                flux_err,
                band: format!("decam{}", doc.band),
                origin: origin.clone(),
                programid: 1, // DECam has a single public stream
                survey: Survey::Decam,
                ra: doc.ra,
                dec: doc.dec,
            });
        }
    }
    photometry.sort_by(|a, b| a.jd.partial_cmp(&b.jd).unwrap());
    photometry
}

/// The DECam object matched to an alert of another survey, with its photometry.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct DecamMatch {
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub ra: f64,
    pub dec: f64,
    #[serde(default)]
    pub prv_candidates: Vec<DecamPhotometry>,
    #[serde(default)]
    pub fp_hists: Vec<DecamPhotometry>,
}

/// Converts the DECam object matched to an alert of another survey into an output survey match.
pub fn decam_survey_match(decam_match: &DecamMatch) -> SurveyMatch {
    SurveyMatch {
        object_id: decam_match.object_id.clone(),
        ra: decam_match.ra,
        dec: decam_match.dec,
        photometry: decam_photometry(&decam_match.prv_candidates, &decam_match.fp_hists),
    }
}

/// Adds the DECam object matched to the alert, if any, to the survey matches of
/// another survey's alert pipeline, which must end with its `$project` stage.
pub fn add_decam_survey_match(pipeline: &mut Vec<Document>) {
    let project_index = pipeline.len() - 1;
    if let Some(survey_matches) = pipeline[project_index]
        .get_document_mut("$project")
        .ok()
        .and_then(|project| project.get_document_mut("survey_matches").ok())
    {
        survey_matches.insert("decam", survey_match_projection("decam_aux", false));
    }
    pipeline.insert(
        project_index,
        doc! {
            "$lookup": {
                "from": "DECAM_alerts_aux",
                "localField": "aux.aliases.DECAM.0",
                "foreignField": "_id",
                "as": "decam_aux"
            }
        },
    );
}

/// For a filter running on another survey, the DECam aux data (prv_candidates,
/// fp_hists) of the matched object it references, mirroring `build_lsst_aux_data`.
pub fn build_decam_aux_data(
    use_aliases_index: Option<usize>,
    filter_pipeline: &Vec<serde_json::Value>,
    permissions: &HashMap<Survey, Vec<i32>>,
) -> (Option<usize>, bool, Document) {
    let use_decam_prv_candidates_index =
        uses_field_in_filter(filter_pipeline, "DECAM.prv_candidates");
    let use_decam_fp_hists_index = uses_field_in_filter(filter_pipeline, "DECAM.fp_hists");

    // DECam data is private: a filter without DECam permissions reads no points.
    let has_decam_access = permissions
        .get(&Survey::Decam)
        .is_some_and(|programids| !programids.is_empty());
    let permissions_check = (!has_decam_access).then(|| vec![doc! { "$literal": false }]);

    let mut decam_aux_add_fields = doc! {
        "decam_aux": mongodb::bson::Bson::Null,
    };
    if use_decam_prv_candidates_index.is_some() {
        decam_aux_add_fields.insert(
            "DECAM.prv_candidates".to_string(),
            fetch_timeseries_op(
                "decam_aux.prv_candidates",
                "candidate.jd",
                365,
                permissions_check.clone(),
            ),
        );
    }
    if use_decam_fp_hists_index.is_some() {
        decam_aux_add_fields.insert(
            "DECAM.fp_hists".to_string(),
            fetch_timeseries_op(
                "decam_aux.fp_hists",
                "candidate.jd",
                365,
                permissions_check.clone(),
            ),
        );
    }

    let decam_insert_aux_pipeline =
        use_decam_prv_candidates_index.is_some() || use_decam_fp_hists_index.is_some();

    let updated_use_aliases_index = update_aliases_index_multiple(
        use_aliases_index,
        vec![use_decam_prv_candidates_index, use_decam_fp_hists_index],
    );

    (
        updated_use_aliases_index,
        decam_insert_aux_pipeline,
        decam_aux_add_fields,
    )
}

/// Inserts the DECam aux data lookup into another survey's filter pipeline if needed.
pub fn insert_decam_aux_pipeline_if_needed(
    pipeline: &mut Vec<Document>,
    decam_insert_aux_pipeline: &mut bool,
    decam_aux_add_fields: &Document,
) {
    if *decam_insert_aux_pipeline {
        pipeline.push(doc! {
            "$lookup": doc! {
                "from": "DECAM_alerts_aux",
                "localField": "aliases.DECAM.0",
                "foreignField": "_id",
                "as": "decam_aux"
            }
        });
        pipeline.push(doc! {
            "$addFields": decam_aux_add_fields
        });
        *decam_insert_aux_pipeline = false;
    }
}

/// ZTF and LSST objects matched to a DECam alert, with their photometry.
#[derive(Debug, Clone, Default, serde::Deserialize, serde::Serialize)]
pub struct DecamSurveyMatches {
    pub ztf: Option<ZtfMatch>,
    pub lsst: Option<LsstMatch>,
}

/// DECam alert as fetched from the database to build the outgoing alert packet.
#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct DecamAlertForFilter {
    #[serde(rename = "_id")]
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: DecamCandidate,
    #[serde(default)]
    pub prv_candidates: Vec<DecamPhotometry>,
    #[serde(default)]
    pub fp_hists: Vec<DecamPhotometry>,
    #[serde(default)]
    pub survey_matches: Option<DecamSurveyMatches>,
    #[serde(default)]
    pub host_galaxy: Option<HostGalaxyAssociation>,
}

/// The object matched in another survey, from its aux lookup, or null.
pub fn survey_match_projection(aux_field: &str, with_nondetections: bool) -> Document {
    let aux = format!("${}", aux_field);
    let mut then = doc! {
        "objectId": { "$arrayElemAt": [ format!("{}._id", aux), 0 ] },
        "prv_candidates": { "$arrayElemAt": [ format!("{}.prv_candidates", aux), 0 ] },
        "fp_hists": { "$arrayElemAt": [ format!("{}.fp_hists", aux), 0 ] },
        "ra": { "$add": [
            { "$arrayElemAt": [{ "$arrayElemAt": [ format!("{}.coordinates.radec_geojson.coordinates", aux), 0 ] }, 0]},
            180
        ]},
        "dec": { "$arrayElemAt": [{ "$arrayElemAt": [ format!("{}.coordinates.radec_geojson.coordinates", aux), 0 ] }, 1]},
    };
    if with_nondetections {
        then.insert(
            "prv_nondetections",
            doc! { "$arrayElemAt": [ format!("{}.prv_nondetections", aux), 0 ] },
        );
    }
    doc! {
        "$cond": {
            "if": { "$gt": [ { "$size": &aux }, 0 ] },
            "then": then,
            "else": null
        }
    }
}

/// Pipeline used to fetch full DECam alert data (candidate + lightcurve) to
/// build the alert packets emitted after filtering.
pub fn create_decam_filter_alert_pipeline() -> Vec<Document> {
    vec![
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
                "from": "DECAM_alerts_aux",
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
                    1000,
                    None
                ),
                "fp_hists": fetch_timeseries_op(
                    "aux.fp_hists",
                    "candidate.jd",
                    1000,
                    None
                ),
            }
        },
        doc! {
            "$project": doc! {
                "objectId": 1,
                "candidate": 1,
                "prv_candidates.jd": 1,
                "prv_candidates.forcediffimflux": 1,
                "prv_candidates.forcediffimfluxunc": 1,
                "prv_candidates.band": 1,
                "prv_candidates.ra": 1,
                "prv_candidates.dec": 1,
                "fp_hists.jd": 1,
                "fp_hists.forcediffimflux": 1,
                "fp_hists.forcediffimfluxunc": 1,
                "fp_hists.band": 1,
                "survey_matches": 1,
                "host_galaxy": 1,
            }
        },
    ]
}

/// Builds DECam Alert packets from the provided filter results.
#[instrument(skip_all, err)]
pub async fn build_decam_alerts(
    alerts_with_filter_results: &HashMap<i64, Vec<FilterResults>>,
    alert_pipeline: &Vec<Document>,
    alert_collection: &mongodb::Collection<Document>,
    alert_cutout_storage: &CutoutStorage,
) -> Result<Vec<Alert>, FilterWorkerError> {
    let candids: Vec<i64> = alerts_with_filter_results.keys().cloned().collect();
    if candids.is_empty() {
        return Ok(Vec::new());
    }

    let alerts: Vec<DecamAlertForFilter> =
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
        if let Some(reliability) = alert.candidate.candidate.reliability {
            classifications.push(Classification {
                classifier: "reliability".to_string(),
                score: reliability as f32,
                distance_arcsec: None,
            });
        }

        let photometry = decam_photometry(&alert.prv_candidates, &alert.fp_hists);

        let cutouts = candid_to_cutouts
            .remove(&candid)
            .ok_or_else(|| FilterWorkerError::MissingCutouts(candid))?;

        let survey_matches = alert.survey_matches.unwrap_or_default();
        let alert = Alert {
            candid: alert.candid,
            object_id: alert.object_id,
            jd: alert.candidate.jd,
            ra: alert.candidate.candidate.ra,
            dec: alert.candidate.candidate.dec,
            filters: alerts_with_filter_results
                .get(&candid)
                .cloned()
                .unwrap_or_else(Vec::new),
            classifications,
            photometry,
            cutout_science: cutouts.cutout_science,
            cutout_template: cutouts.cutout_template,
            cutout_difference: cutouts.cutout_difference,
            survey: Survey::Decam,
            survey_matches: SurveyMatches {
                ztf: survey_matches.ztf.as_ref().map(ztf_survey_match),
                lsst: survey_matches.lsst.as_ref().map(lsst_survey_match),
                decam: None,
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

/// Builds a MongoDB aggregation pipeline for DECam filter execution.
///
/// Augments the user filter pipeline with DECam aux lookups (prv_candidates,
/// fp_hists, cross_matches, aliases), and with the ZTF and LSST photometry of
/// the matched objects, based on which fields the filter references.
pub async fn build_decam_filter_pipeline(
    filter_pipeline: &Vec<serde_json::Value>,
    permissions: &HashMap<Survey, Vec<i32>>,
) -> Result<Vec<Document>, FilterError> {
    validate_filter_pipeline(&filter_pipeline)?;

    let use_prv_candidates_index = uses_field_in_filter(filter_pipeline, "prv_candidates");
    let use_fp_hists_index = uses_field_in_filter(filter_pipeline, "fp_hists");
    let use_cross_matches_index = uses_field_in_filter(filter_pipeline, "cross_matches");
    let use_host_galaxy_index = uses_field_in_filter(filter_pipeline, "host_galaxy");
    let use_aliases_index = uses_field_in_filter(filter_pipeline, "aliases");

    let (use_aliases_index, mut ztf_insert_aux_pipeline, ztf_aux_add_fields) =
        build_ztf_aux_data(use_aliases_index, filter_pipeline, permissions);
    let (use_aliases_index, mut lsst_insert_aux_pipeline, lsst_aux_add_fields) =
        build_lsst_aux_data(use_aliases_index, filter_pipeline);

    let mut aux_add_fields = doc! {
        "aux": mongodb::bson::Bson::Null,
    };

    if use_prv_candidates_index.is_some() {
        aux_add_fields.insert(
            "prv_candidates".to_string(),
            fetch_timeseries_op("aux.prv_candidates", "candidate.jd", 1000, None),
        );
    }
    if use_fp_hists_index.is_some() {
        aux_add_fields.insert(
            "fp_hists".to_string(),
            fetch_timeseries_op("aux.fp_hists", "candidate.jd", 1000, None),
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
            pipeline.push(doc! {
                "$lookup": doc! {
                    "from": "DECAM_alerts_aux",
                    "localField": "objectId",
                    "foreignField": "_id",
                    "as": "aux"
                }
            });
            pipeline.push(doc! {
                "$addFields": &aux_add_fields
            });
            insert_aux_pipeline = false; // only insert once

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

        pipeline.push(x);
    }
    Ok(pipeline)
}

pub struct DecamFilterWorker {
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
impl FilterWorker for DecamFilterWorker {
    #[instrument(err)]
    async fn new(
        config_path: &str,
        filter_ids: Option<Vec<String>>,
    ) -> Result<Self, FilterWorkerError> {
        let config = AppConfig::from_path(config_path)?;
        let db: mongodb::Database = config.build_db().await?;
        let alert_collection = db.collection("DECAM_alerts");
        let filter_collection = db.collection("filters");
        let alert_cutout_storage = config.build_cutout_storage(&Survey::Decam).await?;

        let input_queue = "DECAM_alerts_filter_queue".to_string();
        let output_topic = "DECAM_alerts_results".to_string();

        let watchlist_projections = watchlist_projections(&config, &Survey::Decam);
        let filters = without_track_filters(
            build_loaded_filters(
                &filter_ids,
                &Survey::Decam,
                &filter_collection,
                &watchlist_projections,
            )
            .await?,
        );

        Ok(DecamFilterWorker {
            alert_pipeline: create_decam_filter_alert_pipeline(),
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
        info!("refreshing DECAM filters from database");
        self.filters = without_track_filters(
            build_loaded_filters(
                &self.filter_ids,
                &Survey::Decam,
                &self.filter_collection,
                &self.watchlist_projections,
            )
            .await?,
        );
        info!(
            "refreshed DECAM filters from database; now tracking {} filters",
            self.filters.len()
        );
        Ok(())
    }

    fn survey() -> Survey {
        Survey::Decam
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

        // DECam has a single public stream (no programids), so the queue holds
        // bare candids.
        let candids: Vec<i64> = alerts.iter().map(|alert| alert.parse().unwrap()).collect();

        let mut results_map: HashMap<i64, Vec<FilterResults>> = HashMap::new();
        for filter in &self.filters {
            let out_documents = run_filter(
                &candids,
                &filter.id,
                filter.pipeline.clone(),
                &self.alert_collection,
            )
            .await?;

            record_filter_result(&Survey::Decam, filter, out_documents.len(), candids.len());
            debug!(
                "{}/{} DECAM alerts passed filter {}",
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

        let alerts = build_decam_alerts(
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
        let permissions = HashMap::from([(Survey::Decam, vec![1])]);
        let pipeline = vec![
            serde_json::json!({"$match": {"host_galaxy.best_host.d_dlr": {"$lt": 4.0}}}),
            serde_json::json!({"$project": {"objectId": 1}}),
        ];
        let built = build_decam_filter_pipeline(&pipeline, &permissions)
            .await
            .expect("builds");
        let rendered = format!("{built:?}");
        assert!(
            rendered.contains("DECAM_alerts_aux"),
            "no aux lookup was inserted"
        );
        assert!(
            rendered.contains("aux.host_galaxy"),
            "host_galaxy was never projected out of aux"
        );
    }

    #[tokio::test]
    async fn test_a_filter_ignoring_host_galaxy_gets_no_lookup() {
        let permissions = HashMap::from([(Survey::Decam, vec![1])]);
        let pipeline = vec![
            serde_json::json!({"$match": {"candidate.jd": {"$gt": 0.0}}}),
            serde_json::json!({"$project": {"objectId": 1}}),
        ];
        let built = build_decam_filter_pipeline(&pipeline, &permissions)
            .await
            .expect("builds");
        assert!(!format!("{built:?}").contains("aux.host_galaxy"));
    }

    #[tokio::test]
    async fn test_a_filter_reading_ztf_and_lsst_gets_their_photometry() {
        let permissions = HashMap::from([(Survey::Decam, vec![1])]);
        let pipeline = vec![
            serde_json::json!({"$match": {"ZTF.prv_candidates.0": {"$exists": true}}}),
            serde_json::json!({"$match": {"LSST.fp_hists.0": {"$exists": true}}}),
            serde_json::json!({"$project": {"objectId": 1}}),
        ];
        let built = build_decam_filter_pipeline(&pipeline, &permissions)
            .await
            .expect("builds");
        let rendered = format!("{built:?}");
        assert!(rendered.contains("ZTF_alerts_aux"), "no ZTF aux lookup");
        assert!(rendered.contains("LSST_alerts_aux"), "no LSST aux lookup");
        assert!(
            rendered.contains("aux.aliases"),
            "aliases were not projected"
        );
        assert!(
            rendered.contains("$$x.programid"),
            "ZTF points are not scoped"
        );
    }

    #[tokio::test]
    async fn test_ztf_and_lsst_filters_reading_decam_need_decam_access() {
        let pipeline = vec![
            serde_json::json!({"$match": {"DECAM.prv_candidates.0": {"$exists": true}}}),
            serde_json::json!({"$project": {"objectId": 1}}),
        ];
        for decam in [vec![1], vec![]] {
            let ztf = crate::filter::build_ztf_filter_pipeline(
                &pipeline,
                &HashMap::from([(Survey::Ztf, vec![1]), (Survey::Decam, decam.clone())]),
            )
            .await
            .expect("builds");
            let lsst = crate::filter::build_lsst_filter_pipeline(
                &pipeline,
                &HashMap::from([(Survey::Lsst, vec![1]), (Survey::Decam, decam.clone())]),
            )
            .await
            .expect("builds");
            for built in [ztf, lsst] {
                let rendered = format!("{built:?}");
                assert!(rendered.contains("DECAM_alerts_aux"), "no DECam aux lookup");
                assert_eq!(
                    rendered.contains("$literal\": Boolean(false)"),
                    decam.is_empty(),
                    "DECam points must be dropped exactly when the filter has no DECam access"
                );
            }
        }
    }
}
