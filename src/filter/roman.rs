use mongodb::bson::{doc, Document};
use std::collections::HashMap;
use std::marker::PhantomData;
use tracing::{debug, info, instrument, warn};

use crate::alert::{
    own_light_curve, Jwst, RapidSurvey, Roman, RomanCandidate, ZtfSkydiff, XMATCH_SURVEYS,
};
use crate::conf::AppConfig;
use crate::enrichment::{fetch_alerts, RomanPhotometry};
use crate::filter::{
    add_survey_matches, aux_lookup, build_loaded_filters, record_filter_result, run_filters,
    uses_field_in_filter, validate_filter_pipeline, watchlist_projections, Alert, AlertHostGalaxy,
    Classification, FetchedSurveyMatches, Filter, FilterError, FilterResults, FilterWorker,
    FilterWorkerError, LoadedFilter, Origin, Photometry, SurveyMatch,
    SURVEYS_REQUIRING_PERMISSIONS,
};
use crate::utils::cutouts::CutoutStorage;
use crate::utils::db::{fetch_timeseries_op, get_array_dict_element, get_array_element};
use crate::utils::enums::Survey;
use crate::utils::host::HostGalaxyAssociation;

fn roman_photometry(
    survey: &Survey,
    prv_candidates: &[RomanPhotometry],
    fp_hists: &[RomanPhotometry],
) -> Vec<Photometry> {
    let telescope = match survey {
        Survey::ZtfSkydiff => &Survey::Ztf,
        _ => survey,
    };
    let mut photometry = Vec::new();
    for (points, origin) in [
        (prv_candidates, Origin::Alert),
        (fp_hists, Origin::ForcedPhot),
    ] {
        for doc in points {
            let Some(band) = doc.band.as_ref() else {
                continue;
            };
            photometry.push(Photometry {
                jd: doc.jd,
                flux: doc.flux,
                flux_err: doc.flux_err,
                band: format!("{}{}", telescope.as_str().to_lowercase(), band),
                origin: origin.clone(),
                programid: doc.programid.unwrap_or(1),
                survey: survey.clone(),
                ra: doc.ra,
                dec: doc.dec,
                cadence: doc.cadence,
            });
        }
    }
    photometry.sort_by(|a, b| a.jd.partial_cmp(&b.jd).unwrap());
    photometry
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize)]
pub struct RomanMatch {
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub ra: f64,
    pub dec: f64,
    #[serde(default)]
    pub prv_candidates: Vec<RomanPhotometry>,
    #[serde(default)]
    pub fp_hists: Vec<RomanPhotometry>,
}

/// For `survey` Roman or JWST.
pub fn roman_survey_match(survey: &Survey, roman_match: &RomanMatch) -> SurveyMatch {
    SurveyMatch {
        object_id: roman_match.object_id.clone(),
        ra: roman_match.ra,
        dec: roman_match.dec,
        photometry: roman_photometry(survey, &roman_match.prv_candidates, &roman_match.fp_hists),
    }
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
    pub survey_matches: Option<FetchedSurveyMatches>,
    #[serde(default)]
    pub host_galaxy: Option<HostGalaxyAssociation>,
}

fn create_roman_filter_alert_pipeline(survey: &Survey) -> Vec<Document> {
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
                "from": format!("{survey}_alerts_aux"),
                "localField": "objectId",
                "foreignField": "_id",
                "as": "aux"
            }
        },
        doc! {
            "$project": doc! {
                "objectId": 1,
                "candidate": 1,
                "host_galaxy": { "$arrayElemAt": ["$aux.host_galaxy", 0] },
                "prv_candidates": own_light_curve(
                    get_array_element("aux.prv_candidates"),
                    get_array_element("aux.stack_candidates"),
                ),
                "fp_hists": own_light_curve(
                    get_array_element("aux.fp_hists"),
                    get_array_element("aux.stack_fp_hists"),
                ),
            }
        },
    ];
    let others = XMATCH_SURVEYS.into_iter().filter(|other| other != survey);
    add_survey_matches(&mut pipeline, &others.collect::<Vec<_>>());
    pipeline
}

/// Builds Alert packets of Roman, JWST or skydiff's ZTF from the provided filter results.
#[instrument(skip_all, err)]
pub async fn build_roman_alerts(
    survey: &Survey,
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

        let photometry = roman_photometry(survey, &alert.prv_candidates, &alert.fp_hists);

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
            survey: survey.clone(),
            survey_matches: alert.survey_matches.unwrap_or_default().to_survey_matches(),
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
    survey: &Survey,
    filter_pipeline: &Vec<serde_json::Value>,
    permissions: &HashMap<Survey, Vec<i32>>,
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
    // Those that the fields above it are made of too.
    let mut aux_fields = Document::new();
    let allowed = match SURVEYS_REQUIRING_PERMISSIONS.contains(survey) {
        true => Some(permissions.get(survey).cloned().unwrap_or_default()),
        false => None,
    };
    let light_curve = |single: &str, stacked: &str| {
        let points = |field: &str| {
            let allowed = allowed.as_ref();
            fetch_timeseries_op(
                &format!("aux.{field}"),
                "candidate.jd",
                365,
                allowed.map(|ids| vec![doc! { "$in": ["$$x.programid", ids] }]),
            )
        };
        own_light_curve(points(single), points(stacked))
    };

    if use_prv_candidates_index.is_some() {
        aux_add_fields.insert(
            "prv_candidates".to_string(),
            light_curve("prv_candidates", "stack_candidates"),
        );
        aux_fields.insert("stack_candidates", 1);
    }
    if use_fp_hists_index.is_some() {
        aux_add_fields.insert(
            "fp_hists".to_string(),
            light_curve("fp_hists", "stack_fp_hists"),
        );
        aux_fields.insert("stack_fp_hists", 1);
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
                "microlensing_fit": 1,
                "coordinates": 1,
            }
        },
    ];
    if let Some(ids) = &allowed {
        pipeline.push(doc! { "$match": { "candidate.programid": { "$in": ids } } });
    }

    let mut insert_aux_pipeline = insert_aux_pipeline;
    for i in 0..filter_pipeline.len() {
        let x = mongodb::bson::to_document(&filter_pipeline[i])?;

        if insert_aux_pipeline && i == insert_aux_index {
            aux_fields.extend(aux_add_fields.clone());
            pipeline.push(aux_lookup(&format!("{survey}_alerts_aux"), &aux_fields));
            pipeline.push(doc! {
                "$addFields": &aux_add_fields
            });
            insert_aux_pipeline = false; // only insert once
        }

        pipeline.push(x);
    }
    Ok(pipeline)
}

pub struct RapidFilterWorker<S: RapidSurvey> {
    alert_pipeline: Vec<Document>,
    alert_collection: mongodb::Collection<Document>,
    alert_cutout_storage: CutoutStorage,
    filter_collection: mongodb::Collection<Filter>,
    input_queue: String,
    output_topic: String,
    filter_ids: Option<Vec<String>>,
    filters: Vec<LoadedFilter>,
    watchlist_projections: HashMap<String, Document>,
    _survey: PhantomData<S>,
}

pub type RomanFilterWorker = RapidFilterWorker<Roman>;
pub type JwstFilterWorker = RapidFilterWorker<Jwst>;
pub type ZtfSkydiffFilterWorker = RapidFilterWorker<ZtfSkydiff>;

#[async_trait::async_trait]
impl<S: RapidSurvey> FilterWorker for RapidFilterWorker<S> {
    #[instrument(err)]
    async fn new(
        config_path: &str,
        filter_ids: Option<Vec<String>>,
    ) -> Result<Self, FilterWorkerError> {
        let config = AppConfig::from_path(config_path)?;
        let db: mongodb::Database = config.build_db().await?;
        let alert_collection = db.collection(&format!("{}_alerts", S::SURVEY));
        let filter_collection = db.collection("filters");
        let alert_cutout_storage = config.build_cutout_storage(&S::SURVEY).await?;

        let input_queue = format!("{}_alerts_filter_queue", S::SURVEY);
        let output_topic = format!("{}_alerts_results", S::SURVEY);

        let watchlist_projections = watchlist_projections(&config, &S::SURVEY);
        let filters = build_loaded_filters(
            &filter_ids,
            &S::SURVEY,
            &filter_collection,
            &watchlist_projections,
        )
        .await?;

        Ok(RapidFilterWorker {
            alert_pipeline: create_roman_filter_alert_pipeline(&S::SURVEY),
            alert_collection,
            alert_cutout_storage,
            filter_collection,
            input_queue,
            output_topic,
            filter_ids,
            filters,
            watchlist_projections,
            _survey: PhantomData,
        })
    }

    async fn refresh_filters(&mut self) -> Result<(), FilterWorkerError> {
        info!("refreshing {} filters from database", S::SURVEY);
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
            record_filter_result(&S::SURVEY, filter, out_documents.len(), candids.len());
            debug!(
                "{}/{} {} alerts passed filter {}",
                out_documents.len(),
                candids.len(),
                S::SURVEY,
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
            &S::SURVEY,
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
