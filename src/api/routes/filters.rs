use crate::{
    alert::{
        ArgusAliases, ArgusPhotometry, AskapAliases, AskapCandidate, DecamAliases, DecamCandidate,
        DecamForcedPhot, LsstAliases, LsstCandidate, LsstForcedPhot, RomanAliases, RomanCandidate,
        RomanForcedPhot, RomanSsMatch, SpectraAliases, SpectrumCandidate, WinterAliases,
        WinterCandidate, WinterPrvCandidate, ZtfAliases, ZtfCandidate, ZtfForcedPhot,
        ZtfPrvCandidate, ARGUS_SCHEMA,
    },
    api::{
        catalogs::{catalog_accessible, WATCHLIST_PREFIX},
        filters::{doc2json, SortOrder},
        models::response,
        routes::users::User,
    },
    conf::{AppConfig, CatalogXmatchConfig, FilterWorkerConfig},
    enrichment::{
        ArgusAlertProperties, AskapAlertProperties, DecamAlertProperties, JwstAlertProperties,
        LsstAlertProperties, RomanAlertProperties, SpectraAlertProperties, WinterAlertProperties,
        ZtfAlertClassifications, ZtfAlertProperties,
    },
    filter::{
        build_filter_pipeline, find_unknown_field,
        simulation::{
            simulate_filter, SimulatedLightcurve, SimulatedLightcurveResult, SIMULATED_SURVEYS,
        },
        uses_field_in_filter, DocumentShape, Filter, FilterError, FilterVersion,
        SURVEYS_REQUIRING_PERMISSIONS,
    },
    utils::{
        db::{count_alerts_in_jd_window, mongify},
        enums::Survey,
        host::HostGalaxyAssociation,
    },
};

/// Validates that a watchlist binding on a filter is well-formed and authorized:
/// - the name starts with `watchlist_`
/// - the catalog exists as a Mongo collection AND the user has access (admins bypass)
/// - the catalog is configured for crossmatch on this survey (so it will actually be enriched)
async fn validate_watchlist(
    db: &Database,
    watchlist: &str,
    survey: &Survey,
    user: &User,
    config: &AppConfig,
) -> Result<(), String> {
    if !watchlist.starts_with(WATCHLIST_PREFIX) {
        return Err(format!(
            "watchlist catalog name must start with '{}'",
            WATCHLIST_PREFIX
        ));
    }
    if !catalog_accessible(db, watchlist, user, config).await {
        return Err(format!(
            "watchlist '{}' does not exist or is not accessible to the user",
            watchlist
        ));
    }
    let configured = config
        .crossmatch
        .get(survey)
        .map(|cats| cats.iter().any(|c| c.catalog == watchlist))
        .unwrap_or(false);
    if !configured {
        return Err(format!(
            "watchlist '{}' is not configured for crossmatch on survey {:?}.",
            watchlist, survey
        ));
    }
    Ok(())
}

use crate::api::limits::{large_query_slot, next_result};
use crate::utils::moc::{
    credible_volume_to_2d_moc, moc_from_ascii, moc_hpx_stage, parse_3d_skymap_bytes,
    CredibleVolumeIndex, LIGO3dskymap,
};
use crate::utils::skymap_search::credible_level_at;
use actix_web::{delete, get, patch, post, web, HttpResponse};
use apache_avro::AvroSchema;
use apache_avro_macros::serdavro;
use base64::prelude::{Engine, BASE64_STANDARD};
use flare::Time;
use futures::stream::{StreamExt, TryStreamExt};
use mongodb::{
    bson::{doc, Bson, Document},
    Collection, Database,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::vec;
use utoipa::ToSchema;
use uuid::Uuid;

#[derive(serde::Deserialize, serde::Serialize, Clone, ToSchema)]
pub struct FilterPublic {
    #[serde(rename(serialize = "id", deserialize = "_id"))]
    pub id: String,
    pub name: String,
    pub description: Option<String>,
    pub permissions: HashMap<Survey, Vec<i32>>,
    pub user_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub watchlist: Option<String>,
    pub survey: Survey,
    pub active: bool,
    pub active_fid: String,
    pub fv: Vec<FilterVersion>,
    created_at: f64,
    updated_at: f64,
}

impl From<Filter> for FilterPublic {
    fn from(filter: Filter) -> Self {
        Self {
            id: filter.id,
            name: filter.name,
            description: filter.description,
            permissions: filter.permissions,
            user_id: filter.user_id,
            watchlist: filter.watchlist,
            survey: filter.survey,
            active: filter.active,
            active_fid: filter.active_fid,
            fv: filter.fv,
            created_at: filter.created_at,
            updated_at: filter.updated_at,
        }
    }
}

async fn run_test_pipeline(
    db: web::Data<Database>,
    catalog: &Survey,
    mut pipeline: Vec<Document>,
) -> Result<(), FilterError> {
    let collection: Collection<Document> = db.collection(format!("{}_alerts", catalog).as_str());
    // get the latest candid from the alerts collection
    let result = collection
        .find_one(doc! {})
        .projection(doc! { "_id": 1 })
        .sort(doc! { "candidate.jd": -1 })
        .await?;
    let candid = match result {
        Some(doc) => match doc.get_i64("_id").ok() {
            Some(id) => Some(id),
            None => {
                return Err(FilterError::FilterExecutionError(
                    "Document missing _id field or _id is not an i64. Could not determine latest candid.".to_string(),
                ));
            }
        },
        None => None,
    };
    if let Some(candid) = candid {
        match pipeline.get_mut(0) {
            Some(first_stage) => {
                if first_stage.get("$match").is_none() {
                    return Err(FilterError::InvalidFilterPipeline(
                        "first stage of pipeline must be a $match stage".to_string(),
                    ));
                }
                first_stage.insert("$match", doc! { "_id": candid });
            }
            None => {
                return Err(FilterError::InvalidFilterPipeline(
                    "pipeline must have at least one stage".to_string(),
                ));
            }
        }
    }
    match collection.aggregate(pipeline).await {
        Ok(_) => Ok(()),
        Err(e) => Err(FilterError::FilterExecutionError(format!(
            "failed to run test filter on alert with candid {:?}: {}",
            candid, e
        ))),
    }
}

fn reject_unknown_fields(
    pipeline: &[serde_json::Value],
    survey: &Survey,
    catalogs: &[CatalogXmatchConfig],
) -> Result<(), FilterError> {
    let document =
        DocumentShape::filter_document(&serde_json::json!(filter_schema(survey)), catalogs);
    match find_unknown_field(pipeline, &document) {
        Some(path) => Err(FilterError::InvalidFilterPipeline(format!(
            "`{path}` is not in the {survey} filter schema or its crossmatch catalogs: \
             it always reads as null, so a cut on it lets every alert through or none."
        ))),
        None => Ok(()),
    }
}

async fn build_and_test_filter_version(
    db: web::Data<Database>,
    survey: &Survey,
    pipeline: &Vec<serde_json::Value>,
    permissions: &HashMap<Survey, Vec<i32>>,
    catalogs: &[CatalogXmatchConfig],
) -> Result<(), FilterError> {
    reject_unknown_fields(pipeline, survey, catalogs)?;
    let test_pipeline = build_filter_pipeline(pipeline, permissions, survey).await?;
    run_test_pipeline(db, survey, test_pipeline).await
}

const REFERENCE_LOOKBACK_NIGHTS: i64 = 365;

/// Validate that activating this filter is safe by running it against the
/// reference observing nights and ensuring the filter does not match more than
/// `max_match_rate` percent of the alerts the filter has access to on those nights.
async fn validate_filter_activation(
    db: &Database,
    config: &FilterWorkerConfig,
    survey: &Survey,
    pipeline: &Vec<serde_json::Value>,
    permissions: &HashMap<Survey, Vec<i32>>,
) -> Result<(), String> {
    let (min_alerts, max_match_rate) = match (config.reference_min_alerts, config.max_match_rate) {
        (Some(min), Some(rate)) => (min, rate),
        _ => {
            return Err(format!(
                "filter activation validation is not supported for survey {}",
                survey
            ));
        }
    };

    // The user's accessible alerts are restricted by permissions on surveys that
    // expose multiple program streams (ZTF). Surveys without programid (LSST)
    // pass None, counting all alerts for the night.
    let permission_programids: Option<Vec<i32>> = if SURVEYS_REQUIRING_PERMISSIONS.contains(survey)
    {
        match permissions.get(survey) {
            Some(p) if !p.is_empty() => Some(p.clone()),
            _ => {
                return Err(format!(
                    "filter has no permissions defined for survey {}",
                    survey
                ));
            }
        }
    } else {
        None
    };
    let now = chrono::Utc::now();
    let mut nights = Vec::new();
    for days_ago in 0..REFERENCE_LOOKBACK_NIGHTS {
        let night = now.date_naive() - chrono::Duration::days(days_ago);
        if survey.night_window(&night).1 > now {
            continue;
        }
        let (start_jd, end_jd) = survey.night_jd_window(&night);
        let count = count_alerts_in_jd_window(db, survey, start_jd, end_jd, None)
            .await
            .map_err(|e| format!("failed to count {} alerts on {}: {}", survey, night, e))?;
        if count >= min_alerts {
            nights.push((night, start_jd, end_jd));
            if nights.len() == config.reference_nights as usize {
                break;
            }
        }
    }
    let (latest, oldest) = match (nights.first(), nights.last()) {
        (Some(latest), Some(oldest)) => (latest.0, oldest.0),
        _ => return Ok(()),
    };
    let period = if nights.len() == 1 {
        format!("reference night {}", latest)
    } else {
        format!(
            "{} reference nights from {} to {}",
            nights.len(),
            oldest,
            latest
        )
    };

    let pid_slice = permission_programids.as_deref();
    let mut total = 0;
    for &(_, start_jd, end_jd) in &nights {
        total += count_alerts_in_jd_window(db, survey, start_jd, end_jd, pid_slice)
            .await
            .map_err(|e| format!("failed to count alerts for {}: {}", period, e))?;
    }
    if total == 0 {
        return Err(if pid_slice.is_some() {
            format!(
                "no {} alerts accessible with the given permissions on {}; cannot validate filter activation",
                survey, period
            )
        } else {
            format!(
                "no {} alerts on {}; cannot validate filter activation",
                survey, period
            )
        });
    }

    let mut test_pipeline = build_filter_pipeline(pipeline, permissions, survey)
        .await
        .map_err(|e| e.to_string())?;
    let jd_windows: Vec<Document> = nights
        .iter()
        .map(|&(_, start_jd, end_jd)| doc! { "candidate.jd": { "$gte": start_jd, "$lt": end_jd } })
        .collect();
    let mut match_stage = doc! { "$or": jd_windows };
    if let Some(pids) = permission_programids.as_ref() {
        match_stage.insert("candidate.programid", doc! { "$in": pids });
    }
    match test_pipeline.get_mut(0) {
        Some(first_stage) if first_stage.get("$match").is_some() => {
            first_stage.insert("$match", match_stage);
        }
        _ => return Err("filter pipeline must start with a $match stage".to_string()),
    }
    test_pipeline.push(doc! { "$count": "count" });

    let collection: Collection<Document> = db.collection(&format!("{}_alerts", survey));
    let mut cursor = collection
        .aggregate(test_pipeline)
        .await
        .map_err(|e| format!("failed to run filter on {}: {}", period, e))?;
    let matched = match cursor.next().await {
        Some(Ok(doc)) => match doc.get("count") {
            Some(mongodb::bson::Bson::Int32(c)) => *c as i64,
            Some(mongodb::bson::Bson::Int64(c)) => *c,
            _ => 0,
        },
        Some(Err(e)) => return Err(format!("failed to read filter result count: {}", e)),
        None => 0,
    };

    let max_allowed = (total as f64 * max_match_rate as f64 / 100.0) as i64;
    if matched > max_allowed {
        return Err(format!(
            "filter matched {} of {} {} alerts ({:.1}%) on {}, which exceeds the {}% limit",
            matched,
            total,
            survey,
            (matched as f64 / total as f64) * 100.0,
            period,
            max_match_rate,
        ));
    }
    Ok(())
}

#[derive(serde::Deserialize, Clone, ToSchema)]
struct FilterVersionPost {
    pipeline: Vec<serde_json::Value>,
    changelog: Option<String>,
    set_as_active: Option<bool>,
}

/// Create a new version for a filter
#[utoipa::path(
    post,
    path = "/filters/{filter_id}/versions",
    request_body = FilterVersionPost,
    responses(
        (status = 200, description = "Filter version added successfully"),
        (status = 400, description = "Invalid filter submitted"),
        (status = 500, description = "Internal server error")
    ),
    tags=["Filters"]
)]
#[post("/filters/{filter_id}/versions")]
pub async fn post_filter_version(
    db: web::Data<Database>,
    config: web::Data<AppConfig>,
    filter_id: web::Path<String>,
    body: web::Json<FilterVersionPost>,
    current_user: Option<web::ReqData<User>>,
) -> HttpResponse {
    let current_user = match current_user {
        Some(user) => user,
        None => {
            return HttpResponse::Unauthorized().body("Unauthorized");
        }
    };

    let filter_id = filter_id.into_inner();
    let collection: Collection<Filter> = db.collection("filters");
    let filter = match collection.find_one(doc! {"_id": filter_id.clone()}).await {
        Ok(Some(filter)) => filter,
        Ok(None) => {
            return response::not_found(&format!("filter with id {} does not exist", filter_id));
        }
        Err(e) => {
            return response::internal_error(&format!(
                "failed to find filter with id {}. error: {}",
                &filter_id, e
            ));
        }
    };
    if filter.user_id != current_user.id && !current_user.is_admin {
        return response::forbidden("only the filter owner or an admin can modify a filter");
    }

    let survey = filter.survey;
    let permissions = filter.permissions.clone();
    let new_pipeline = body.pipeline.clone();

    // Test the filter to ensure it works
    let catalogs = config
        .crossmatch
        .get(&survey)
        .map(Vec::as_slice)
        .unwrap_or_default();
    match build_and_test_filter_version(db.clone(), &survey, &new_pipeline, &permissions, catalogs)
        .await
    {
        Ok(()) => {}
        Err(e) => {
            return response::bad_request(&format!(
                "Invalid filter submitted, filter test failed with error: {}",
                e
            ));
        }
    }

    let set_as_active = body.set_as_active.unwrap_or(true);
    // If this version is going to immediately replace an active filter,
    // re-run the activation check on the new pipeline
    if set_as_active && filter.active {
        let filter_config = match config.workers.get(&survey).map(|w| &w.filter) {
            Some(c) => c,
            None => {
                return response::internal_error(&format!(
                    "no worker config defined for survey {}",
                    survey
                ));
            }
        };
        if let Err(e) =
            validate_filter_activation(&db, filter_config, &survey, &new_pipeline, &permissions)
                .await
        {
            return response::bad_request(&e);
        }
    }

    let new_pipeline_id = Uuid::new_v4().to_string();
    let mut fv_update = doc! {
        "fid": &new_pipeline_id,
        "pipeline": serde_json::to_string(&new_pipeline).unwrap(),
        "created_at": Time::now().to_jd(),
    };
    if let Some(changelog) = body.changelog.clone() {
        fv_update.insert("changelog", changelog);
    }
    let mut update_doc = doc! {
        "$push": {
            "fv": fv_update
        },
    };
    if set_as_active {
        update_doc.insert("$set", doc! { "active_fid": &new_pipeline_id });
    }
    let update_result = collection
        .update_one(doc! {"_id": filter_id.clone()}, update_doc)
        .await;
    match update_result {
        Ok(_) => response::ok(
            &format!(
                "successfully added new version {} to filter id: {}",
                &new_pipeline_id, &filter_id
            ),
            serde_json::json!({"fid": new_pipeline_id}),
        ),
        Err(e) => response::internal_error(&format!(
            "failed to add new version to filter. error: {}",
            e
        )),
    }
}

#[derive(serde::Deserialize, Clone, ToSchema)]
pub struct FilterPost {
    pub name: String,
    pub description: Option<String>,
    pub pipeline: Vec<serde_json::Value>,
    pub permissions: HashMap<Survey, Vec<i32>>,
    pub survey: Survey,
    /// Optional watchlist catalog name. Must start with "watchlist_", be present in
    /// the crossmatch config for the survey, and be granted to the requesting user.
    #[serde(default)]
    pub watchlist: Option<String>,
}

/// Create a new filter
#[utoipa::path(
    post,
    path = "/filters",
    request_body = FilterPost,
    responses(
        (status = 200, description = "Filter created successfully", body = FilterPublic),
        (status = 400, description = "Invalid filter submitted"),
        (status = 500, description = "Internal server error")
    ),
    tags=["Filters"]
)]
#[post("/filters")]
pub async fn post_filter(
    db: web::Data<Database>,
    config: web::Data<AppConfig>,
    body: web::Json<FilterPost>,
    current_user: Option<web::ReqData<User>>,
) -> HttpResponse {
    let current_user = match current_user {
        Some(user) => user,
        None => {
            return HttpResponse::Unauthorized().body("Unauthorized");
        }
    };
    let body = body.clone();

    let survey = body.survey;
    let permissions = body.permissions;
    if permissions.get(&survey).is_none() && SURVEYS_REQUIRING_PERMISSIONS.contains(&survey) {
        return response::bad_request(&format!(
            "Filters running on survey {:?} must have permissions defined for that survey",
            survey
        ));
    }
    if let Some(ref watchlist) = body.watchlist {
        if let Err(msg) = validate_watchlist(&db, watchlist, &survey, &current_user, &config).await
        {
            return response::bad_request(&msg);
        }
    }
    let pipeline = body.pipeline;

    // Test the filter to ensure it works
    let catalogs = config
        .crossmatch
        .get(&survey)
        .map(Vec::as_slice)
        .unwrap_or_default();
    match build_and_test_filter_version(db.clone(), &survey, &pipeline, &permissions, catalogs)
        .await
    {
        Ok(()) => {}
        Err(e) => {
            return response::bad_request(&format!(
                "Invalid filter submitted, filter test failed with error: {}",
                e
            ));
        }
    }

    // Save filter to database
    let filter_id = Uuid::new_v4().to_string();
    let filter_version: String = Uuid::new_v4().to_string();
    let filter_collection: Collection<Filter> = db.collection("filters");
    // Pipeline needs to be a string
    let pipeline_json = match serde_json::to_string(&pipeline) {
        Ok(json) => json,
        Err(e) => {
            return response::internal_error(&format!(
                "failed to serialize filter pipeline to JSON. error: {}",
                e
            ));
        }
    };
    let now = Time::now().to_jd();
    let filter = Filter {
        name: body.name,
        description: body.description,
        permissions,
        survey,
        id: filter_id,
        user_id: current_user.id.clone(),
        watchlist: body.watchlist,
        active: false,
        active_fid: filter_version.clone(),
        fv: vec![FilterVersion {
            fid: filter_version,
            pipeline: pipeline_json,
            changelog: None,
            created_at: now,
        }],
        created_at: now,
        updated_at: now,
    };
    match filter_collection.insert_one(&filter).await {
        Ok(_) => response::ok_ser(
            "successfully created new filter",
            FilterPublic::from(filter),
        ),
        Err(e) => response::internal_error(&format!(
            "failed to insert filter into database. error: {}",
            e
        )),
    }
}

// we want a PATCH, that lets a user change fields like active, active_fid, permissions
#[derive(serde::Deserialize, Clone, ToSchema)]
struct FilterPatch {
    name: Option<String>,
    description: Option<String>,
    active: Option<bool>,
    active_fid: Option<String>,
    permissions: Option<HashMap<Survey, Vec<i32>>>,
    #[serde(default)]
    skip_validation: bool,
}
/// Update a filter's metadata
#[utoipa::path(
    patch,
    path = "/filters/{filter_id}",
    request_body = FilterPatch,
    responses(
        (status = 200, description = "Filter updated successfully", body = FilterPublic),
        (status = 400, description = "Invalid filter update submitted"),
        (status = 500, description = "Internal server error")
    ),
    tags=["Filters"]
)]
#[patch("/filters/{filter_id}")]
pub async fn patch_filter(
    db: web::Data<Database>,
    config: web::Data<AppConfig>,
    filter_id: web::Path<String>,
    body: web::Json<FilterPatch>,
    current_user: Option<web::ReqData<User>>,
) -> HttpResponse {
    let current_user = match current_user {
        Some(user) => user,
        None => {
            return HttpResponse::Unauthorized().body("Unauthorized");
        }
    };

    let filter_id = filter_id.into_inner();
    let collection: Collection<Filter> = db.collection("filters");
    let filter = match collection.find_one(doc! {"_id": filter_id.clone()}).await {
        Ok(Some(filter)) => filter,
        Ok(None) => {
            return response::not_found(&format!("filter with id {} does not exist", filter_id));
        }
        Err(e) => {
            return response::internal_error(&format!(
                "failed to find filter with id {}. error: {}",
                &filter_id, e
            ));
        }
    };
    if filter.user_id != current_user.id && !current_user.is_admin {
        return response::forbidden("only the filter owner or an admin can modify a filter");
    }

    let mut update_doc = Document::new();
    if let Some(name) = body.name.clone() {
        if !name.is_empty() {
            update_doc.insert("name", name);
        }
    }
    if let Some(description) = body.description.clone() {
        if !description.is_empty() {
            update_doc.insert("description", description);
        }
    }
    if let Some(active) = body.active {
        update_doc.insert("active", active);
    }
    let new_active_fid = if let Some(active_fid) = body.active_fid.clone() {
        // Ensure the fid exists in the filter versions
        if !filter.fv.iter().any(|fv| fv.fid == active_fid) {
            return response::bad_request(
                "active_fid must be one of the existing filter version IDs",
            );
        }
        update_doc.insert("active_fid", active_fid.clone());
        Some(active_fid)
    } else {
        None
    };
    if let Some(permissions) = body.permissions.clone() {
        if permissions.get(&filter.survey).is_none()
            && SURVEYS_REQUIRING_PERMISSIONS.contains(&filter.survey)
        {
            return response::bad_request(&format!(
                "Filters running on survey {:?} must have permissions defined for that survey",
                filter.survey
            ));
        }
        update_doc.insert("permissions", mongify(&permissions));
    }
    if update_doc.is_empty() {
        return response::bad_request("no valid fields to update");
    }

    // If the filter is currently active or will be set to active,
    // and the pipeline or permissions are changing, run the activation check to ensure
    // the filter is not too permissive.
    let will_be_active = body.active.unwrap_or(filter.active);
    let exec_changed = (body.active == Some(true) && !filter.active)
        || new_active_fid.is_some()
        || body.permissions.is_some();
    if will_be_active && exec_changed && !body.skip_validation {
        let active_fid = new_active_fid
            .as_deref()
            .unwrap_or(filter.active_fid.as_str());
        let active_version = match filter.fv.iter().find(|fv| fv.fid == active_fid) {
            Some(fv) => fv,
            None => {
                return response::internal_error(&format!(
                    "filter {} has no version matching active_fid {}",
                    filter_id, active_fid
                ));
            }
        };
        let pipeline =
            match serde_json::from_str::<Vec<serde_json::Value>>(&active_version.pipeline) {
                Ok(p) => p,
                Err(e) => {
                    return response::internal_error(&format!(
                        "failed to parse stored filter pipeline: {}",
                        e
                    ));
                }
            };
        let permissions = body
            .permissions
            .clone()
            .unwrap_or(filter.permissions.clone());
        let filter_config = match config.workers.get(&filter.survey).map(|w| &w.filter) {
            Some(c) => c,
            None => {
                return response::internal_error(&format!(
                    "no worker config defined for survey {}",
                    filter.survey
                ));
            }
        };
        if let Err(e) =
            validate_filter_activation(&db, filter_config, &filter.survey, &pipeline, &permissions)
                .await
        {
            return response::bad_request(&e);
        }
    }

    update_doc.insert("updated_at", Time::now().to_jd());
    let update_result = collection
        .update_one(doc! {"_id": filter_id.clone()}, doc! {"$set": update_doc})
        .await;
    match update_result {
        Ok(_) => response::ok_no_data(&format!("successfully updated filter id: {}", &filter_id)),
        Err(e) => response::internal_error(&format!("failed to update filter. error: {}", e)),
    }
}

#[derive(serde::Deserialize)]
struct ValidateFilterQuery {
    fid: Option<String>,
}

/// Validate a filter version for activation without changing state
#[utoipa::path(
    post,
    path = "/filters/{filter_id}/validate",
    params(
        ("filter_id" = String, Path, description = "ID of the filter to validate"),
        ("fid" = Option<String>, Query, description = "Version to validate (defaults to the active_fid)")
    ),
    responses(
        (status = 200, description = "Validation result (passed true/false)", body = serde_json::Value),
        (status = 400, description = "Invalid request"),
        (status = 500, description = "Internal server error")
    ),
    tags=["Filters"]
)]
#[post("/filters/{filter_id}/validate")]
pub async fn validate_filter(
    db: web::Data<Database>,
    config: web::Data<AppConfig>,
    filter_id: web::Path<String>,
    query: web::Query<ValidateFilterQuery>,
    current_user: Option<web::ReqData<User>>,
) -> HttpResponse {
    let current_user = match current_user {
        Some(user) => user,
        None => return HttpResponse::Unauthorized().body("Unauthorized"),
    };
    let filter_id = filter_id.into_inner();
    let collection: Collection<Filter> = db.collection("filters");
    let filter = match collection.find_one(doc! {"_id": filter_id.clone()}).await {
        Ok(Some(filter)) => filter,
        Ok(None) => {
            return response::not_found(&format!("filter with id {} does not exist", filter_id));
        }
        Err(e) => {
            return response::internal_error(&format!(
                "failed to find filter with id {}. error: {}",
                &filter_id, e
            ));
        }
    };
    if filter.user_id != current_user.id && !current_user.is_admin {
        return response::forbidden("only the filter owner or an admin can validate a filter");
    }

    let fid = query
        .fid
        .clone()
        .unwrap_or_else(|| filter.active_fid.clone());
    let version = match filter.fv.iter().find(|fv| fv.fid == fid) {
        Some(v) => v,
        None => {
            return response::bad_request(&format!(
                "filter {} has no version matching fid {}",
                filter_id, fid
            ));
        }
    };
    let pipeline = match serde_json::from_str::<Vec<serde_json::Value>>(&version.pipeline) {
        Ok(p) => p,
        Err(e) => {
            return response::internal_error(&format!(
                "failed to parse stored filter pipeline: {}",
                e
            ));
        }
    };
    let filter_config = match config.workers.get(&filter.survey).map(|w| &w.filter) {
        Some(c) => c,
        None => {
            return response::internal_error(&format!(
                "no worker config defined for survey {}",
                filter.survey
            ));
        }
    };

    match validate_filter_activation(
        &db,
        filter_config,
        &filter.survey,
        &pipeline,
        &filter.permissions,
    )
    .await
    {
        Ok(()) => response::ok(
            &format!("filter version {} passed activation validation", fid),
            serde_json::json!({ "fid": fid, "passed": true }),
        ),
        Err(message) => response::ok(
            &format!("filter version {} did not pass activation validation", fid),
            serde_json::json!({ "fid": fid, "passed": false, "message": message }),
        ),
    }
}

/// Get multiple filters
#[utoipa::path(
    get,
    path = "/filters",
    responses(
        (status = 200, description = "Filters retrieved successfully", body = [FilterPublic]),
        (status = 500, description = "Internal server error")
    ),
    tags=["Filters"]
)]
#[get("/filters")]
pub async fn get_filters(
    db: web::Data<Database>,
    current_user: Option<web::ReqData<User>>,
) -> HttpResponse {
    let current_user = match current_user {
        Some(user) => user,
        None => {
            return HttpResponse::Unauthorized().body("Unauthorized");
        }
    };

    let filter_collection: Collection<FilterPublic> = db.collection("filters");
    let filter_query = if current_user.is_admin {
        doc! {}
    } else {
        doc! { "user_id": &current_user.id }
    };
    let filters = filter_collection.find(filter_query).await;

    match filters {
        Ok(mut cursor) => {
            let mut filter_list = Vec::<FilterPublic>::new();
            while let Some(filter_in_db) = cursor.next().await {
                match filter_in_db {
                    Ok(filter) => {
                        filter_list.push(filter);
                    }
                    Err(e) => {
                        return response::internal_error(&format!("error reading filter: {}", e));
                    }
                }
            }
            response::ok_ser("retrieved filters successfully", filter_list)
        }
        Err(e) => response::internal_error(&format!("failed to query filters: {}", e)),
    }
}

/// Get a single filter
#[utoipa::path(
    get,
    path = "/filters/{filter_id}",
    responses(
        (status = 200, description = "Filter retrieved successfully", body = FilterPublic),
        (status = 404, description = "Filter not found"),
        (status = 500, description = "Internal server error")
    ),
    tags=["Filters"]
)]
#[get("/filters/{filter_id}")]
pub async fn get_filter(
    db: web::Data<Database>,
    path: web::Path<String>,
    current_user: Option<web::ReqData<User>>,
) -> HttpResponse {
    let current_user = match current_user {
        Some(user) => user,
        None => {
            return HttpResponse::Unauthorized().body("Unauthorized");
        }
    };

    let filter_id = path.into_inner();
    let filter_query = if current_user.is_admin {
        doc! { "_id": &filter_id }
    } else {
        doc! { "_id": &filter_id, "user_id": &current_user.id }
    };
    let filter_collection: Collection<FilterPublic> = db.collection("filters");

    match filter_collection.find_one(filter_query).await {
        Ok(Some(filter)) => response::ok_ser("retrieved filter successfully", filter),
        Ok(None) => response::not_found(&format!("filter with id {} does not exist", filter_id)),
        Err(e) => response::internal_error(&format!("failed to query filter: {}", e)),
    }
}

/// Delete a filter
#[utoipa::path(
    delete,
    path = "/filters/{filter_id}",
    responses(
        (status = 200, description = "Filter deleted successfully"),
        (status = 404, description = "Filter not found"),
        (status = 500, description = "Internal server error")
    ),
    tags=["Filters"]
)]
#[delete("/filters/{filter_id}")]
pub async fn delete_filter(
    db: web::Data<Database>,
    path: web::Path<String>,
    current_user: Option<web::ReqData<User>>,
) -> HttpResponse {
    let current_user = match current_user {
        Some(user) => user,
        None => {
            return HttpResponse::Unauthorized().body("Unauthorized");
        }
    };

    let filter_id = path.into_inner();
    let filter_query = if current_user.is_admin {
        doc! { "_id": &filter_id }
    } else {
        doc! { "_id": &filter_id, "user_id": &current_user.id }
    };
    let filter_collection: Collection<Filter> = db.collection("filters");

    match filter_collection.delete_one(filter_query).await {
        Ok(result) if result.deleted_count > 0 => response::ok_no_data(&format!(
            "filter with id {} deleted successfully",
            filter_id
        )),
        Ok(_) => response::not_found(&format!("filter with id {} does not exist", filter_id)),
        Err(e) => response::internal_error(&format!("failed to delete filter: {}", e)),
    }
}

/// Documents the count endpoint will score before giving up, so a wide
/// localization cannot pull an unbounded set into memory.
const CREDIBLE_LEVEL_COUNT_CAP: usize = 50_000;

/// Documents scored per round trip. Scoring costs two queries whatever the batch
/// size, so this trades a few wasted rows against a round trip per alert.
const CREDIBLE_LEVEL_BATCH: usize = 500;

/// Why a localization cannot be used.
///
/// Separate from the response so the parse, which is slow CPU work, can run on
/// a blocking thread: `HttpResponse` is not `Send`.
#[derive(Debug)]
enum SkymapRegionError {
    BadRequest(String),
    Internal(String),
}

impl From<SkymapRegionError> for HttpResponse {
    fn from(e: SkymapRegionError) -> Self {
        match e {
            SkymapRegionError::BadRequest(m) => response::bad_request(&m),
            SkymapRegionError::Internal(m) => response::internal_error(&m),
        }
    }
}

/// The localization to score against, and the region to search inside it.
struct SkymapRegion {
    skymap: Box<LIGO3dskymap>,
    idx: CredibleVolumeIndex,
    credible_level: f64,
    conditions: mongodb::bson::Array,
}

/// Build the search region from a localization, or `Ok(None)` when none is given.
///
/// The MOC is an over-approximation of the credible volume, so it narrows the
/// query and [`credible_level_at`] still decides each alert.
fn skymap_region(
    skymap_fits_base64: Option<String>,
    credible_level: Option<f64>,
) -> Result<Option<SkymapRegion>, SkymapRegionError> {
    use SkymapRegionError::{BadRequest, Internal};
    let Some(encoded) = skymap_fits_base64 else {
        return Ok(None);
    };
    let credible_level = credible_level.unwrap_or(0.9);
    if !(0.0..=1.0).contains(&credible_level) {
        return Err(BadRequest("credible_level must be in [0, 1]".to_string()));
    }
    let bytes = BASE64_STANDARD
        .decode(encoded)
        .map_err(|e| BadRequest(format!("invalid base64 in skymap_fits_base64: {e}")))?;
    let skymap = parse_3d_skymap_bytes(&bytes).map_err(|e| {
        BadRequest(format!(
            "a distance-aware (3D) skymap is required to score a credible level: {e}"
        ))
    })?;
    let idx = CredibleVolumeIndex::build(&skymap, 200);
    let moc = credible_volume_to_2d_moc(&skymap, &idx, credible_level);
    let stage = moc_hpx_stage(&moc).map_err(BadRequest)?;
    let conditions = stage
        .get_document("$match")
        .and_then(|m| m.get_array("$or"))
        .cloned()
        .map_err(|e| Internal(format!("malformed moc stage: {e}")))?;
    Ok(Some(SkymapRegion {
        skymap: Box::new(skymap),
        idx,
        credible_level,
        conditions,
    }))
}

/// Attach each alert's credible level, dropping those outside the region.
///
/// The pipeline's own projection decides what comes back, so the position and
/// cross-matches are re-read here rather than assumed to have survived it. An
/// alert with no host redshift keeps no level and is kept: the MOC has already
/// applied the only test available to it.
async fn score_credible_levels(
    db: &Database,
    survey: &Survey,
    region: &SkymapRegion,
    results: &mut Vec<Document>,
) -> Result<(), String> {
    if results.is_empty() {
        return Ok(());
    }
    // Keyed on the candid rather than the objectId: one document per result
    // instead of every alert the object has, and the position of this epoch
    // rather than an arbitrary one.
    let candids: Vec<i64> = results
        .iter()
        .filter_map(|d| d.get_i64("_id").ok())
        .collect();
    if candids.len() != results.len() {
        return Err(format!(
            "{} of {} results carry no _id, so their credible level cannot be scored; \
             the filter must not project it away",
            results.len() - candids.len(),
            results.len()
        ));
    }

    let alerts: Collection<Document> = db.collection(&format!("{}_alerts", survey));
    let mut positions: HashMap<i64, (String, f64, f64)> = HashMap::new();
    let mut cursor = alerts
        .find(doc! { "_id": { "$in": &candids } })
        .projection(doc! { "objectId": 1, "candidate.ra": 1, "candidate.dec": 1 })
        .await
        .map_err(|e| e.to_string())?;
    while let Some(d) = cursor.try_next().await.map_err(|e| e.to_string())? {
        let (Ok(candid), Ok(object_id), Ok(candidate)) = (
            d.get_i64("_id"),
            d.get_str("objectId"),
            d.get_document("candidate"),
        ) else {
            continue;
        };
        if let (Ok(ra), Ok(dec)) = (candidate.get_f64("ra"), candidate.get_f64("dec")) {
            positions.insert(candid, (object_id.to_string(), ra, dec));
        }
    }

    // Both come off the same aux document, so the host association costs no
    // extra round trip.
    let object_ids: Vec<&String> = positions.values().map(|(id, _, _)| id).collect();
    let aux: Collection<Document> = db.collection(&format!("{}_alerts_aux", survey));
    let mut cross_matches: HashMap<String, Document> = HashMap::new();
    let mut host_galaxies: HashMap<String, Document> = HashMap::new();
    let mut cursor = aux
        .find(doc! { "_id": { "$in": &object_ids } })
        .projection(doc! { "cross_matches": 1, "host_galaxy": 1 })
        .await
        .map_err(|e| e.to_string())?;
    while let Some(d) = cursor.try_next().await.map_err(|e| e.to_string())? {
        let Ok(id) = d.get_str("_id") else { continue };
        if let Ok(cm) = d.get_document("cross_matches") {
            cross_matches.insert(id.to_string(), cm.clone());
        }
        if let Ok(hg) = d.get_document("host_galaxy") {
            host_galaxies.insert(id.to_string(), hg.clone());
        }
    }

    results.retain_mut(|alert| {
        let Ok(candid) = alert.get_i64("_id") else {
            return true;
        };
        let Some((object_id, ra, dec)) = positions.get(&candid) else {
            return true;
        };
        match credible_level_at(
            &region.skymap,
            &region.idx,
            *ra,
            *dec,
            host_galaxies.get(object_id),
            cross_matches.get(object_id),
        ) {
            Some(level) if level <= region.credible_level => {
                alert.insert("credible_level", level);
                true
            }
            Some(_) => false,
            None => true,
        }
    });
    Ok(())
}

/// HEALPix range conditions for a MOC, or the response explaining why it cannot
/// be used. Merged into the leading `$match` rather than prepended as its own
/// stage: a `$match` after the `$project` cannot use the `coordinates.hpx` index.
fn region_conditions(
    moc_ascii: Option<String>,
) -> Result<Option<mongodb::bson::Array>, HttpResponse> {
    let Some(moc_ascii) = moc_ascii else {
        return Ok(None);
    };
    let stage = moc_from_ascii(&moc_ascii)
        .and_then(|moc| moc_hpx_stage(&moc))
        .map_err(|e| response::bad_request(&e))?;
    stage
        .get_document("$match")
        .and_then(|m| m.get_array("$or"))
        .map(|or| Some(or.clone()))
        .map_err(|e| response::internal_error(&format!("malformed moc stage: {e}")))
}

async fn build_test_filter_pipeline(
    survey: &Survey,
    permissions: &HashMap<Survey, Vec<i32>>,
    pipeline: &Vec<serde_json::Value>,
    start_jd: Option<f64>,
    end_jd: Option<f64>,
    object_ids: Option<Vec<String>>,
    candids: Option<Vec<String>>,
    // Region conditions, merged into the leading $match below.
    moc_conditions: Option<mongodb::bson::Array>,
) -> Result<Vec<Document>, FilterError> {
    if SURVEYS_REQUIRING_PERMISSIONS.contains(&survey) && permissions.get(&survey).is_none() {
        return Err(FilterError::InvalidFilterPipeline(format!(
            "Filters running on survey {:?} must have permissions defined for that survey",
            survey
        )));
    }

    // the first stage of test_pipeline is a match stage, we can overwrite it based on the test criteria
    let mut match_stage = Document::new();

    if let (Some(start_jd), Some(end_jd)) = (start_jd, end_jd) {
        if end_jd <= start_jd {
            return Err(FilterError::InvalidFilterPipeline(
                "end_jd cannot be less than or equal to start_jd".to_string(),
            ));
        }
        if end_jd - start_jd > 7.0 {
            return Err(FilterError::InvalidFilterPipeline(
                "JD window for filter test cannot exceed 7.0 JD".to_string(),
            ));
        }
        match_stage.insert("candidate.jd", doc! { "$gte": start_jd, "$lte": end_jd });
    }

    let obj_ids: Vec<String> = object_ids
        .unwrap_or_default()
        .into_iter()
        .filter(|s| !s.is_empty())
        .collect();
    if obj_ids.len() > 1000 {
        return Err(FilterError::InvalidFilterPipeline(
            "maximum of 1000 object_ids allowed for filter test".to_string(),
        ));
    }
    if !obj_ids.is_empty() {
        match_stage.insert("objectId", doc! { "$in": obj_ids });
    }

    let candid_ids: Vec<String> = candids
        .unwrap_or_default()
        .into_iter()
        .filter(|s| !s.is_empty())
        .collect();
    if candid_ids.len() > 100000 {
        return Err(FilterError::InvalidFilterPipeline(
            "maximum of 100000 candids allowed for filter test".to_string(),
        ));
    }
    if !candid_ids.is_empty() {
        let candids_i64: Vec<i64> = candid_ids
            .iter()
            .filter_map(|id| id.parse::<i64>().ok())
            .collect();
        match_stage.insert("_id", doc! { "$in": candids_i64 });
    }

    if match_stage.is_empty() {
        return Err(FilterError::InvalidFilterPipeline(
            "at least one of (start_jd and end_jd), object_ids, or candid_ids must be provided"
                .to_string(),
        ));
    }

    let mut test_pipeline = match build_filter_pipeline(&pipeline, &permissions, &survey).await {
        Ok(p) => p,
        Err(e) => {
            return Err(FilterError::InvalidFilterPipeline(format!(
                "Filter build failed with error: {}",
                e
            )));
        }
    };
    match test_pipeline.get(0) {
        Some(first_stage) => {
            if first_stage.get("$match").is_none() {
                return Err(FilterError::InvalidFilterPipeline(
                    "first stage of pipeline must be a $match stage".to_string(),
                ));
            }
        }
        None => {
            return Err(FilterError::InvalidFilterPipeline(
                "pipeline must have at least one stage".to_string(),
            ));
        }
    }

    if SURVEYS_REQUIRING_PERMISSIONS.contains(&survey) {
        // ZTF's permissions are programids
        match_stage.insert(
            "candidate.programid",
            doc! { "$in": permissions.get(&survey).unwrap() },
        );
    }
    if let Some(or) = moc_conditions {
        match_stage.insert("$or", or);
    }
    test_pipeline[0].insert("$match", match_stage);
    Ok(test_pipeline)
}

#[derive(serde::Deserialize, Clone, ToSchema)]
pub struct FilterTestRequest {
    pub pipeline: Vec<serde_json::Value>,
    /// A MOC in IVOA ASCII form, e.g. `"5/1-3 8 11/1234"`. When present the
    /// region is prepended to `pipeline` as a match stage, so a skymap search
    /// runs the filter's own cuts rather than a separate set. Matched exactly,
    /// by HEALPix range.
    pub moc_ascii: Option<String>,
    /// A LIGO/Virgo/KAGRA localization, base64 FITS. Its credible region is used
    /// as the search region in place of `moc_ascii`, and each returned alert
    /// carries the credible level its position and host distance place it at.
    pub skymap_fits_base64: Option<String>,
    /// Credible level to restrict to, default 0.9.
    pub credible_level: Option<f64>,
    pub permissions: HashMap<Survey, Vec<i32>>,
    pub survey: Survey,
    pub start_jd: Option<f64>,
    pub end_jd: Option<f64>,
    #[schema(max_items = 1000)]
    pub object_ids: Option<Vec<String>>,
    #[schema(max_items = 100000)]
    pub candids: Option<Vec<String>>,
    pub sort_by: Option<String>,
    pub sort_order: Option<SortOrder>,
    pub limit: Option<u32>,
}

#[derive(serde::Serialize, ToSchema)]
pub struct FilterTestResponse {
    pub pipeline: Vec<serde_json::Value>,
    #[schema(value_type = Vec<Object>)]
    pub results: Vec<Document>,
}

impl FilterTestResponse {
    pub fn new(pipeline: Vec<Document>, results: Vec<Document>) -> Self {
        Self {
            pipeline: doc2json(pipeline),
            results,
        }
    }
}

/// Test a filter pipeline
#[utoipa::path(
    post,
    path = "/filters/test",
    request_body = FilterTestRequest,
    responses(
        (status = 200, description = "Filter test executed successfully", body = FilterTestResponse),
        (status = 400, description = "Invalid filter submitted"),
        (status = 500, description = "Internal server error")
    ),
    tags=["Filters"]
)]
#[post("/filters/test")]
pub async fn post_filter_test(
    db: web::Data<Database>,
    body: web::Json<FilterTestRequest>,
    current_user: Option<web::ReqData<User>>,
) -> HttpResponse {
    let _current_user = match current_user {
        Some(user) => user,
        None => {
            return HttpResponse::Unauthorized().body("Unauthorized");
        }
    };
    let _slot = match large_query_slot().await {
        Ok(slot) => slot,
        Err(response) => return response,
    };
    // Taken rather than cloned: a skymap can be most of the 200 MB this route
    // accepts, and every copy of it is held for the life of the request.
    let body = body.into_inner();
    let survey = body.survey;
    let permissions = body.permissions;
    let pipeline = body.pipeline;

    // Off the async thread: parsing a full-resolution skymap would otherwise
    // block every other request sharing it.
    let (encoded, level) = (body.skymap_fits_base64, body.credible_level);
    let region = match web::block(move || skymap_region(encoded, level)).await {
        Ok(Ok(region)) => region,
        Ok(Err(e)) => return e.into(),
        Err(e) => return response::internal_error(&format!("skymap parsing failed to run: {e}")),
    };
    let moc_conditions = match &region {
        // The localization supersedes a hand-supplied region.
        Some(region) => Some(region.conditions.clone()),
        None => match region_conditions(body.moc_ascii) {
            Ok(conditions) => conditions,
            Err(response) => return response,
        },
    };

    let mut test_pipeline = match build_test_filter_pipeline(
        &survey,
        &permissions,
        &pipeline,
        body.start_jd,
        body.end_jd,
        body.object_ids,
        body.candids,
        moc_conditions,
    )
    .await
    {
        Ok(p) => p,
        Err(e) => match e {
            FilterError::InvalidFilterPipeline(msg) => {
                return response::bad_request(msg.as_str());
            }
            _ => {
                return response::internal_error(&format!(
                    "failed to build test filter pipeline: {}",
                    e
                ));
            }
        },
    };

    // Add sort stage if specified, right after the match stage
    if let Some(sort_by) = body.sort_by {
        if sort_by.is_empty() {
            return response::bad_request("sort_by cannot be an empty string");
        }
        let sort_order = match body.sort_order {
            Some(SortOrder::Ascending) => 1,
            Some(SortOrder::Descending) => -1,
            None => 1,
        };
        let sort_stage = doc! { "$sort": { sort_by: sort_order } };
        test_pipeline.insert(1, sort_stage);
    }

    // Add limit stage if specified, at the very end of the pipeline
    if let Some(limit) = body.limit {
        if limit == 0 {
            return response::bad_request("limit must be greater than 0");
        }
        // With a region the page is cut after scoring, so the stage is only the
        // ceiling on what the server will produce; the cursor stops earlier.
        let effective = if region.is_some() {
            CREDIBLE_LEVEL_COUNT_CAP as i64
        } else {
            limit as i64
        };
        test_pipeline.push(doc! { "$limit": effective });
    } else if region.is_some() {
        test_pipeline.push(doc! { "$limit": CREDIBLE_LEVEL_COUNT_CAP as i64 });
    }

    let collection: Collection<Document> = db.collection(format!("{}_alerts", survey).as_str());
    let mut cursor = match collection.aggregate(test_pipeline.clone()).await {
        Ok(c) => c,
        Err(e) => {
            return response::bad_request(&format!(
                "Invalid filter submitted, filter test failed with error: {}",
                e
            ))
        }
    };

    let mut results = Vec::new();
    let mut bytes_read = 0;
    if let Some(region) = &region {
        // Scoring is what decides which alerts count, so the page cannot be cut
        // before it. Score a batch at a time and stop as soon as enough survive,
        // rather than reading the cap into memory to return a handful.
        let want = body.limit.map(|l| l as usize);
        let mut batch: Vec<Document> = Vec::new();
        let mut drained = false;
        while !drained {
            match next_result(&mut cursor, &mut bytes_read).await {
                Ok(Some(doc)) => batch.push(doc),
                Ok(None) => drained = true,
                Err(e) => return e.into_response("error retrieving test filter results"),
            }
            if !drained && batch.len() < CREDIBLE_LEVEL_BATCH {
                continue;
            }
            if let Err(e) = score_credible_levels(&db, &survey, region, &mut batch).await {
                return response::bad_request(&format!("failed to score credible levels: {e}"));
            }
            results.append(&mut batch);
            if want.is_some_and(|w| results.len() >= w) {
                break;
            }
        }
        if let Some(want) = want {
            results.truncate(want);
        }
    } else {
        loop {
            match next_result(&mut cursor, &mut bytes_read).await {
                Ok(Some(doc)) => results.push(doc),
                Ok(None) => break,
                Err(e) => return e.into_response("error retrieving test filter results"),
            }
        }
    }

    response::ok_ser(
        "filter test executed successfully",
        FilterTestResponse::new(test_pipeline, results),
    )
}

#[derive(serde::Deserialize, Clone, ToSchema)]
pub struct FilterSimulationRequest {
    pub survey: Survey,
    pub pipeline: Vec<serde_json::Value>,
    pub permissions: HashMap<Survey, Vec<i32>>,
    pub lightcurves: Vec<SimulatedLightcurve>,
    #[serde(default)]
    #[schema(value_type = Object)]
    pub detection_fields: serde_json::Map<String, serde_json::Value>,
}

#[derive(serde::Serialize, ToSchema)]
pub struct FilterSimulationResponse {
    pub pipeline: Vec<serde_json::Value>,
    pub warnings: Vec<String>,
    pub results: Vec<SimulatedLightcurveResult>,
}

/// Test a filter on simulated light curves
#[utoipa::path(
    post,
    path = "/filters/test/simulated",
    request_body = FilterSimulationRequest,
    responses(
        (status = 200, description = "Filter simulation executed successfully", body = FilterSimulationResponse),
        (status = 400, description = "Invalid filter or light curves submitted"),
        (status = 500, description = "Internal server error")
    ),
    tags=["Filters"]
)]
#[post("/filters/test/simulated")]
pub async fn post_filter_test_simulated(
    db: web::Data<Database>,
    config: web::Data<AppConfig>,
    body: web::Json<FilterSimulationRequest>,
    current_user: Option<web::ReqData<User>>,
) -> HttpResponse {
    if current_user.is_none() {
        return HttpResponse::Unauthorized().body("Unauthorized");
    }
    let body = body.into_inner();
    if !SIMULATED_SURVEYS.contains(&body.survey) {
        return response::bad_request(&format!(
            "simulated light curves are not supported for {}",
            body.survey
        ));
    }
    let limits = &config.api.filter_simulation;
    if body.lightcurves.len() > limits.max_lightcurves {
        return response::bad_request(&format!(
            "maximum of {} light curves per simulation",
            limits.max_lightcurves
        ));
    }
    let n_points: usize = body.lightcurves.iter().map(|l| l.points.len()).sum();
    if n_points > limits.max_points {
        return response::bad_request(&format!(
            "maximum of {} points per simulation",
            limits.max_points
        ));
    }
    let _slot = match large_query_slot().await {
        Ok(slot) => slot,
        Err(response) => return response,
    };
    let pipeline =
        match build_filter_pipeline(&body.pipeline, &body.permissions, &body.survey).await {
            Ok(pipeline) => pipeline,
            Err(e) => {
                return response::bad_request(&format!("Filter build failed with error: {e}"));
            }
        };
    let warnings = ["classifications", "villar_fit", "sbpl_fit", "track"]
        .into_iter()
        .filter(|field| uses_field_in_filter(&body.pipeline, field).is_some())
        .map(|field| {
            format!("{field} is not computed for simulated alerts, so cuts on it pass nothing")
        })
        .collect();
    let results = match simulate_filter(
        &db,
        &config,
        &body.survey,
        &pipeline,
        &body.permissions,
        &body.lightcurves,
        &body.detection_fields,
    )
    .await
    {
        Ok(results) => results,
        Err(e) => return response::bad_request(&e.to_string()),
    };
    response::ok_ser(
        "filter simulation executed successfully",
        FilterSimulationResponse {
            pipeline: doc2json(pipeline),
            warnings,
            results,
        },
    )
}

#[derive(serde::Deserialize, Clone, ToSchema)]
pub struct FilterTestCountRequest {
    pub pipeline: Vec<serde_json::Value>,
    /// A MOC in IVOA ASCII form, e.g. `"5/1-3 8 11/1234"`. Counts alerts inside
    /// the region, so the result can be compared against a test's `limit` to
    /// tell a truncated result from a complete one.
    pub moc_ascii: Option<String>,
    /// A LIGO/Virgo/KAGRA localization, base64 FITS. Its credible region is used
    /// as the search region in place of `moc_ascii`, and each returned alert
    /// carries the credible level its position and host distance place it at.
    pub skymap_fits_base64: Option<String>,
    /// Credible level to restrict to, default 0.9.
    pub credible_level: Option<f64>,
    pub permissions: HashMap<Survey, Vec<i32>>,
    pub survey: Survey,
    pub start_jd: Option<f64>,
    pub end_jd: Option<f64>,
    #[schema(max_items = 1000)]
    pub object_ids: Option<Vec<String>>,
    #[schema(max_items = 100000)]
    pub candids: Option<Vec<String>>,
}

#[derive(serde::Serialize, ToSchema)]
pub struct FilterTestCountResponse {
    pub count: i64,
    pub pipeline: Vec<serde_json::Value>,
    /// Whether scoring stopped at the cap, which makes `count` a lower bound.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub capped: bool,
}

impl FilterTestCountResponse {
    pub fn new(pipeline: Vec<Document>, count: i64) -> Self {
        Self {
            pipeline: doc2json(pipeline),
            count,
            capped: false,
        }
    }

    fn capped(mut self, capped: bool) -> Self {
        self.capped = capped;
        self
    }
}

/// Test a filter pipeline and get count of matching alerts
#[utoipa::path(
    post,
    path = "/filters/test/count",
    request_body = FilterTestCountRequest,
    responses(
        (status = 200, description = "Filter test executed successfully", body = FilterTestCountResponse),
        (status = 400, description = "Invalid filter submitted"),
        (status = 500, description = "Internal server error")
    ),
    tags=["Filters"]
)]
#[post("/filters/test/count")]
pub async fn post_filter_test_count(
    db: web::Data<Database>,
    body: web::Json<FilterTestCountRequest>,
    current_user: Option<web::ReqData<User>>,
) -> HttpResponse {
    let _current_user = match current_user {
        Some(user) => user,
        None => {
            return HttpResponse::Unauthorized().body("Unauthorized");
        }
    };
    // Taken rather than cloned: a skymap can be most of the 200 MB this route
    // accepts, and every copy of it is held for the life of the request.
    let body = body.into_inner();
    let survey = body.survey;
    let permissions = body.permissions;
    let pipeline = body.pipeline;

    // Off the async thread: parsing a full-resolution skymap would otherwise
    // block every other request sharing it.
    let (encoded, level) = (body.skymap_fits_base64, body.credible_level);
    let region = match web::block(move || skymap_region(encoded, level)).await {
        Ok(Ok(region)) => region,
        Ok(Err(e)) => return e.into(),
        Err(e) => return response::internal_error(&format!("skymap parsing failed to run: {e}")),
    };
    let moc_conditions = match &region {
        // The localization supersedes a hand-supplied region.
        Some(region) => Some(region.conditions.clone()),
        None => match region_conditions(body.moc_ascii) {
            Ok(conditions) => conditions,
            Err(response) => return response,
        },
    };

    let mut test_pipeline = match build_test_filter_pipeline(
        &survey,
        &permissions,
        &pipeline,
        body.start_jd,
        body.end_jd,
        body.object_ids,
        body.candids,
        moc_conditions,
    )
    .await
    {
        Ok(p) => p,
        Err(e) => match e {
            FilterError::InvalidFilterPipeline(msg) => {
                return response::bad_request(msg.as_str());
            }
            _ => {
                return response::internal_error(&format!(
                    "failed to build test filter pipeline: {}",
                    e
                ));
            }
        },
    };

    // With a localization the count has to be of what survives the credible-level
    // cut, or it would exceed what a test returns and read as truncation. That
    // needs the documents, so `$count` is replaced by the ids to score.
    match &region {
        Some(_) => test_pipeline.push(doc! { "$project": { "objectId": 1 } }),
        None => test_pipeline.push(doc! { "$count": "count" }),
    }

    let collection: Collection<mongodb::bson::Document> =
        db.collection(format!("{}_alerts", survey).as_str());
    let mut cursor = match collection.aggregate(test_pipeline.clone()).await {
        Ok(c) => c,
        Err(e) => {
            return response::bad_request(&format!(
                "Invalid filter submitted, filter test failed with error: {}",
                e
            ))
        }
    };
    if let Some(region) = &region {
        let mut scored: Vec<Document> = Vec::new();
        while let Some(result) = cursor.next().await {
            match result {
                Ok(doc) => scored.push(doc),
                Err(e) => {
                    return response::internal_error(&format!(
                        "error retrieving test filter count result: {}",
                        e
                    ));
                }
            }
            if scored.len() >= CREDIBLE_LEVEL_COUNT_CAP {
                break;
            }
        }
        let capped = scored.len() >= CREDIBLE_LEVEL_COUNT_CAP;
        if let Err(e) = score_credible_levels(&db, &survey, region, &mut scored).await {
            return response::bad_request(&format!("failed to score credible levels: {e}"));
        }
        let count = scored.len() as i64;
        let message = if capped {
            "filter test count executed successfully (capped before scoring)"
        } else {
            "filter test count executed successfully"
        };
        return response::ok_ser(
            message,
            FilterTestCountResponse::new(test_pipeline, count).capped(capped),
        );
    }

    // there is no Vec of results, just one document with the count
    let count =
        match cursor.next().await {
            Some(res) => match res {
                Ok(doc) => match doc.get("count") {
                    Some(mongodb::bson::Bson::Int32(c)) => *c as i64,
                    Some(mongodb::bson::Bson::Int64(c)) => *c,
                    _ => return response::internal_error(
                        "error retrieving test filter count result: count field missing or invalid",
                    ),
                },
                Err(e) => {
                    // TODO: instead of returning an internal error, log it
                    // with tracing (once we have that set up in the API)
                    return response::internal_error(&format!(
                        "error retrieving test filter count result: {}",
                        e
                    ));
                }
            },
            None => 0,
        };

    response::ok_ser(
        "filter test count executed successfully",
        FilterTestCountResponse::new(test_pipeline, count),
    )
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize)]
pub struct GalacticCoordinates {
    pub l: f64,
    pub b: f64,
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize)]
pub struct ZtfFilterMatch {
    pub prv_candidates: Vec<ZtfCandidate>,
    pub prv_nondetections: Vec<ZtfPrvCandidate>,
    pub fp_hists: Vec<ZtfForcedPhot>,
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize)]
pub struct LsstFilterMatch {
    pub prv_candidates: Vec<LsstCandidate>,
    pub fp_hists: Vec<LsstForcedPhot>,
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize)]
pub struct DecamFilterMatch {
    pub prv_candidates: Vec<DecamCandidate>,
    pub fp_hists: Vec<DecamForcedPhot>,
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize)]
/// ZTF data available at filtering time
pub struct ZtfAlertToFilter {
    pub candid: i64,
    /// Signal-to-noise a forced epoch had to clear for `isdiffpos` and
    /// `snr_psf` to be set on it; below it those read as null.
    pub snt: f32,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: ZtfCandidate,
    pub classifications: ZtfAlertClassifications,
    pub properties: ZtfAlertProperties,
    pub coordinates: GalacticCoordinates,
    pub prv_candidates: Vec<ZtfPrvCandidate>,
    pub prv_nondetections: Vec<ZtfPrvCandidate>,
    pub fp_hists: Vec<ZtfForcedPhot>,
    pub aliases: ZtfAliases,
    #[serde(rename = "LSST")]
    pub lsst: Option<LsstFilterMatch>,
    #[serde(rename = "DECAM")]
    pub decam: Option<DecamFilterMatch>,
    pub host_galaxy: Option<HostGalaxyAssociation>,
    /// Absent without a GPU, NaN everywhere when the fit was skipped.
    pub villar_fit: Option<VillarFit>,
    /// Absent without a GPU, NaN parameters when the fit was skipped.
    pub sbpl_fit: Option<SbplFit>,
    /// Joined only for alerts with `properties.sso.designation`, others are dropped.
    pub sso_history: Option<Vec<SsoHistoryEntry>>,
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize)]
pub struct VillarFit {
    pub reduced_chi2: f64,
    pub peak_mag: f64,
    pub t_peak: f64,
    #[serde(rename = "A_ZTF_r")]
    pub a_ztf_r: f64,
    #[serde(rename = "beta_ZTF_r")]
    pub beta_ztf_r: f64,
    #[serde(rename = "gamma_ZTF_r")]
    pub gamma_ztf_r: f64,
    #[serde(rename = "t_0_ZTF_r")]
    pub t_0_ztf_r: f64,
    #[serde(rename = "tau_rise_ZTF_r")]
    pub tau_rise_ztf_r: f64,
    #[serde(rename = "tau_fall_ZTF_r")]
    pub tau_fall_ztf_r: f64,
    #[serde(rename = "extra_sigma_ZTF_r")]
    pub extra_sigma_ztf_r: f64,
    #[serde(rename = "A_ZTF_g")]
    pub a_ztf_g: f64,
    #[serde(rename = "beta_ZTF_g")]
    pub beta_ztf_g: f64,
    #[serde(rename = "gamma_ZTF_g")]
    pub gamma_ztf_g: f64,
    #[serde(rename = "t_0_ZTF_g")]
    pub t_0_ztf_g: f64,
    #[serde(rename = "tau_rise_ZTF_g")]
    pub tau_rise_ztf_g: f64,
    #[serde(rename = "tau_fall_ZTF_g")]
    pub tau_fall_ztf_g: f64,
    #[serde(rename = "extra_sigma_ZTF_g")]
    pub extra_sigma_ztf_g: f64,
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize)]
pub struct SbplFit {
    pub alpha1: f64,
    pub alpha2: f64,
    pub beta: f64,
    pub logd: f64,
    pub loga: f64,
    pub tb: f64,
    pub t0: f64,
    pub alpha1_err: f64,
    pub alpha2_err: f64,
    pub beta_err: f64,
    pub logd_err: f64,
    pub loga_err: f64,
    pub tb_err: f64,
    pub t0_err: f64,
    pub reduced_chi2: f64,
    pub n_obs: i64,
    pub n_bands: i64,
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize)]
pub struct SsoHistoryEntry {
    pub designation: String,
    pub jd: f64,
    pub fid: i32,
    pub magpsf: f32,
    pub sigmapsf: f32,
    pub ra: f64,
    pub dec: f64,
    pub predicted_mag: Option<f32>,
    pub separation_arcsec: Option<f32>,
    pub helio_dist: Option<f32>,
    pub topo_dist: Option<f32>,
    pub phase_angle: Option<f32>,
    pub true_anomaly: Option<f32>,
    pub perihelion_time: Option<f64>,
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize)]
/// LSST data available at filtering time
pub struct LsstAlertToFilter {
    pub candid: i64,
    /// Signal-to-noise a forced epoch had to clear for `isdiffpos` and
    /// `snr_psf` to be set on it; below it those read as null.
    pub snt: f32,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: LsstCandidate,
    pub properties: LsstAlertProperties,
    pub coordinates: GalacticCoordinates,
    pub prv_candidates: Vec<LsstCandidate>,
    pub fp_hists: Vec<LsstForcedPhot>,
    pub aliases: LsstAliases,
    #[serde(rename = "ZTF")]
    pub ztf: Option<ZtfFilterMatch>,
    #[serde(rename = "DECAM")]
    pub decam: Option<DecamFilterMatch>,
    pub host_galaxy: Option<HostGalaxyAssociation>,
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize)]
/// WINTER data available at filtering time
pub struct WinterAlertToFilter {
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: WinterCandidate,
    pub properties: WinterAlertProperties,
    pub coordinates: GalacticCoordinates,
    pub prv_candidates: Vec<WinterPrvCandidate>,
    pub aliases: WinterAliases,
    pub host_galaxy: Option<HostGalaxyAssociation>,
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize)]
/// DECam data available at filtering time
pub struct DecamAlertToFilter {
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: DecamCandidate,
    pub properties: DecamAlertProperties,
    pub coordinates: GalacticCoordinates,
    pub prv_candidates: Vec<DecamCandidate>,
    pub fp_hists: Vec<DecamForcedPhot>,
    pub aliases: DecamAliases,
    #[serde(rename = "ZTF")]
    pub ztf: Option<ZtfFilterMatch>,
    #[serde(rename = "LSST")]
    pub lsst: Option<LsstFilterMatch>,
    pub host_galaxy: Option<HostGalaxyAssociation>,
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize)]
/// ASKAP data available at filtering time
pub struct AskapAlertToFilter {
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: AskapCandidate,
    pub properties: AskapAlertProperties,
    pub coordinates: GalacticCoordinates,
    pub prv_candidates: Vec<AskapCandidate>,
    pub fp_hists: Vec<AskapCandidate>,
    pub aliases: AskapAliases,
    pub host_galaxy: Option<HostGalaxyAssociation>,
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize)]
/// ROMAN data available at filtering time
pub struct RomanAlertToFilter {
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: RomanCandidate,
    pub ss_matches: Vec<RomanSsMatch>,
    pub properties: RomanAlertProperties,
    pub coordinates: GalacticCoordinates,
    pub prv_candidates: Vec<RomanCandidate>,
    pub fp_hists: Vec<RomanForcedPhot>,
    pub aliases: RomanAliases,
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize)]
/// JWST data available at filtering time
pub struct JwstAlertToFilter {
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: RomanCandidate,
    pub ss_matches: Vec<RomanSsMatch>,
    pub properties: JwstAlertProperties,
    pub coordinates: GalacticCoordinates,
    pub prv_candidates: Vec<RomanCandidate>,
    pub fp_hists: Vec<RomanForcedPhot>,
    pub aliases: RomanAliases,
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize)]
/// FRITZ, DESI, SDSS, LAMOST and FOURMOST data available at filtering time
pub struct SpectraAlertToFilter {
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: SpectrumCandidate,
    pub properties: SpectraAlertProperties,
    pub coordinates: GalacticCoordinates,
    pub spectra: Vec<SpectrumCandidate>,
    pub aliases: SpectraAliases,
    #[serde(rename = "ZTF")]
    pub ztf: Option<ZtfFilterMatch>,
    #[serde(rename = "LSST")]
    pub lsst: Option<LsstFilterMatch>,
}

fn filter_schema(survey: &Survey) -> apache_avro::Schema {
    match survey {
        Survey::Ztf => ZtfAlertToFilter::get_schema(),
        Survey::Lsst => LsstAlertToFilter::get_schema(),
        Survey::Winter => WinterAlertToFilter::get_schema(),
        Survey::Decam => DecamAlertToFilter::get_schema(),
        Survey::Askap => AskapAlertToFilter::get_schema(),
        Survey::Argus => ARGUS_FILTER_SCHEMA.clone(),
        Survey::Roman | Survey::ZtfSkydiff => RomanAlertToFilter::get_schema(),
        Survey::Jwst => JwstAlertToFilter::get_schema(),
        Survey::Fritz | Survey::Desi | Survey::Sdss | Survey::Lamost | Survey::Fourmost => {
            SpectraAlertToFilter::get_schema()
        }
    }
}

#[serdavro]
#[derive(Debug, Deserialize, Serialize)]
/// ARGUS data available at filtering time
pub struct ArgusAlertToFilter {
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub kind: String,
    pub lane: String,
    #[serde(rename = "alertCadence")]
    pub alert_cadence: i32,
    pub properties: ArgusAlertProperties,
    pub coordinates: GalacticCoordinates,
    pub prv_candidates: Vec<ArgusPhotometry>,
    pub aliases: ArgusAliases,
    #[serde(rename = "ZTF")]
    pub ztf: Option<ZtfFilterMatch>,
    #[serde(rename = "LSST")]
    pub lsst: Option<LsstFilterMatch>,
    pub host_galaxy: Option<HostGalaxyAssociation>,
}

static ARGUS_FILTER_SCHEMA: std::sync::LazyLock<apache_avro::Schema> =
    std::sync::LazyLock::new(|| {
        argus_filter_schema().expect("the bundled Argus schema must give a filter schema")
    });

fn argus_filter_schema() -> Result<apache_avro::Schema, String> {
    let mut schema =
        serde_json::to_value(ArgusAlertToFilter::get_schema()).map_err(|e| e.to_string())?;
    let packet = serde_json::to_value(&*ARGUS_SCHEMA).map_err(|e| e.to_string())?;
    let packet_field = |name: &str| {
        packet["fields"]
            .as_array()
            .and_then(|fields| fields.iter().find(|field| field["name"] == name))
            .cloned()
            .ok_or_else(|| format!("{} is missing from the ARGUS packet schema", name))
    };
    let mut candidate = packet_field("candidate")?;
    candidate["type"]["fields"]
        .as_array_mut()
        .ok_or("the ARGUS candidate is not a record")?
        .push(serde_json::json!({"name": "jd", "type": "double"}));
    let fields = schema["fields"]
        .as_array_mut()
        .ok_or("the ARGUS filter schema is not a record")?;
    let at = fields
        .iter()
        .position(|field| field["name"] == "alertCadence")
        .map_or(fields.len(), |index| index + 1);
    fields.splice(
        at..at,
        [
            candidate,
            packet_field("eventAssociation")?,
            packet_field("ssoAssociation")?,
        ],
    );
    apache_avro::Schema::parse(&schema).map_err(|e| e.to_string())
}

/// Get a schema of a survey's data available at filtering time
#[utoipa::path(
    get,
    path = "/filters/schemas/{survey_name}",
    params(
        ("survey_name" = Survey, Path, description = "Name of the survey (e.g., 'ZTF')"),
    ),
    responses(
        (status = 200, description = "Schema found", body = serde_json::Value),
        (status = 404, description = "Schema not found"),
    ),
    tags=["Filters"]
)]
#[get("/filters/schemas/{survey_name}")]
pub async fn get_filter_schema(
    path: web::Path<(Survey,)>,
    db: web::Data<Database>,
    config: web::Data<AppConfig>,
) -> HttpResponse {
    let survey_name = path.into_inner().0;
    let avro = filter_schema(&survey_name);
    let mut schema = serde_json::json!(avro);
    with_field_docs(&avro, &mut schema);
    let catalogs = config
        .crossmatch
        .get(&survey_name)
        .map(Vec::as_slice)
        .unwrap_or_default();
    if let Some(field) = cross_matches_field(&db, catalogs).await {
        if let Some(fields) = schema["fields"].as_array_mut() {
            fields.push(field);
        }
    }
    response::ok(&format!("avro schema for survey {}", survey_name), schema)
}

/// apache-avro serializes a record field without its `doc`, so copy each one back.
fn with_field_docs(schema: &apache_avro::Schema, json: &mut serde_json::Value) {
    use apache_avro::Schema;
    match schema {
        Schema::Record(record) => {
            let Some(fields) = json
                .get_mut("fields")
                .and_then(serde_json::Value::as_array_mut)
            else {
                return;
            };
            for (field, value) in record.fields.iter().zip(fields.iter_mut()) {
                if let Some(doc) = &field.doc {
                    value["doc"] = serde_json::json!(doc);
                }
                if let Some(kind) = value.get_mut("type") {
                    with_field_docs(&field.schema, kind);
                }
            }
        }
        Schema::Union(inner) => {
            if let Some(variants) = json.as_array_mut() {
                for (variant, value) in inner.variants().iter().zip(variants.iter_mut()) {
                    with_field_docs(variant, value);
                }
            }
        }
        Schema::Array(inner) => {
            if let Some(items) = json.get_mut("items") {
                with_field_docs(&inner.items, items);
            }
        }
        Schema::Map(inner) => {
            if let Some(values) = json.get_mut("values") {
                with_field_docs(&inner.types, values);
            }
        }
        _ => {}
    }
}

const CATALOG_SAMPLE_SIZE: i64 = 20;

fn bson_avro_type(value: &Bson) -> Option<serde_json::Value> {
    Some(match value {
        Bson::Null | Bson::Undefined => return None,
        Bson::Double(_) => serde_json::json!("double"),
        Bson::Int32(_) => serde_json::json!("int"),
        Bson::Int64(_) => serde_json::json!("long"),
        Bson::Boolean(_) => serde_json::json!("boolean"),
        Bson::Array(items) => serde_json::json!({
            "type": "array",
            "items": items
                .iter()
                .find_map(bson_avro_type)
                .unwrap_or(serde_json::json!("null")),
        }),
        _ => serde_json::json!("string"),
    })
}

async fn cross_matches_field(
    db: &Database,
    catalogs: &[CatalogXmatchConfig],
) -> Option<serde_json::Value> {
    let mut catalog_fields = Vec::new();
    for catalog in catalogs
        .iter()
        .filter(|c| !c.catalog.starts_with(WATCHLIST_PREFIX))
    {
        let rows = async {
            db.collection::<Document>(catalog.collection_name())
                .find(doc! {})
                .sort(doc! { "_id": 1 })
                .projection(catalog.projection.clone())
                .limit(CATALOG_SAMPLE_SIZE)
                .await?
                .try_collect::<Vec<Document>>()
                .await
        }
        .await
        .unwrap_or_else(|error| {
            tracing::warn!(
                %error,
                catalog = %catalog.catalog,
                "could not sample a crossmatch catalog for the filter schema"
            );
            Vec::new()
        });
        let mut row_fields: Vec<serde_json::Value> = catalog
            .projection
            .keys()
            .map(|key| {
                let types: Vec<Option<serde_json::Value>> = rows
                    .iter()
                    .map(|row| row.get(key).and_then(bson_avro_type))
                    .collect();
                let avro_type = match types.iter().flatten().next() {
                    Some(t) if types.iter().all(Option::is_some) => t.clone(),
                    Some(t) => serde_json::json!(["null", t]),
                    None => serde_json::json!(["null", "double", "string", "boolean"]),
                };
                serde_json::json!({ "name": key, "type": avro_type })
            })
            .collect();
        row_fields.push(serde_json::json!({ "name": "distance_arcsec", "type": "double" }));
        if catalog.distance_key.is_some() {
            row_fields
                .push(serde_json::json!({ "name": "distance_kpc", "type": ["null", "double"] }));
        }
        catalog_fields.push(serde_json::json!({
            "name": catalog.catalog,
            "type": {
                "type": "array",
                "items": {
                    "type": "record",
                    "name": format!("CrossMatch_{}", catalog.catalog),
                    "fields": row_fields,
                },
            },
        }));
    }
    if catalog_fields.is_empty() {
        return None;
    }
    Some(serde_json::json!({
        "name": "cross_matches",
        "type": ["null", { "type": "record", "name": "CrossMatches", "fields": catalog_fields }],
        "default": null,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conf::{arcsec_to_radians, get_test_db, CatalogXmatchConfig};

    /// A count request must carry the region, so a count can be compared against
    /// a test's `limit` to tell a truncated result from a complete one.
    #[test]
    fn count_request_keeps_the_moc() {
        let body = serde_json::json!({
            "pipeline": [{"$match": {}}],
            "moc_ascii": "5/1-3 8 11/1234",
            "permissions": {"ztf": [1]},
            "survey": "ztf",
        });
        let parsed: FilterTestCountRequest = serde_json::from_value(body).expect("a request");
        assert_eq!(parsed.moc_ascii.as_deref(), Some("5/1-3 8 11/1234"));
    }

    /// Both endpoints derive their region the same way, so they cannot disagree
    /// about what a MOC covers.
    #[test]
    fn region_conditions_are_hpx_ranges() {
        let conditions = region_conditions(Some("5/1-3 8 11/1234".to_string()))
            .expect("a valid moc")
            .expect("some conditions");
        assert!(!conditions.is_empty());
        for condition in &conditions {
            assert!(condition
                .as_document()
                .expect("a document")
                .contains_key("coordinates.hpx"));
        }
        assert!(region_conditions(None).expect("no moc").is_none());
        assert!(region_conditions(Some("not a moc".to_string())).is_err());
    }

    fn admin() -> User {
        User {
            id: "admin".to_string(),
            username: "admin".to_string(),
            email: "admin@example.com".to_string(),
            password: "x".to_string(),
            is_admin: true,
            watchlist_access: vec![],
        }
    }

    #[tokio::test]
    async fn test_validate_watchlist() {
        let db = get_test_db().await;
        let mut config = AppConfig::from_test_config().unwrap();
        let admin = admin();
        let name = format!("watchlist_validate_{}", Uuid::new_v4().simple());

        assert!(
            validate_watchlist(&db, "not_a_watchlist", &Survey::Ztf, &admin, &config)
                .await
                .is_err()
        );

        let collection: Collection<Document> = db.collection(&name);
        collection.insert_one(doc! { "x": 1 }).await.unwrap();

        // Accessible and well-named, but not configured for crossmatch on the survey.
        assert!(
            validate_watchlist(&db, &name, &Survey::Ztf, &admin, &config)
                .await
                .is_err()
        );

        config
            .crossmatch
            .entry(Survey::Ztf)
            .or_default()
            .push(CatalogXmatchConfig {
                catalog: name.clone(),
                radius: arcsec_to_radians(2.0),
                projection: doc! { "_id": 1 },
                ..Default::default()
            });
        let result = validate_watchlist(&db, &name, &Survey::Ztf, &admin, &config).await;

        collection.drop().await.unwrap();
        assert!(result.is_ok());
    }
}

#[cfg(test)]
mod schema_tests {
    use super::*;

    fn schema_str<T: AvroSchema>() -> String {
        serde_json::to_string(&T::get_schema()).unwrap()
    }

    fn field_type<'a>(record: &'a serde_json::Value, name: &str) -> &'a serde_json::Value {
        let field = record["fields"]
            .as_array()
            .and_then(|fields| fields.iter().find(|f| f["name"] == name))
            .unwrap_or_else(|| panic!("no `{name}` field in {record}"));
        match &field["type"] {
            serde_json::Value::Array(union) => union
                .iter()
                .find(|t| *t != "null")
                .unwrap_or_else(|| panic!("`{name}` is only null: {field}")),
            other => other,
        }
    }

    fn assert_exposes_best_host_d_dlr<T: AvroSchema>() {
        let schema = serde_json::to_value(T::get_schema()).unwrap();
        let best_host = field_type(field_type(&schema, "host_galaxy"), "best_host");
        field_type(best_host, "d_dlr");
    }

    #[test]
    fn every_filter_schema_exposes_the_host_galaxy_d_dlr() {
        assert_exposes_best_host_d_dlr::<ZtfAlertToFilter>();
        assert_exposes_best_host_d_dlr::<LsstAlertToFilter>();
        assert_exposes_best_host_d_dlr::<WinterAlertToFilter>();
        assert_exposes_best_host_d_dlr::<DecamAlertToFilter>();
    }

    #[test]
    fn decam_filter_schema_exposes_forced_phot_and_snr() {
        // DECam does aperture difference-image forced photometry (magap/sigmagap)
        // with a computed snr, and carries a forced-photometry history — all
        // filterable, so the schema must surface them.
        let s = schema_str::<DecamAlertToFilter>();
        for field in [
            "\"prv_candidates\"",
            "\"fp_hists\"",
            "\"magap\"",
            "\"sigmagap\"",
            "\"snr\"",
            "\"properties\"",
            "\"photstats\"",
            "\"ZTF\"",
            "\"LSST\"",
        ] {
            assert!(
                s.contains(field),
                "DECam filter schema missing {field}: {s}"
            );
        }
    }

    #[test]
    fn ztf_filter_schema_uses_stored_applecider_names() {
        // AppleCiDER fields are stored under their `#[serde(rename)]` names, so
        // a filter written against the schema must see those, not the Rust ones.
        let s = schema_str::<ZtfAlertToFilter>();
        for field in [
            "\"AGN-like\"",
            "\"Superluminous SN\"",
            "\"Variable\"",
            "\"NuclearVariable\"",
        ] {
            assert!(s.contains(field), "ZTF filter schema missing {field}: {s}");
        }
        // The embedding goes to Milvus and is never stored in Mongo.
        for field in [
            "\"agn_like\"",
            "\"variable\"",
            "\"nuclear_variable\"",
            "\"fusion_embedding\"",
        ] {
            assert!(
                !s.contains(field),
                "ZTF filter schema has {field}, which is not stored: {s}"
            );
        }
    }

    #[test]
    fn winter_filter_schema_generates_without_forced_phot() {
        // WINTER does PSF photometry (magpsf) and has no forced-photometry history,
        // so its schema exposes candidate/prv_candidates but no fp_hists.
        let s = schema_str::<WinterAlertToFilter>();
        for field in [
            "\"candidate\"",
            "\"properties\"",
            "\"prv_candidates\"",
            "\"magpsf\"",
        ] {
            assert!(
                s.contains(field),
                "WINTER filter schema missing {field}: {s}"
            );
        }
        assert!(
            !s.contains("\"fp_hists\""),
            "WINTER has no forced photometry; schema should omit fp_hists: {s}"
        );
    }

    #[test]
    fn roman_filter_schema_exposes_psf_photometry_and_ss_matches() {
        let s = schema_str::<RomanAlertToFilter>();
        for field in [
            "\"prv_candidates\"",
            "\"fp_hists\"",
            "\"magpsf\"",
            "\"snr_psf\"",
            "\"ss_matches\"",
            "\"designation\"",
            "\"f146\"",
        ] {
            assert!(
                s.contains(field),
                "ROMAN filter schema missing {field}: {s}"
            );
        }
    }
}

#[cfg(test)]
mod credible_level_tests {
    use super::*;

    /// Both endpoints accept a localization, or a count could not be compared
    /// against a test run over the same region.
    #[test]
    fn both_requests_accept_a_skymap() {
        let body = serde_json::json!({
            "pipeline": [{"$match": {}}],
            "permissions": {"ztf": [1]},
            "survey": "ztf",
            "skymap_fits_base64": "AAAA",
            "credible_level": 0.9,
        });
        let test: FilterTestRequest = serde_json::from_value(body.clone()).expect("test request");
        assert_eq!(test.skymap_fits_base64.as_deref(), Some("AAAA"));
        assert_eq!(test.credible_level, Some(0.9));

        let count: FilterTestCountRequest = serde_json::from_value(body).expect("count request");
        assert_eq!(count.skymap_fits_base64.as_deref(), Some("AAAA"));
        assert_eq!(count.credible_level, Some(0.9));
    }

    /// No localization means no region and no scoring, as before.
    #[test]
    fn test_absent_skymap_is_not_a_region() {
        assert!(skymap_region(None, None)
            .map(|r| r.is_none())
            .unwrap_or(false));
    }

    /// A credible level outside [0, 1] is a bad request, not a silent clamp.
    #[test]
    fn test_credible_level_is_bounded() {
        for bad in [-0.1, 1.5] {
            assert!(
                skymap_region(Some("AAAA".to_string()), Some(bad)).is_err(),
                "credible_level {bad} was accepted"
            );
        }
    }

    /// Undecodable input is rejected before anything is parsed as FITS.
    #[test]
    fn test_bad_base64_is_rejected() {
        assert!(skymap_region(Some("not base64!!".to_string()), None).is_err());
    }
}

#[cfg(test)]
mod backward_compatibility_tests {
    use super::*;

    /// A request predating the localization fields still deserializes: the two
    /// new fields are absent, not null, in everything already sending to these
    /// endpoints.
    #[test]
    fn test_a_request_without_the_new_fields_is_accepted() {
        let body = serde_json::json!({
            "pipeline": [{"$match": {"candidate.drb": {"$gt": 0.5}}}],
            "permissions": {"ztf": [1]},
            "survey": "ztf",
            "moc_ascii": "5/1-3 8 11/1234",
            "start_jd": 2461000.0,
            "end_jd": 2461031.0,
        });
        let test: FilterTestRequest = serde_json::from_value(body.clone()).expect("test request");
        assert!(test.skymap_fits_base64.is_none());
        assert!(test.credible_level.is_none());
        assert_eq!(test.moc_ascii.as_deref(), Some("5/1-3 8 11/1234"));

        let count: FilterTestCountRequest = serde_json::from_value(body).expect("count request");
        assert!(count.skymap_fits_base64.is_none());
        assert_eq!(count.moc_ascii.as_deref(), Some("5/1-3 8 11/1234"));
    }

    /// Without a localization there is no region to score against, so the
    /// endpoints take the `moc_ascii` path they always did.
    #[test]
    fn test_no_skymap_means_no_scoring() {
        let region = skymap_region(None, Some(0.9)).expect("no skymap is not an error");
        assert!(region.is_none(), "a region was built without a skymap");

        // And the MOC path still yields the same conditions it did before.
        let conditions = region_conditions(Some("5/1-3 8 11/1234".to_string()))
            .expect("the moc parses")
            .expect("conditions are produced");
        assert!(!conditions.is_empty());
    }

    /// A capped count is a lower bound, and a caller can only act on that if the
    /// response says so. An uncapped one stays absent rather than noisy.
    #[test]
    fn test_only_a_capped_count_says_so() {
        let plain = serde_json::to_value(FilterTestCountResponse::new(vec![], 7)).unwrap();
        assert_eq!(plain["count"], 7);
        assert!(
            plain.get("capped").is_none(),
            "an uncapped count should not carry the flag: {plain}"
        );

        let capped =
            serde_json::to_value(FilterTestCountResponse::new(vec![], 50_000).capped(true))
                .unwrap();
        assert_eq!(capped["capped"], true);
    }
}
