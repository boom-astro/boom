use crate::alert::{
    xmatch_radius, DecamCandidate, DecamForcedPhot, DecamObject, LsstCandidate, LsstForcedPhot,
    LsstObject, LsstPrvCandidate, RomanCandidate, RomanForcedPhot, RomanObject, ZtfCandidate,
    ZtfForcedPhot, ZtfObject, ZtfPrvCandidate,
};
use crate::api::models::response;
use crate::api::routes::babamul::surveys::alerts::{
    EnrichedDecamAlert, EnrichedLsstAlert, EnrichedRomanAlert, EnrichedZtfAlert,
};
use crate::api::routes::babamul::BabamulUser;
use crate::enrichment::models::{
    classify_with_service, find_model_spec, HyraxInput, HyraxPredictError, HYRAX_MODELS,
};
use crate::enrichment::{
    DecamAlertProperties, LsstAlertProperties, RomanAlertProperties, ZtfAlertClassifications,
    ZtfAlertProperties,
};
use crate::utils::enums::Survey;
use crate::utils::host::{HostGalaxyAssociation, StoredHostCandidate};
use crate::utils::spatial::Coordinates;
use crate::utils::tns::{photometry_for_matches, TnsPhotometry};
use actix_web::{get, post, web, HttpResponse};
use futures::TryStreamExt;
use mongodb::{bson::doc, Collection, Database};
use regex::Regex;
use std::collections::HashMap;
use std::sync::OnceLock;
use utoipa::ToSchema;

static ZTF_PREFIX_REGEX: OnceLock<Regex> = OnceLock::new();
static ZTF_NO_PREFIX_REGEX: OnceLock<Regex> = OnceLock::new();
static LSST_PREFIX_REGEX: OnceLock<Regex> = OnceLock::new();
static DECAM_REGEX: OnceLock<Regex> = OnceLock::new();

fn get_ztf_prefix_regex() -> &'static Regex {
    ZTF_PREFIX_REGEX.get_or_init(|| Regex::new(r"^ZTF(\d{1,2})([a-zA-Z]{0,7})$").unwrap())
}

fn get_ztf_no_prefix_regex() -> &'static Regex {
    ZTF_NO_PREFIX_REGEX.get_or_init(|| Regex::new(r"^(\d{2})([a-zA-Z]{1,7})$").unwrap())
}

fn get_lsst_prefix_regex() -> &'static Regex {
    LSST_PREFIX_REGEX.get_or_init(|| Regex::new(r"^LSST(\d+)$").unwrap())
}

#[derive(Debug, serde::Serialize, serde::Deserialize, ToSchema)]
struct LsstMatch {
    #[serde(rename = "objectId")]
    object_id: String,
    ra: f64,
    dec: f64,
    prv_candidates: Vec<LsstPrvCandidate>,
    fp_hists: Vec<LsstForcedPhot>,
    distance_arcsec: f64,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, ToSchema)]
struct ZtfSurveyMatches {
    lsst: Option<LsstMatch>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, ToSchema)]
struct ObjHost {
    name: Option<String>,
    catalog: Option<String>,
    ra: f64,
    dec: f64,
    z: Option<f64>,
    z_err: Option<f64>,
    #[serde(default)]
    z_type: Option<String>,
    z_catalog: Option<String>,
    z_source_id: Option<String>,
    dist_mpc: Option<f64>,
    dist_mpc_method: Option<String>,
    sep_arcsec: f64,
    sep_kpc: Option<f64>,
    d_dlr: f64,
}

impl From<&StoredHostCandidate> for ObjHost {
    fn from(host: &StoredHostCandidate) -> Self {
        Self {
            name: host.objname.clone(),
            catalog: host.catalog.clone(),
            ra: host.ra,
            dec: host.dec,
            z: host.z,
            z_err: host.z_err,
            z_type: host.z_type.clone(),
            z_catalog: host.z_catalog.clone(),
            z_source_id: host.z_source_id.clone(),
            dist_mpc: host.dist_mpc,
            dist_mpc_method: host.dist_mpc_method.clone(),
            sep_arcsec: host.sep_arcsec,
            sep_kpc: host.sep_kpc,
            d_dlr: host.d_dlr,
        }
    }
}

fn best_host_of(host_galaxy: Option<&HostGalaxyAssociation>) -> Option<ObjHost> {
    host_galaxy?.best_host.as_ref().map(ObjHost::from)
}

#[derive(Debug, serde::Serialize, serde::Deserialize, ToSchema)]
struct ZtfObj {
    candid: i64,
    #[serde(rename = "objectId")]
    object_id: String,
    candidate: ZtfCandidate,
    properties: Option<ZtfAlertProperties>,
    prv_candidates: Vec<ZtfPrvCandidate>,
    prv_nondetections: Vec<ZtfPrvCandidate>,
    fp_hists: Vec<ZtfForcedPhot>,
    classifications: Option<ZtfAlertClassifications>,
    classifications_history: Vec<ZtfAlertClassifications>,
    cross_matches: serde_json::Value,
    best_host: Option<ObjHost>,
    survey_matches: ZtfSurveyMatches,
    tns_photometry: Option<TnsPhotometry>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, ToSchema)]
struct ZtfMatch {
    #[serde(rename = "objectId")]
    object_id: String,
    ra: f64,
    dec: f64,
    prv_candidates: Vec<ZtfPrvCandidate>,
    prv_nondetections: Vec<ZtfPrvCandidate>,
    fp_hists: Vec<ZtfForcedPhot>,
    distance_arcsec: f64,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, ToSchema)]
struct LsstSurveyMatches {
    ztf: Option<ZtfMatch>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, ToSchema)]
struct LsstObj {
    candid: i64,
    #[serde(rename = "objectId")]
    object_id: String,
    candidate: LsstCandidate,
    properties: Option<LsstAlertProperties>,
    prv_candidates: Vec<LsstPrvCandidate>,
    fp_hists: Vec<LsstForcedPhot>,
    cross_matches: serde_json::Value,
    best_host: Option<ObjHost>,
    survey_matches: LsstSurveyMatches,
    tns_photometry: Option<TnsPhotometry>,
}

#[derive(Debug, serde::Serialize)]
struct GroundSurveyMatches {
    ztf: Option<ZtfMatch>,
    lsst: Option<LsstMatch>,
}

#[derive(Debug, serde::Serialize)]
struct RomanObj {
    candid: i64,
    #[serde(rename = "objectId")]
    object_id: String,
    candidate: RomanCandidate,
    properties: Option<RomanAlertProperties>,
    prv_candidates: Vec<RomanCandidate>,
    fp_hists: Vec<RomanForcedPhot>,
    cross_matches: serde_json::Value,
    best_host: Option<ObjHost>,
    survey_matches: GroundSurveyMatches,
    tns_photometry: Option<TnsPhotometry>,
}

#[derive(Debug, serde::Serialize)]
struct DecamObj {
    candid: i64,
    #[serde(rename = "objectId")]
    object_id: String,
    candidate: DecamCandidate,
    properties: Option<DecamAlertProperties>,
    prv_candidates: Vec<DecamCandidate>,
    fp_hists: Vec<DecamForcedPhot>,
    /// The same of stacked images, of every length together.
    stack_candidates: Vec<DecamCandidate>,
    stack_fp_hists: Vec<DecamForcedPhot>,
    cross_matches: serde_json::Value,
    best_host: Option<ObjHost>,
    survey_matches: GroundSurveyMatches,
    tns_photometry: Option<TnsPhotometry>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, ToSchema)]
struct ObjResponse {
    status: String,
    message: String,
    data: ZtfObj,
}

/// Fetch an object from a given survey's alert stream by its object ID
#[utoipa::path(
    get,
    path = "/babamul/surveys/{survey}/objects/{object_id}",
    params(
        ("survey" = Survey, Path, description = "Name of the survey: ztf, lsst, roman, or decam with DECam access"),
        ("object_id" = String, Path, description = "ID of the object to retrieve"),
    ),
    responses(
        (status = 200, description = "Object found", body = ObjResponse),
        (status = 404, description = "Object not found"),
        (status = 500, description = "Internal server error")
    ),
    tags=["Surveys"]
)]
#[get("/surveys/{survey}/objects/{object_id}")]
pub async fn get_object(
    path: web::Path<(Survey, String)>,
    current_user: Option<web::ReqData<BabamulUser>>,
    db: web::Data<Database>,
) -> HttpResponse {
    let Some(current_user) = current_user else {
        return HttpResponse::Unauthorized().body("Unauthorized");
    };
    let (survey, object_id) = path.into_inner();
    if let Err(response) = current_user.survey_access(&survey) {
        return response;
    }
    let ztf_programids = current_user.ztf_programids();
    let found = format!("object found with object_id: {}", object_id);

    match survey {
        Survey::Ztf => {
            let alerts_collection: Collection<EnrichedZtfAlert> =
                db.collection(&format!("{}_alerts", survey));

            // We get all the alerts, to build the classification history and find the newest
            let mut alert_cursor = match alerts_collection
                .find(doc! {
                    "objectId": &object_id,
                    "candidate.programid": {"$in": ztf_programids.clone()},
                })
                .sort(doc! { "candidate.jd": -1 })
                .await
            {
                Ok(cursor) => cursor,
                Err(error) => {
                    return response::internal_error(&format!(
                        "error retrieving latest alert for object {}: {}",
                        object_id, error
                    ));
                }
            };
            let mut newest_alert = None;
            let mut classifications_history = vec![];
            loop {
                match alert_cursor.try_next().await {
                    Ok(Some(alert)) => {
                        // Push classification to history
                        if let Some(classifications) = &alert.classifications {
                            classifications_history.push(classifications.clone());
                        }

                        // Update newest_alert only if not set yet (first iteration)
                        if newest_alert.is_none() {
                            newest_alert = Some(alert);
                        }
                    }
                    Ok(None) => break, // No more alerts
                    Err(error) => {
                        return response::internal_error(&format!(
                            "error getting documents: {}",
                            error
                        ));
                    }
                }
            }
            let newest_alert = match newest_alert {
                Some(alert) => alert,
                None => {
                    return response::not_found(&format!("no object found with id {}", object_id));
                }
            };
            // reverse classification history, to have it in chronological order
            classifications_history.reverse();

            let aux_entry: ZtfObject = match find_aux(&db, &survey, &object_id).await {
                Ok(entry) => entry,
                Err(response) => return response,
            };
            let position = aux_entry.coordinates.get_radec();
            let nearest_lsst = match nearest_aux::<LsstObject>(
                &db,
                &survey,
                &Survey::Lsst,
                position,
                &ztf_programids,
            )
            .await
            {
                Ok(entry) => entry,
                Err(response) => return response,
            };

            let tns_photometry = tns_photometry_of(&db, aux_entry.cross_matches.as_ref()).await;
            let obj = ZtfObj {
                candid: newest_alert.candid,
                object_id: object_id.clone(),
                candidate: newest_alert.candidate,
                properties: newest_alert.properties,
                prv_candidates: aux_entry
                    .prv_candidates
                    .into_iter()
                    .filter(|c| ztf_programids.contains(&c.prv_candidate.programid))
                    .collect(),
                prv_nondetections: aux_entry
                    .prv_nondetections
                    .into_iter()
                    .filter(|c| ztf_programids.contains(&c.prv_candidate.programid))
                    .collect(),
                fp_hists: aux_entry
                    .fp_hists
                    .into_iter()
                    .filter(|c| ztf_programids.contains(&c.fp_hist.programid))
                    .collect(),
                classifications: newest_alert.classifications,
                classifications_history,
                cross_matches: serde_json::json!(aux_entry.cross_matches),
                best_host: best_host_of(aux_entry.host_galaxy.as_ref()),
                survey_matches: ZtfSurveyMatches {
                    lsst: nearest_lsst.map(|lsst_obj| lsst_match(lsst_obj, position)),
                },
                tns_photometry,
            };
            response::ok_ser(&found, obj)
        }
        Survey::Lsst => {
            let newest_alert: EnrichedLsstAlert = match newest_alert(&db, &survey, &object_id).await
            {
                Ok(alert) => alert,
                Err(response) => return response,
            };
            let aux_entry: LsstObject = match find_aux(&db, &survey, &object_id).await {
                Ok(entry) => entry,
                Err(response) => return response,
            };
            let position = aux_entry.coordinates.get_radec();
            let nearest_ztf = match nearest_aux::<ZtfObject>(
                &db,
                &survey,
                &Survey::Ztf,
                position,
                &ztf_programids,
            )
            .await
            {
                Ok(entry) => entry,
                Err(response) => return response,
            };

            let tns_photometry = tns_photometry_of(&db, aux_entry.cross_matches.as_ref()).await;
            let obj = LsstObj {
                candid: newest_alert.candid,
                object_id: object_id.clone(),
                candidate: newest_alert.candidate,
                properties: newest_alert.properties,
                prv_candidates: aux_entry.prv_candidates,
                fp_hists: aux_entry.fp_hists,
                cross_matches: serde_json::json!(aux_entry.cross_matches),
                best_host: best_host_of(aux_entry.host_galaxy.as_ref()),
                survey_matches: LsstSurveyMatches {
                    ztf: nearest_ztf.map(|ztf_obj| ztf_match(ztf_obj, position, &ztf_programids)),
                },
                tns_photometry,
            };
            response::ok_ser(&found, obj)
        }
        Survey::Roman => {
            let newest_alert: EnrichedRomanAlert =
                match newest_alert(&db, &survey, &object_id).await {
                    Ok(alert) => alert,
                    Err(response) => return response,
                };
            let aux_entry: RomanObject = match find_aux(&db, &survey, &object_id).await {
                Ok(entry) => entry,
                Err(response) => return response,
            };
            let survey_matches = match ground_survey_matches(
                &db,
                &survey,
                aux_entry.coordinates.get_radec(),
                &ztf_programids,
            )
            .await
            {
                Ok(matches) => matches,
                Err(response) => return response,
            };

            let tns_photometry = tns_photometry_of(&db, aux_entry.cross_matches.as_ref()).await;
            let obj = RomanObj {
                candid: newest_alert.candid,
                object_id: object_id.clone(),
                candidate: newest_alert.candidate,
                properties: newest_alert.properties,
                prv_candidates: aux_entry.prv_candidates,
                fp_hists: aux_entry.fp_hists,
                cross_matches: serde_json::json!(aux_entry.cross_matches),
                best_host: best_host_of(aux_entry.host_galaxy.as_ref()),
                survey_matches,
                tns_photometry,
            };
            response::ok_ser(&found, obj)
        }
        _ => {
            let newest_alert: EnrichedDecamAlert =
                match newest_alert(&db, &survey, &object_id).await {
                    Ok(alert) => alert,
                    Err(response) => return response,
                };
            let aux_entry: DecamObject = match find_aux(&db, &survey, &object_id).await {
                Ok(entry) => entry,
                Err(response) => return response,
            };
            let survey_matches = match ground_survey_matches(
                &db,
                &survey,
                aux_entry.coordinates.get_radec(),
                &ztf_programids,
            )
            .await
            {
                Ok(matches) => matches,
                Err(response) => return response,
            };

            let tns_photometry = tns_photometry_of(&db, aux_entry.cross_matches.as_ref()).await;
            let obj = DecamObj {
                candid: newest_alert.candid,
                object_id: object_id.clone(),
                candidate: newest_alert.candidate,
                properties: newest_alert.properties,
                prv_candidates: aux_entry.prv_candidates,
                fp_hists: aux_entry.fp_hists,
                stack_candidates: aux_entry.stack_candidates,
                stack_fp_hists: aux_entry.stack_fp_hists,
                cross_matches: serde_json::json!(aux_entry.cross_matches),
                best_host: best_host_of(aux_entry.host_galaxy.as_ref()),
                survey_matches,
                tns_photometry,
            };
            response::ok_ser(&found, obj)
        }
    }
}

async fn newest_alert<T>(db: &Database, survey: &Survey, object_id: &str) -> Result<T, HttpResponse>
where
    T: serde::de::DeserializeOwned + Send + Sync,
{
    match db
        .collection::<T>(&format!("{}_alerts", survey))
        .find_one(doc! { "objectId": object_id })
        .sort(doc! { "candidate.jd": -1 })
        .await
    {
        Ok(Some(alert)) => Ok(alert),
        Ok(None) => Err(response::not_found(&format!(
            "no object found with id {}",
            object_id
        ))),
        Err(error) => Err(response::internal_error(&format!(
            "error retrieving latest alert for object {}: {}",
            object_id, error
        ))),
    }
}

async fn find_aux<T>(db: &Database, survey: &Survey, object_id: &str) -> Result<T, HttpResponse>
where
    T: serde::de::DeserializeOwned + Send + Sync,
{
    match db
        .collection::<T>(&format!("{}_alerts_aux", survey))
        .find_one(doc! { "_id": object_id })
        .await
    {
        Ok(Some(entry)) => Ok(entry),
        Ok(None) => Err(response::not_found(&format!(
            "no aux entry found for object id {}",
            object_id
        ))),
        Err(error) => Err(response::internal_error(&format!(
            "error getting documents: {}",
            error
        ))),
    }
}

/// Private ZTF programs share the aux collection, so a ZTF object is listed only
/// once it has a detection in one of the user's programids.
fn visible_objects(
    survey: &Survey,
    mut filter: mongodb::bson::Document,
    ztf_programids: &[i32],
) -> mongodb::bson::Document {
    if *survey == Survey::Ztf {
        filter.insert("prv_candidates.programid", doc! { "$in": ztf_programids });
    }
    filter
}

async fn nearest_aux<T>(
    db: &Database,
    survey: &Survey,
    other: &Survey,
    (ra, dec): (f64, f64),
    ztf_programids: &[i32],
) -> Result<Option<T>, HttpResponse>
where
    T: serde::de::DeserializeOwned + Send + Sync,
{
    let filter = visible_objects(
        other,
        doc! {
            "coordinates.radec_geojson": {
                "$nearSphere": [ra - 180.0, dec],
                "$maxDistance": xmatch_radius(survey, other),
            },
        },
        ztf_programids,
    );
    db.collection::<T>(&format!("{}_alerts_aux", other))
        .find_one(filter)
        .await
        .map_err(|error| {
            response::internal_error(&format!(
                "error getting nearest {} object: {}",
                other, error
            ))
        })
}

fn ztf_match(ztf_obj: ZtfObject, (ra, dec): (f64, f64), ztf_programids: &[i32]) -> ZtfMatch {
    let (ztf_ra, ztf_dec) = ztf_obj.coordinates.get_radec();
    ZtfMatch {
        object_id: ztf_obj.object_id,
        ra: ztf_ra,
        dec: ztf_dec,
        prv_candidates: ztf_obj
            .prv_candidates
            .into_iter()
            .filter(|c| ztf_programids.contains(&c.prv_candidate.programid))
            .collect(),
        prv_nondetections: ztf_obj
            .prv_nondetections
            .into_iter()
            .filter(|c| ztf_programids.contains(&c.prv_candidate.programid))
            .collect(),
        fp_hists: ztf_obj
            .fp_hists
            .into_iter()
            .filter(|c| ztf_programids.contains(&c.fp_hist.programid))
            .collect(),
        distance_arcsec: flare::spatial::great_circle_distance(ra, dec, ztf_ra, ztf_dec) * 3600.0,
    }
}

fn lsst_match(lsst_obj: LsstObject, (ra, dec): (f64, f64)) -> LsstMatch {
    let (lsst_ra, lsst_dec) = lsst_obj.coordinates.get_radec();
    LsstMatch {
        object_id: lsst_obj.object_id,
        ra: lsst_ra,
        dec: lsst_dec,
        prv_candidates: lsst_obj.prv_candidates,
        fp_hists: lsst_obj.fp_hists,
        distance_arcsec: flare::spatial::great_circle_distance(ra, dec, lsst_ra, lsst_dec) * 3600.0,
    }
}

async fn ground_survey_matches(
    db: &Database,
    survey: &Survey,
    position: (f64, f64),
    ztf_programids: &[i32],
) -> Result<GroundSurveyMatches, HttpResponse> {
    let nearest_ztf =
        nearest_aux::<ZtfObject>(db, survey, &Survey::Ztf, position, ztf_programids).await?;
    let nearest_lsst =
        nearest_aux::<LsstObject>(db, survey, &Survey::Lsst, position, ztf_programids).await?;
    Ok(GroundSurveyMatches {
        ztf: nearest_ztf.map(|ztf_obj| ztf_match(ztf_obj, position, ztf_programids)),
        lsst: nearest_lsst.map(|lsst_obj| lsst_match(lsst_obj, position)),
    })
}

async fn tns_photometry_of(
    db: &Database,
    cross_matches: Option<&HashMap<String, Vec<mongodb::bson::Document>>>,
) -> Option<TnsPhotometry> {
    photometry_for_matches(db, cross_matches)
        .await
        .inspect_err(|error| tracing::warn!("could not read TNS photometry: {error}"))
        .ok()
        .flatten()
}

fn ztf_bad_formatting_message(value: &str) -> String {
    format!(
        "Invalid objectId format: {}. ZTF names must look like ZTF + YY + 7 letters (partial is accepted, can omit the ZTF prefix)",
        value
    )
}

/// Infer survey from objectId value and return normalized id
fn infer_survey_from_objectid(value: &str) -> Result<(Survey, String), String> {
    let trimmed = value.trim();
    let upper = trimmed.to_ascii_uppercase();

    // Handle bare prefix: Z, ZT, or ZTF without any suffix
    if upper == "Z" || upper == "ZT" || upper == "ZTF" {
        return Ok((Survey::Ztf, "ZTF".to_string()));
    }

    // ZTF with complete prefix: only accept full "ZTF" when followed by digits/letters
    let ztf_prefix_re = get_ztf_prefix_regex();
    if let Some(caps) = ztf_prefix_re.captures(&upper) {
        let digits = caps.get(1).unwrap().as_str();
        let letters = caps.get(2).map(|m| m.as_str()).unwrap_or("");

        // If we have letters, require exactly 2 digits
        if !letters.is_empty() && digits.len() != 2 {
            return Err(ztf_bad_formatting_message(value));
        }

        let normalized = format!("ZTF{}{}", digits, letters.to_lowercase());
        return Ok((Survey::Ztf, normalized));
    }

    // ZTF without prefix: 2 digits followed by up to 7 letters -> prepend ZTF
    let ztf_no_prefix_re = get_ztf_no_prefix_regex();
    if let Some(caps) = ztf_no_prefix_re.captures(trimmed) {
        let digits = caps.get(1).unwrap().as_str();
        let letters = caps.get(2).unwrap().as_str();
        return Ok((
            Survey::Ztf,
            format!("ZTF{}{}", digits, letters.to_lowercase()),
        ));
    }

    // Let's have a similar logic for LSST. If we start with L, LS, LSS, or LSST
    if upper == "L" || upper == "LS" || upper == "LSS" || upper == "LSST" {
        return Ok((Survey::Lsst, "".to_string()));
    }

    // then if we have LSST + digits (any length is fine), accept that and return just the digits
    let lsst_re = get_lsst_prefix_regex();
    if let Some(caps) = lsst_re.captures(&upper) {
        let digits = caps.get(1).unwrap().as_str();
        return Ok((Survey::Lsst, digits.to_string()));
    }

    for survey in [Survey::Roman, Survey::Decam] {
        let prefix = format!("{survey}-");
        if !upper.is_empty() && prefix.starts_with(&upper) {
            return Ok((survey, prefix));
        }
        if let Some(digits) = upper
            .strip_prefix(survey.as_str())
            .map(|rest| rest.strip_prefix('-').unwrap_or(rest))
            .filter(|digits| digits.chars().all(|c| c.is_ascii_digit()))
        {
            return Ok((survey, format!("{prefix}{digits}")));
        }
    }

    // DECam: A, C or T + 15 digits + p or m + 6 digits (partial is accepted)
    let decam_re =
        DECAM_REGEX.get_or_init(|| Regex::new(r"^[ACT]\d{0,15}(?:[PM]\d{0,6})?$").unwrap());
    if decam_re.is_match(&upper) {
        return Ok((
            Survey::Decam,
            format!("{}{}", &upper[..1], upper[1..].to_lowercase()),
        ));
    }

    // LSST numeric id
    if trimmed.parse::<u64>().is_ok() {
        return Ok((Survey::Lsst, trimmed.to_string()));
    }

    Err(format!(
        "Invalid objectId format: {}. Could not infer survey from given value",
        value
    ))
}

#[derive(Debug, serde::Deserialize)]
pub struct SearchObjectsQuery {
    object_id: Option<String>,
    ra: Option<f64>,
    dec: Option<f64>,
    radius: Option<f64>,
    #[serde(default = "default_limit")]
    limit: u32,
}

fn default_limit() -> u32 {
    10
}

#[derive(Debug, serde::Serialize, serde::Deserialize, ToSchema)]
struct SearchObjectResult {
    #[serde(rename = "objectId")]
    object_id: String,
    survey: Survey,
    ra: f64,
    dec: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    distance_arcsec: Option<f64>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct ObjectMini {
    #[serde(rename = "_id")]
    object_id: String,
    coordinates: Coordinates,
}

/// Search for objects by partial object ID or sky position across surveys.
///
/// Provide either `object_id` (survey is auto-inferred) or all three of `ra` / `dec` / `radius`
/// for a cone search over every survey the user can read. The two modes are mutually exclusive.
#[utoipa::path(
    get,
    path = "/babamul/objects",
    params(
        ("object_id" = Option<String>, Query, description = "Partial object ID to search for (mutually exclusive with ra/dec/radius)"),
        ("ra" = Option<f64>, Query, description = "Right ascension in degrees [0, 360) for cone search"),
        ("dec" = Option<f64>, Query, description = "Declination in degrees [-90, 90] for cone search"),
        ("radius" = Option<f64>, Query, description = "Search radius in arcseconds (0, 600] for cone search"),
        ("limit" = Option<u32>, Query, description = "Maximum number of results to return (1-100, default 10)"),
    ),
    responses(
        (status = 200, description = "Search results", body = Vec<SearchObjectResult>),
        (status = 400, description = "Invalid query parameters"),
        (status = 500, description = "Internal server error")
    ),
    tags=["Surveys"]
)]
#[get("/objects")]
pub async fn get_objects(
    query: web::Query<SearchObjectsQuery>,
    current_user: Option<web::ReqData<BabamulUser>>,
    db: web::Data<Database>,
) -> HttpResponse {
    let Some(current_user) = current_user else {
        return HttpResponse::Unauthorized().body("Unauthorized");
    };
    let ztf_programids = current_user.ztf_programids();

    let limit = if query.limit < 1 || query.limit > 100 {
        return response::bad_request("Limit must be between 1 and 100");
    } else {
        query.limit as i64
    };

    let has_object_id = query.object_id.is_some();
    let has_position = query.ra.is_some() || query.dec.is_some() || query.radius.is_some();

    if has_object_id && has_position {
        return response::bad_request("Provide either object_id or ra/dec/radius, not both");
    }
    if !has_object_id && !has_position {
        return response::bad_request("Must provide either object_id or ra/dec/radius");
    }

    if has_object_id {
        let object_id = query.object_id.as_deref().unwrap();
        let (survey, normalized_id) = match infer_survey_from_objectid(object_id) {
            Ok(pair) => pair,
            Err(e) => return response::bad_request(&e),
        };
        if let Err(response) = current_user.survey_access(&survey) {
            return response;
        }

        let collection = db.collection::<ObjectMini>(&format!("{}_alerts_aux", survey));
        let filter = visible_objects(
            &survey,
            doc! { "_id": { "$regex": format!("^{}", normalized_id) } },
            &ztf_programids,
        );

        match collection
            .find(filter)
            .sort(doc! { "_id": 1 })
            .limit(limit)
            .await
        {
            Ok(mut cursor) => {
                let mut results = vec![];
                loop {
                    match cursor.try_next().await {
                        Ok(Some(obj)) => {
                            let (ra, dec) = obj.coordinates.get_radec();
                            results.push(SearchObjectResult {
                                object_id: obj.object_id,
                                ra,
                                dec,
                                survey: survey.clone(),
                                distance_arcsec: None,
                            });
                        }
                        Ok(None) => break,
                        Err(error) => {
                            return response::internal_error(&format!(
                                "error searching objects: {}",
                                error
                            ));
                        }
                    }
                }
                response::ok_ser(&format!("Found {} objects", results.len()), results)
            }
            Err(error) => response::internal_error(&format!("error searching objects: {}", error)),
        }
    } else {
        let (ra, dec, radius_arcsec) = match (query.ra, query.dec, query.radius) {
            (Some(ra), Some(dec), Some(r)) => (ra, dec, r),
            _ => {
                return response::bad_request(
                    "Must provide ra, dec, and radius together for position search",
                )
            }
        };

        if ra < 0.0 || ra >= 360.0 {
            return response::bad_request("ra must be in [0, 360)");
        }
        if dec < -90.0 || dec > 90.0 {
            return response::bad_request("dec must be in [-90, 90]");
        }
        if radius_arcsec <= 0.0 || radius_arcsec > 600.0 {
            return response::bad_request(
                "radius must be greater than 0 and at most 600 arcseconds",
            );
        }

        let radius_radians = (radius_arcsec / 3600.0_f64).to_radians();
        let near_filter = doc! {
            "coordinates.radec_geojson": {
                "$nearSphere": [ra - 180.0, dec],
                "$maxDistance": radius_radians,
            }
        };

        let mut results: Vec<SearchObjectResult> = vec![];

        let surveys = [Survey::Ztf, Survey::Lsst, Survey::Roman, Survey::Decam];
        for survey in surveys
            .into_iter()
            .filter(|survey| current_user.survey_access(survey).is_ok())
        {
            let collection = db.collection::<ObjectMini>(&format!("{}_alerts_aux", survey));
            let filter = visible_objects(&survey, near_filter.clone(), &ztf_programids);
            match collection.find(filter).limit(limit).await {
                Ok(mut cursor) => {
                    while let Ok(Some(obj)) = cursor.try_next().await {
                        let (obj_ra, obj_dec) = obj.coordinates.get_radec();
                        results.push(SearchObjectResult {
                            object_id: obj.object_id,
                            ra: obj_ra,
                            dec: obj_dec,
                            survey: survey.clone(),
                            distance_arcsec: Some(
                                flare::spatial::great_circle_distance(ra, dec, obj_ra, obj_dec)
                                    * 3600.0,
                            ),
                        });
                    }
                }
                Err(error) => {
                    return response::internal_error(&format!(
                        "error searching {} objects: {}",
                        survey, error
                    ));
                }
            }
        }

        results.sort_by(|a, b| {
            a.distance_arcsec
                .unwrap_or(f64::MAX)
                .partial_cmp(&b.distance_arcsec.unwrap_or(f64::MAX))
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        results.truncate(limit as usize);

        response::ok_ser(&format!("Found {} objects", results.len()), results)
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, ToSchema)]
struct ObjectsConeSearchQuery {
    coordinates: HashMap<String, [f64; 2]>,
    radius_arcsec: f64,
}

/// Perform a cone search around given coordinates for a specified survey.
#[utoipa::path(
    post,
    path = "/babamul/surveys/{survey}/objects/cone-search",
    params(
        ("survey" = Survey, Path, description = "Survey to search in: ztf, lsst, roman, or decam with DECam access"),
    ),
    request_body = ObjectsConeSearchQuery,
    responses(
        (status = 200, description = "Cone search results", body = HashMap<String, Vec<SearchObjectResult>>),
        (status = 400, description = "Invalid query parameters"),
        (status = 500, description = "Internal server error")
    ),
    tags=["Surveys"]
)]
#[post("/surveys/{survey}/objects/cone-search")]
pub async fn cone_search_objects(
    path: web::Path<Survey>,
    query: web::Json<ObjectsConeSearchQuery>,
    current_user: Option<web::ReqData<BabamulUser>>,
    db: web::Data<Database>,
) -> HttpResponse {
    let Some(current_user) = current_user else {
        return HttpResponse::Unauthorized().body("Unauthorized");
    };

    let radius_arcsec = query.radius_arcsec;
    if radius_arcsec <= 0.0 || radius_arcsec > 600.0 {
        return response::bad_request("radius_arcsec must be between 0 and 600");
    }

    // we must have more than 0 and less than 1000 coordinate pairs
    // to prevent expensive queries that could potentially timeout the server
    let coordinates = &query.coordinates;
    if coordinates.is_empty() || coordinates.len() > 1000 {
        return response::bad_request(
            "Must provide between 1 and 1000 coordinate pairs for cone search",
        );
    }

    let radius_radians = (radius_arcsec / 3600.0).to_radians();
    let mut results: HashMap<String, Vec<SearchObjectResult>> = HashMap::new();

    let survey = path.into_inner();
    if let Err(response) = current_user.survey_access(&survey) {
        return response;
    }
    let ztf_programids = current_user.ztf_programids();
    let collection = db.collection::<ObjectMini>(&format!("{}_alerts_aux", survey));
    for (object_name, radec) in coordinates {
        if radec.len() != 2 {
            return response::bad_request(&format!(
                "Invalid coordinates for {}: must be an array of [ra, dec]",
                object_name
            ));
        }

        let ra = radec[0];
        let dec = radec[1];
        if ra < 0.0 || ra >= 360.0 {
            return response::bad_request(&format!(
                "Invalid RA for object {}: must be in [0, 360)",
                object_name
            ));
        }
        if dec < -90.0 || dec > 90.0 {
            return response::bad_request(&format!(
                "Invalid Dec for object {}: must be in [-90, 90]",
                object_name
            ));
        }
        let filter = visible_objects(
            &survey,
            doc! {
                "coordinates.radec_geojson": {
                    "$geoWithin": {
                        "$centerSphere": [
                            [ra - 180.0, dec],
                            radius_radians
                        ]
                    }
                }
            },
            &ztf_programids,
        );

        match collection.find(filter).await {
            Ok(mut cursor) => {
                let mut matches = vec![];
                while let Ok(Some(obj)) = cursor.try_next().await {
                    matches.push(SearchObjectResult {
                        object_id: obj.object_id,
                        ra: obj.coordinates.get_radec().0,
                        dec: obj.coordinates.get_radec().1,
                        survey: survey.clone(),
                        distance_arcsec: None,
                    });
                }
                results.insert(object_name.clone(), matches);
            }
            Err(error) => {
                return response::internal_error(&format!(
                    "error performing cone search for {}: {}",
                    object_name, error
                ));
            }
        }
    }
    response::ok_ser("Cone search completed", results)
}

#[derive(Debug, serde::Serialize, serde::Deserialize, ToSchema)]
struct XmatchResponse {
    status: String,
    message: String,
    data: serde_json::Value,
}

/// Fetch an object's cross-matches (from a given survey's alert stream) by its object ID
#[utoipa::path(
    get,
    path = "/babamul/surveys/{survey}/objects/{object_id}/cross-matches",
    params(
        ("survey" = Survey, Path, description = "Name of the survey: ztf, lsst, roman, or decam with DECam access"),
        ("object_id" = String, Path, description = "ID of the object to retrieve"),
    ),
    responses(
        (status = 200, description = "Object found", body = XmatchResponse),
        (status = 404, description = "Object not found"),
        (status = 500, description = "Internal server error")
    ),
    tags=["Surveys"]
)]
#[get("/surveys/{survey}/objects/{object_id}/cross-matches")]
pub async fn get_object_xmatches(
    path: web::Path<(Survey, String)>,
    current_user: Option<web::ReqData<BabamulUser>>,
    db: web::Data<Database>,
) -> HttpResponse {
    let Some(current_user) = current_user else {
        return HttpResponse::Unauthorized().body("Unauthorized");
    };

    let (survey, object_id) = path.into_inner();
    if let Err(response) = current_user.survey_access(&survey) {
        return response;
    }
    let aux_collection: Collection<mongodb::bson::Document> =
        db.collection(&format!("{}_alerts_aux", survey));

    let aux_entry = match aux_collection
        .find_one(doc! {
            "_id": &object_id,
        })
        .projection(doc! {
            "_id": 1,
            "cross_matches": 1,
        })
        .await
    {
        Ok(entry) => match entry {
            Some(doc) => doc,
            None => {
                return response::not_found(&format!(
                    "no aux entry found for object id {}",
                    object_id
                ));
            }
        },
        Err(error) => {
            return response::internal_error(&format!("error getting documents: {}", error));
        }
    };

    let cross_matches: HashMap<String, Vec<mongodb::bson::Document>> =
        match aux_entry.get_document("cross_matches") {
            Ok(matches_doc) => matches_doc
                .iter()
                .map(|(catalog, matches)| {
                    let matches_array = match matches.as_array() {
                        Some(arr) => arr
                            .iter()
                            .filter_map(|m| m.as_document().cloned())
                            .collect::<Vec<mongodb::bson::Document>>(),
                        None => vec![],
                    };
                    (catalog.clone(), matches_array)
                })
                .collect::<HashMap<String, Vec<mongodb::bson::Document>>>(),
            Err(_) => HashMap::new(),
        };

    let response = XmatchResponse {
        status: "success".to_string(),
        message: format!("Found cross-matches for object {}", object_id),
        data: serde_json::json!(cross_matches),
    };
    HttpResponse::Ok().json(response)
}

#[derive(Debug, serde::Serialize, serde::Deserialize, ToSchema)]
struct BatchXmatchQuery {
    #[serde(rename = "objectIds", alias = "object_ids")]
    object_ids: Vec<String>,
}

#[derive(Debug, serde::Serialize, serde::Deserialize, ToSchema)]
struct BatchXmatchResponse {
    status: String,
    message: String,
    // Map of object ID to their cross-matches, where cross-matches are represented as a map of catalog name
    // to list of matches (as JSON values since the structure can vary widely between catalogs)
    data: HashMap<String, HashMap<String, Vec<serde_json::Value>>>,
}

/// Fetch cross-matches for a batch of object IDs.
#[utoipa::path(
    post,
    path = "/babamul/surveys/{survey}/objects/cross-matches",
    params(
        ("survey" = Survey, Path, description = "Name of the survey: ztf, lsst, roman, or decam with DECam access"),
    ),
    request_body = BatchXmatchQuery,
    responses(
        (status = 200, description = "Cross-matches found", body = BatchXmatchResponse),
        (status = 400, description = "Invalid request"),
        (status = 500, description = "Internal server error")
    ),
    tags=["Surveys"]
)]
#[post("/surveys/{survey}/objects/cross-matches")]
pub async fn get_objects_xmatches(
    path: web::Path<(Survey,)>,
    query: web::Json<BatchXmatchQuery>,
    current_user: Option<web::ReqData<BabamulUser>>,
    db: web::Data<Database>,
) -> HttpResponse {
    let Some(current_user) = current_user else {
        return HttpResponse::Unauthorized().body("Unauthorized");
    };
    let survey = path.into_inner().0;
    if let Err(response) = current_user.survey_access(&survey) {
        return response;
    }
    let aux_collection: Collection<mongodb::bson::Document> =
        db.collection(&format!("{}_alerts_aux", survey));

    let object_ids = &query.object_ids;
    // We require at least 1 and at most 1000 object IDs to prevent expensive queries that could potentially timeout the server
    if object_ids.is_empty() || object_ids.len() > 1000 {
        return response::bad_request("Must provide between 1 and 1000 object IDs");
    }
    let mut cursor = match aux_collection
        .find(doc! {
            "_id": { "$in": object_ids },
        })
        .projection(doc! {
            "_id": 1,
            "cross_matches": 1,
        })
        .await
    {
        Ok(cursor) => cursor,
        Err(error) => {
            return response::internal_error(&format!("error querying database: {}", error));
        }
    };

    let mut cross_matches_map = HashMap::new();
    while let Ok(Some(doc)) = cursor.try_next().await {
        let object_id = match doc.get_str("_id") {
            Ok(id) => id.to_string(),
            Err(_) => continue,
        };
        let cross_matches: HashMap<String, Vec<serde_json::Value>> = match doc
            .get_document("cross_matches")
        {
            Ok(matches_doc) => matches_doc
                .iter()
                .map(|(catalog, matches)| {
                    let matches_array = match matches.as_array() {
                        Some(arr) => arr
                            .iter()
                            .filter_map(|m| m.as_document().cloned())
                            .map(|doc| serde_json::to_value(doc).unwrap_or(serde_json::Value::Null))
                            .collect::<Vec<serde_json::Value>>(),
                        None => vec![],
                    };
                    (catalog.clone(), matches_array)
                })
                .collect::<HashMap<String, Vec<serde_json::Value>>>(),
            Err(_) => HashMap::new(),
        };
        cross_matches_map.insert(object_id, cross_matches);
    }

    let response = BatchXmatchResponse {
        status: "success".to_string(),
        message: format!(
            "Found cross-matches for {} objects",
            cross_matches_map.len()
        ),
        data: cross_matches_map,
    };
    HttpResponse::Ok().json(response)
}

#[derive(Debug, serde::Serialize, serde::Deserialize, ToSchema)]
pub struct ClassificationModelInfo {
    /// Identifier to send back in the `model` field of a classify request.
    id: String,
    name: String,
    description: String,
}

/// List the Hyrax models that can be run on demand against objects of a survey.
///
/// Every model registered for the survey is reported and every one of them can be
/// selected: whether a model can answer is decided when it is run, not here. The
/// class labels are left out because the model names its own in the classify result.
#[utoipa::path(
    get,
    path = "/babamul/surveys/{survey}/classification-models",
    params(
        ("survey" = Survey, Path, description = "Name of the survey: ztf, lsst, roman, or decam with DECam access"),
    ),
    responses(
        (status = 200, description = "Available models", body = Vec<ClassificationModelInfo>),
        (status = 500, description = "Internal server error")
    ),
    tags=["Surveys"]
)]
#[get("/surveys/{survey}/classification-models")]
pub async fn get_classification_models(path: web::Path<Survey>) -> HttpResponse {
    let survey = path.into_inner();
    let models: Vec<ClassificationModelInfo> = HYRAX_MODELS
        .iter()
        .filter(|spec| spec.surveys.contains(&survey))
        .map(|spec| ClassificationModelInfo {
            id: spec.id.to_string(),
            name: spec.name.to_string(),
            description: spec.description.to_string(),
        })
        .collect();

    response::ok_ser(&format!("Found {} models", models.len()), models)
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, ToSchema)]
pub struct ClassifyObjectQuery {
    /// Id of the model to run, as returned by the classification-models endpoint.
    model: String,
}

/// An alert as a model sees it: the candidate block and whatever enrichment the
/// ingest workers already attached to it.
///
/// Its own type rather than the object endpoint's response: classify sends the
/// brightest alert, not the newest, and has no use for cross-survey matches.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct ScoredZtfAlert {
    candidate: ZtfCandidate,
    properties: Option<ZtfAlertProperties>,
    classifications: Option<ZtfAlertClassifications>,
}

/// LSST counterpart of [`ScoredZtfAlert`]. LSST alerts carry no `classifications`.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct ScoredLsstAlert {
    candidate: LsstCandidate,
    properties: Option<LsstAlertProperties>,
}

/// The object's light curve and cross-matches, from its aux document.
async fn fetch_object_photometry(
    db: &Database,
    survey: &Survey,
    object_id: &str,
) -> Result<(serde_json::Value, serde_json::Value), HttpResponse> {
    let aux_filter = doc! { "_id": object_id };
    let not_found = || response::not_found(&format!("no object found with id {}", object_id));

    match survey {
        Survey::Ztf => {
            let aux: ZtfObject = db
                .collection("ZTF_alerts_aux")
                .find_one(aux_filter)
                .await
                .map_err(aux_lookup_error(object_id))?
                .ok_or_else(not_found)?;

            // Model inputs stay on public ZTF alerts (programid 1).
            Ok((
                serde_json::json!({
                    "prv_candidates": aux.prv_candidates
                        .into_iter()
                        .filter(|c| c.prv_candidate.programid == 1)
                        .collect::<Vec<_>>(),
                    "prv_nondetections": aux.prv_nondetections
                        .into_iter()
                        .filter(|c| c.prv_candidate.programid == 1)
                        .collect::<Vec<_>>(),
                    "fp_hists": aux.fp_hists
                        .into_iter()
                        .filter(|c| c.fp_hist.programid == 1)
                        .collect::<Vec<_>>(),
                }),
                serde_json::json!(aux.cross_matches),
            ))
        }
        Survey::Lsst => {
            let aux: LsstObject = db
                .collection("LSST_alerts_aux")
                .find_one(aux_filter)
                .await
                .map_err(aux_lookup_error(object_id))?
                .ok_or_else(not_found)?;

            Ok((
                serde_json::json!({
                    "prv_candidates": aux.prv_candidates,
                    "fp_hists": aux.fp_hists,
                }),
                serde_json::json!(aux.cross_matches),
            ))
        }
        _ => Err(response::bad_request(
            "Invalid survey specified, only ZTF and LSST are supported",
        )),
    }
}

/// Error mapper for the aux-document lookup, kept out of the branches above so both
/// surveys report the failure the same way.
fn aux_lookup_error(object_id: &str) -> impl Fn(mongodb::error::Error) -> HttpResponse + '_ {
    move |error| {
        response::internal_error(&format!(
            "error getting aux entry for object {}: {}",
            object_id, error
        ))
    }
}

/// The object's brightest public alert as JSON, the same default the cutouts
/// endpoint shows. `Null` when it cannot be read: it is context for the model, so
/// losing it does not fail the run.
async fn fetch_brightest_alert(
    db: &Database,
    survey: &Survey,
    object_id: &str,
) -> serde_json::Value {
    let mut filter = doc! { "objectId": object_id };
    // Lowest mag is brightest.
    let sort = doc! { "candidate.magpsf": 1 };
    let alert = match survey {
        Survey::Ztf => {
            filter.insert("candidate.programid", 1);
            db.collection::<ScoredZtfAlert>("ZTF_alerts")
                .find_one(filter)
                .sort(sort)
                .await
                .map(|alert| alert.map(serde_json::to_value))
        }
        Survey::Lsst => db
            .collection::<ScoredLsstAlert>("LSST_alerts")
            .find_one(filter)
            .sort(sort)
            .await
            .map(|alert| alert.map(serde_json::to_value)),
        _ => return serde_json::Value::Null,
    };

    match alert {
        Ok(Some(Ok(alert))) => alert,
        Ok(None) => serde_json::Value::Null,
        Ok(Some(Err(error))) => {
            tracing::warn!(object = object_id, %error, "could not serialize the brightest alert");
            serde_json::Value::Null
        }
        Err(error) => {
            tracing::warn!(object = object_id, %error, "could not read the brightest alert");
            serde_json::Value::Null
        }
    }
}

/// Gather what a model run sends: the object's light curve, plus its brightest
/// alert and cross-matches as metadata.
async fn fetch_hyrax_object_inputs(
    db: &Database,
    survey: &Survey,
    object_id: &str,
) -> Result<HyraxInput, HttpResponse> {
    let (photometry, alert) = futures::join!(
        fetch_object_photometry(db, survey, object_id),
        fetch_brightest_alert(db, survey, object_id),
    );
    let (photometry, cross_matches) = photometry?;

    Ok(HyraxInput {
        photometry,
        metadata: serde_json::json!({
            "objectId": object_id,
            "survey": survey.to_string(),
            "alert": alert,
            "cross_matches": cross_matches,
        }),
    })
}

#[derive(Debug, serde::Serialize, serde::Deserialize, ToSchema)]
pub struct ClassifyObjectResult {
    /// Id of the model that produced this result.
    model: String,
    /// Class name -> probability. The model names its own classes.
    classes: HashMap<String, f32>,
    /// Highest-probability class.
    pred_class: String,
    /// Evidential uncertainty: how little evidence the model had to go on, from 0
    /// (well-evidenced) to 1.
    vacuity: f32,
    /// Entropy of the predicted class distribution.
    predictive_entropy: f32,
    /// How many photometry points the model actually used.
    n_events_used: usize,
}

/// Run a Hyrax model against a single object, on demand.
///
/// The model scores the object's whole light curve, out of process: the API gathers
/// the photometry and hands it to the model's inference service.
///
/// Results are returned to the caller only — unlike the classifications produced by
/// the enrichment worker at ingest time, they are not persisted onto the object.
#[utoipa::path(
    post,
    path = "/babamul/surveys/{survey}/objects/{object_id}/classify",
    params(
        ("survey" = Survey, Path, description = "Name of the survey: ztf, lsst, roman, or decam with DECam access"),
        ("object_id" = String, Path, description = "ID of the object to classify"),
    ),
    request_body = ClassifyObjectQuery,
    responses(
        (status = 200, description = "Classification result", body = ClassifyObjectResult),
        (status = 400, description = "Unknown model, model not supported for this survey, or the object's data gave the model nothing to score"),
        (status = 404, description = "Object not found"),
        (status = 503, description = "The model's inference service is unreachable or not ready"),
        (status = 500, description = "Internal server error")
    ),
    tags=["Surveys"]
)]
#[post("/surveys/{survey}/objects/{object_id}/classify")]
pub async fn classify_object(
    path: web::Path<(Survey, String)>,
    query: web::Json<ClassifyObjectQuery>,
    db: web::Data<Database>,
) -> HttpResponse {
    let (survey, object_id) = path.into_inner();
    let model_id = query.into_inner().model;

    let spec = match find_model_spec(&model_id) {
        Some(spec) => spec,
        None => {
            return response::bad_request(&format!("Unknown model: {}", model_id));
        }
    };
    if !spec.surveys.contains(&survey) {
        return response::bad_request(&format!(
            "Model {} does not support survey {}",
            spec.id, survey
        ));
    }
    // Nothing else is checked before the run: a model whose service is not running
    // fails below, with the reason the service gives, rather than being refused here.

    let input = match fetch_hyrax_object_inputs(&db, &survey, &object_id).await {
        Ok(input) => input,
        Err(response) => return response,
    };

    match classify_with_service(spec, &object_id, &input).await {
        Ok(result) => response::ok_ser(
            &format!("Ran {} on object {}", spec.id, object_id),
            ClassifyObjectResult {
                model: spec.id.to_string(),
                classes: result.classes,
                pred_class: result.pred_class,
                vacuity: result.vacuity,
                predictive_entropy: result.predictive_entropy,
                n_events_used: result.n_events_used,
            },
        ),
        Err(HyraxPredictError::Unclassifiable { detail }) => response::bad_request(&format!(
            "Model {} could not classify {}: {}",
            spec.id, object_id, detail
        )),
        Err(
            error @ (HyraxPredictError::ServiceUnreachable { .. }
            | HyraxPredictError::ServiceNotReady { .. }),
        ) => {
            tracing::error!(model = spec.id, %error, "Hyrax inference service is unavailable");
            response::service_unavailable(&format!("Model {} is not available", spec.id))
        }
        Err(error) => {
            tracing::error!(model = spec.id, %error, "Hyrax inference failed");
            response::internal_error(&format!("error running model {}: {}", spec.id, error))
        }
    }
}
