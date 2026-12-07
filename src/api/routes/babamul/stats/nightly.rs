use super::STATS_COLLECTION;
use crate::api::models::response;
use crate::api::routes::babamul::BabamulSurvey;
use crate::utils::db::count_alerts_for_night;
use crate::utils::enums::Survey;
use actix_web::{get, web, HttpResponse};
use chrono::{DateTime, Duration, NaiveDate, Utc};
use clap::ValueEnum;
use futures::{StreamExt, TryStreamExt};
use mongodb::{bson::doc, Collection, Database};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap};
use utoipa::ToSchema;

/// MongoDB cache document storing the alert count for a single survey/night,
/// keyed by `_id` (`nightly_stats_<survey>_<date>`) with the expiration timestamp.
#[derive(Debug, Serialize, Deserialize)]
struct NightlyStatCache {
    #[serde(rename = "_id")]
    id: String,
    survey: Survey,
    date: String,
    n_alerts: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    n_private: Option<u64>,
    updated_at: f64,
    cache_until: f64,
}

/// Per-night alert counts returned by the `/babamul/stats/nightly` endpoint.
/// Survey fields are populated only when the corresponding survey is requested.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct NightlyStat {
    pub date: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ztf: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ztf_private: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lsst: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub decam: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub winter: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub askap: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub argus: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub roman: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fritz: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub desi: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sdss: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lamost: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fourmost: Option<u64>,
    /// The night of each requested survey, keyed like the counts.
    pub windows: BTreeMap<String, NightWindow>,
}

/// An observing night, from local noon to local noon at the observatory.
#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct NightWindow {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

/// Query parameters for the nightly stats endpoint: the date range (inclusive)
/// and an optional survey filter (`ztf` or `lsst`).
#[derive(Debug, Deserialize, ToSchema)]
pub struct StatsQuery {
    pub start_date: String,
    pub end_date: String,
    pub survey: Option<BabamulSurvey>,
}

pub(super) const NIGHTLY_STATS_CACHE_PREFIX: &str = "nightly_stats_";

fn cache_id(survey: &Survey, date: &NaiveDate) -> String {
    format!(
        "{}{}_{}",
        NIGHTLY_STATS_CACHE_PREFIX,
        survey,
        date.format("%Y-%m-%d")
    )
}

/// Cache duration (in seconds) grows with the age of the night.
///
/// - 0–2 days: 30 minutes — the night may still be ingesting, count changes fast.
/// - 3–7 days: 1 day.
/// - >7 days: 1 year.
fn cache_duration_secs(date: &NaiveDate, today: &NaiveDate) -> f64 {
    let age_days = (*today - *date).num_days();
    match age_days {
        ..=2 => 30.0 * 60.0,
        3..=7 => 24.0 * 3600.0,
        _ => 365.0 * 24.0 * 3600.0,
    }
}

/// Get nightly alert counts for a date range.
///
/// Returns the number of alerts processed per night (noon-to-noon JD window).
/// Without the `survey` query parameter, returns stats for every survey BOOM ingests.
/// `ztf` counts the public alerts (programid 1) and `ztf_private` the partnership
/// and Caltech ones (programid 2 and 3).
/// Results are cached in MongoDB; cache lifetime grows with the age of the night.
#[utoipa::path(
    get,
    path = "/babamul/stats/nightly",
    params(
        ("start_date" = String, Query, description = "Start date (YYYY-MM-DD); must be on or after 2018-01-01."),
        ("end_date" = String, Query, description = "End date (YYYY-MM-DD); cannot be in the future."),
        ("survey" = Option<BabamulSurvey>, Query, description = "Optional survey filter (ztf or lsst)."),
    ),
    responses(
        (status = 200, description = "Stats retrieved", body = Vec<NightlyStat>),
        (status = 400, description = "Invalid parameters"),
        (status = 500, description = "Internal server error")
    ),
    tags = ["Stats"]
)]
#[get("/stats/nightly")]
pub async fn get_nightly_stats(
    query: web::Query<StatsQuery>,
    db: web::Data<Database>,
) -> HttpResponse {
    let surveys: Vec<Survey> = query
        .survey
        .map(|s| vec![s.into()])
        .unwrap_or_else(|| Survey::value_variants().to_vec());

    let start_date = match NaiveDate::parse_from_str(&query.start_date, "%Y-%m-%d") {
        Ok(d) => d,
        Err(_) => return response::bad_request("Invalid start_date, expected YYYY-MM-DD"),
    };
    let end_date = match NaiveDate::parse_from_str(&query.end_date, "%Y-%m-%d") {
        Ok(d) => d,
        Err(_) => return response::bad_request("Invalid end_date, expected YYYY-MM-DD"),
    };
    if end_date < start_date {
        return response::bad_request("end_date must be >= start_date");
    }

    // ZTF first light was Nov 2017, regular survey operations began Mar 2018.
    let min_start_date = NaiveDate::from_ymd_opt(2018, 1, 1).unwrap();
    if start_date < min_start_date {
        return response::bad_request("start_date must be on or after 2018-01-01");
    }

    let today = Utc::now().date_naive();
    let now_ts = Utc::now().timestamp() as f64;

    if end_date > today {
        return response::bad_request("end_date cannot be in the future");
    }

    let stats_collection: Collection<NightlyStatCache> = db.collection(STATS_COLLECTION);

    let mut all_dates: Vec<NaiveDate> = Vec::new();
    let mut d = start_date;
    while d <= end_date {
        all_dates.push(d);
        d += Duration::days(1);
    }

    // Read all relevant cache entries in a single query
    let cache_keys: Vec<String> = surveys
        .iter()
        .flat_map(|s| all_dates.iter().map(move |d| cache_id(s, d)))
        .collect();

    let mut cache_counts: HashMap<(Survey, NaiveDate), (u64, Option<u64>)> = HashMap::new();
    match stats_collection
        .find(doc! {
            "_id": { "$in": &cache_keys },
            "cache_until": { "$gt": now_ts },
        })
        .await
    {
        Ok(mut cursor) => {
            while let Ok(Some(doc)) = cursor.try_next().await {
                let Ok(date) = NaiveDate::parse_from_str(&doc.date, "%Y-%m-%d") else {
                    continue;
                };
                if doc.survey == Survey::Ztf && doc.n_private.is_none() {
                    continue;
                }
                cache_counts.insert((doc.survey, date), (doc.n_alerts, doc.n_private));
            }
        }
        Err(e) => {
            tracing::warn!("Failed to read nightly stat cache: {}", e);
        }
    }

    // For each missing (survey, night), count alerts in parallel.
    let mut fresh_counts: HashMap<(Survey, NaiveDate), (u64, Option<u64>)> = HashMap::new();
    for survey in &surveys {
        let missing: Vec<NaiveDate> = all_dates
            .iter()
            .copied()
            .filter(|d| !cache_counts.contains_key(&(survey.clone(), *d)))
            .collect();

        if missing.is_empty() {
            continue;
        }

        let count_futures = missing.into_iter().map(|date| {
            let db = db.clone();
            let survey = survey.clone();
            async move {
                let counts = if survey == Survey::Ztf {
                    let (public, private) = futures::try_join!(
                        count_alerts_for_night(&db, &survey, &date, Some(&[1])),
                        count_alerts_for_night(&db, &survey, &date, Some(&[2, 3])),
                    )?;
                    (public, Some(private))
                } else {
                    (
                        count_alerts_for_night(&db, &survey, &date, None).await?,
                        None,
                    )
                };
                Ok::<_, mongodb::error::Error>((survey, date, counts))
            }
        });

        let results: Vec<(Survey, NaiveDate, (u64, Option<u64>))> =
            match futures::stream::iter(count_futures)
                .buffer_unordered(30)
                .try_collect()
                .await
            {
                Ok(r) => r,
                Err(e) => {
                    return response::internal_error(&format!(
                        "Error counting alerts for {}: {}",
                        survey, e
                    ));
                }
            };
        for (survey, date, counts) in results {
            fresh_counts.insert((survey, date), counts);
        }
    }

    // Upsert fresh counts into the cache in parallel
    let upserts: Vec<_> = fresh_counts
        .iter()
        .map(|((survey, date), (n_alerts, n_private))| {
            let cache_secs = cache_duration_secs(date, &today);
            let id = cache_id(survey, date);
            let cache_doc = NightlyStatCache {
                id: id.clone(),
                survey: survey.clone(),
                date: date.format("%Y-%m-%d").to_string(),
                n_alerts: *n_alerts,
                n_private: *n_private,
                updated_at: now_ts,
                cache_until: now_ts + cache_secs,
            };
            let coll = stats_collection.clone();
            async move {
                if let Err(e) = coll
                    .replace_one(doc! { "_id": &id }, &cache_doc)
                    .upsert(true)
                    .await
                {
                    tracing::warn!("Failed to upsert nightly stat cache for {}: {}", id, e);
                }
            }
        })
        .collect();
    futures::future::join_all(upserts).await;

    let results: Vec<NightlyStat> = all_dates
        .iter()
        .map(|date| {
            let counts = |survey: Survey| {
                surveys.contains(&survey).then(|| {
                    let key = (survey, *date);
                    cache_counts
                        .get(&key)
                        .or_else(|| fresh_counts.get(&key))
                        .copied()
                        .unwrap_or_default()
                })
            };
            let count = |survey: Survey| counts(survey).map(|(n, _)| n);
            NightlyStat {
                date: date.format("%Y-%m-%d").to_string(),
                ztf: count(Survey::Ztf),
                ztf_private: counts(Survey::Ztf).and_then(|(_, n)| n),
                lsst: count(Survey::Lsst),
                decam: count(Survey::Decam),
                winter: count(Survey::Winter),
                askap: count(Survey::Askap),
                argus: count(Survey::Argus),
                roman: count(Survey::Roman),
                fritz: count(Survey::Fritz),
                desi: count(Survey::Desi),
                sdss: count(Survey::Sdss),
                lamost: count(Survey::Lamost),
                fourmost: count(Survey::Fourmost),
                windows: surveys
                    .iter()
                    .map(|survey| {
                        let (start, end) = survey.night_window(date);
                        (survey.as_str().to_lowercase(), NightWindow { start, end })
                    })
                    .collect(),
            }
        })
        .collect();

    response::ok(
        &format!("nightly stats for {} nights", results.len()),
        serde_json::json!(results),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::NaiveDate;

    #[test]
    fn test_cache_duration() {
        let today = NaiveDate::from_ymd_opt(2024, 6, 15).unwrap();
        let days_ago = |n: i64| today - Duration::days(n);

        // 0 days ago -> 30 min
        assert_eq!(cache_duration_secs(&days_ago(0), &today), 1800.0);
        // 1 day ago -> 30 min
        assert_eq!(cache_duration_secs(&days_ago(1), &today), 1800.0);
        // 2 days ago -> 30 min (upper bound of the short-cache window)
        assert_eq!(cache_duration_secs(&days_ago(2), &today), 1800.0);
        // 3 days ago -> 1 day (lower bound of the 3–7 day window)
        assert_eq!(cache_duration_secs(&days_ago(3), &today), 86400.0);
        // 7 days ago -> 1 day (upper bound of the 3–7 day window)
        assert_eq!(cache_duration_secs(&days_ago(7), &today), 86400.0);
        // 8 days ago -> 1 year (lower bound of the long-cache window)
        assert_eq!(cache_duration_secs(&days_ago(8), &today), 31536000.0);
    }
}
