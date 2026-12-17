//! Matching alert positions against the skymaps of recent, significant
//! gravitational-wave events.

use super::{notices::datetime_to_jd, GcnCollections};
use crate::utils::moc::{parse_skymap_bytes, CredibleArea};
use apache_avro_macros::serdavro;
use chrono::Utc;
use futures::TryStreamExt;
use mongodb::bson::{doc, Document};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::{Duration, Instant};
use tracing::warn;

/// The widest credible region an alert may fall in to match.
pub const GW_MATCH_CREDIBLE_LEVEL: f64 = 0.95;
/// Days after an event during which its alerts match, as SkyPortal's `max_event_age`.
pub const GW_MATCH_WINDOW_DAYS: f64 = 31.0;
const REFRESH_INTERVAL: Duration = Duration::from_secs(60);

/// A gravitational-wave localization an alert falls inside.
#[serdavro]
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, utoipa::ToSchema)]
pub struct GwMatch {
    /// The `gcn_events` `_id`: the trigger time to the second.
    pub event: String,
    /// The event's aliases, e.g. `IGWN#S261128a`.
    pub aliases: Vec<String>,
    /// The event's tags, e.g. `BNS` or `HasNS`.
    pub tags: Vec<String>,
    /// The `gcn_localizations` `_id` of the event's latest skymap.
    pub localization: String,
    /// The smallest credible level whose region contains the alert.
    pub credible_level: f64,
    /// Days from the event to the alert.
    pub delta_t: f64,
}

struct GwLocalization {
    event: String,
    aliases: Vec<String>,
    tags: Vec<String>,
    trigger_jd: f64,
    localization: String,
    area: CredibleArea,
}

impl GwLocalization {
    fn matches(&self, ra: f64, dec: f64, jd: f64) -> Option<GwMatch> {
        let delta_t = jd - self.trigger_jd;
        if !(0.0..=GW_MATCH_WINDOW_DAYS).contains(&delta_t) {
            return None;
        }
        let credible_level = self
            .area
            .credible_level_at(ra, dec)
            .filter(|&level| level <= GW_MATCH_CREDIBLE_LEVEL)?;
        Some(GwMatch {
            event: self.event.clone(),
            aliases: self.aliases.clone(),
            tags: self.tags.clone(),
            localization: self.localization.clone(),
            credible_level,
            delta_t,
        })
    }
}

/// The latest skymap of every significant, unretracted GW event in the last
/// [`GW_MATCH_WINDOW_DAYS`], reloaded at most once a minute.
pub struct ActiveGwLocalizations {
    gcn: GcnCollections,
    localizations: Vec<GwLocalization>,
    refreshed_at: Option<Instant>,
}

impl ActiveGwLocalizations {
    pub fn new(gcn: GcnCollections) -> Self {
        ActiveGwLocalizations {
            gcn,
            localizations: Vec::new(),
            refreshed_at: None,
        }
    }

    /// On failure the previous localizations are kept, so a database hiccup
    /// leaves matching stale for a minute rather than off.
    pub async fn refresh_if_stale(&mut self) {
        if self
            .refreshed_at
            .is_some_and(|at| at.elapsed() < REFRESH_INTERVAL)
        {
            return;
        }
        self.refreshed_at = Some(Instant::now());
        if let Err(error) = self.refresh(datetime_to_jd(Utc::now())).await {
            warn!(%error, "cannot reload the active GW localizations");
        }
    }

    pub async fn refresh(&mut self, now_jd: f64) -> Result<(), mongodb::error::Error> {
        let events: Vec<Document> = self
            .gcn
            .events
            .find(doc! {
                "tags": { "$all": ["GW", "Significant"], "$nin": ["retracted"] },
                "trigger_jd": { "$gte": now_jd - GW_MATCH_WINDOW_DAYS },
            })
            .projection(doc! { "aliases": 1, "tags": 1, "trigger_jd": 1 })
            .await?
            .try_collect()
            .await?;

        let mut known: HashMap<String, GwLocalization> = self
            .localizations
            .drain(..)
            .map(|l| (l.localization.clone(), l))
            .collect();
        for event in events {
            let (Ok(id), Ok(trigger_jd)) = (event.get_str("_id"), event.get_f64("trigger_jd"))
            else {
                continue;
            };
            let Some(latest) = self
                .gcn
                .localizations
                .find_one(doc! { "event": id, "type": "skymap" })
                .sort(doc! { "notice_jd": -1 })
                .projection(doc! { "_id": 1 })
                .await?
            else {
                continue;
            };
            let Ok(localization) = latest.get_str("_id") else {
                continue;
            };
            let area = match known.remove(localization) {
                Some(cached) => cached.area,
                None => match self.load_area(localization).await? {
                    Some(area) => area,
                    None => continue,
                },
            };
            self.localizations.push(GwLocalization {
                event: id.to_string(),
                aliases: strings(&event, "aliases"),
                tags: strings(&event, "tags"),
                trigger_jd,
                localization: localization.to_string(),
                area,
            });
        }
        Ok(())
    }

    async fn load_area(
        &self,
        localization: &str,
    ) -> Result<Option<CredibleArea>, mongodb::error::Error> {
        let Some(doc) = self
            .gcn
            .localizations
            .find_one(doc! { "_id": localization })
            .projection(doc! { "skymap": 1 })
            .await?
        else {
            return Ok(None);
        };
        let Ok(bytes) = doc.get_binary_generic("skymap") else {
            return Ok(None);
        };
        Ok(match parse_skymap_bytes(bytes) {
            Ok(skymap) => Some(CredibleArea::build(skymap)),
            Err(error) => {
                warn!(%error, localization, "cannot read the GW skymap");
                None
            }
        })
    }

    pub fn matches(&self, ra: f64, dec: f64, jd: f64) -> Vec<GwMatch> {
        self.localizations
            .iter()
            .filter_map(|l| l.matches(ra, dec, jd))
            .collect()
    }
}

fn strings(doc: &Document, key: &str) -> Vec<String> {
    doc.get_array(key)
        .map(|values| {
            values
                .iter()
                .filter_map(|v| v.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conf::get_test_db;
    use crate::gcn::{store_notice, GcnNotice, Localization, Source};
    use crate::utils::testing::peaked_multiorder_skymap;
    use chrono::{DateTime, Duration as ChronoDuration};

    async fn scratch() -> GcnCollections {
        let db = get_test_db().await;
        let suffix = uuid::Uuid::new_v4();
        GcnCollections {
            events: db.collection(&format!("gcn_events_test_{suffix}")),
            notices: db.collection(&format!("gcn_notices_test_{suffix}")),
            localizations: db.collection(&format!("gcn_localizations_test_{suffix}")),
        }
    }

    async fn drop(gcn: GcnCollections) {
        gcn.events.drop().await.unwrap();
        gcn.notices.drop().await.unwrap();
        gcn.localizations.drop().await.unwrap();
    }

    fn time(text: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(text)
            .unwrap()
            .with_timezone(&Utc)
    }

    /// `hours` after a common reference: a distinct trigger time keeps each
    /// superevent its own event.
    fn trigger(hours: i64) -> DateTime<Utc> {
        time("2026-11-28T10:00:00Z") + ChronoDuration::hours(hours)
    }

    fn gw_notice(
        id: &str,
        superevent: &str,
        tags: &[&str],
        hours: i64,
        skymap: Option<Vec<u8>>,
    ) -> GcnNotice {
        GcnNotice {
            id: id.to_string(),
            source: Source::Lvk,
            trigger_id: superevent.to_string(),
            notice_type: "PRELIMINARY".to_string(),
            topic: "igwn.gwalert".to_string(),
            trigger_time: Some(trigger(hours)),
            notice_time: trigger(hours) + ChronoDuration::minutes(1),
            aliases: vec![format!("IGWN#{superevent}")],
            tags: tags.iter().map(|t| t.to_string()).collect(),
            localization: skymap.map(Localization::Skymap),
            properties: doc! {},
            content: id.to_string(),
        }
    }

    #[tokio::test]
    async fn an_alert_matches_the_latest_skymap_of_a_significant_event() {
        let gcn = scratch().await;
        let significant = ["LVK", "GW", "BNS", "Significant"];
        let preliminary = gw_notice(
            "p",
            "S261128a",
            &significant,
            0,
            Some(peaked_multiorder_skymap(150.0, 30.0)),
        );
        let update = GcnNotice {
            notice_time: preliminary.notice_time + ChronoDuration::hours(1),
            ..gw_notice(
                "u",
                "S261128a",
                &significant,
                0,
                Some(peaked_multiorder_skymap(20.0, -40.0)),
            )
        };
        store_notice(&gcn, &preliminary).await.unwrap();
        store_notice(&gcn, &update).await.unwrap();

        let trigger_jd = datetime_to_jd(trigger(0));
        let mut active = ActiveGwLocalizations::new(gcn.clone());
        active.refresh(trigger_jd + 1.0).await.unwrap();

        let jd = trigger_jd + 0.5;
        let matches = active.matches(20.0, -40.0, jd);
        assert_eq!(matches.len(), 1);
        let gw = &matches[0];
        assert_eq!(gw.event, "2026-11-28T10:00:00");
        assert_eq!(gw.aliases, ["IGWN#S261128a"]);
        assert!(gw.tags.iter().any(|t| t == "BNS"));
        assert!(
            gw.credible_level <= GW_MATCH_CREDIBLE_LEVEL,
            "{}",
            gw.credible_level
        );
        assert!((gw.delta_t - 0.5).abs() < 1e-6);

        // The superseded preliminary skymap no longer matches.
        assert!(active.matches(150.0, 30.0, jd).is_empty());
        // Nor does the update before the trigger, or after the window.
        assert!(active.matches(20.0, -40.0, trigger_jd - 0.1).is_empty());
        assert!(active
            .matches(20.0, -40.0, trigger_jd + GW_MATCH_WINDOW_DAYS + 0.1)
            .is_empty());
        drop(gcn).await;
    }

    #[tokio::test]
    async fn subthreshold_retracted_and_old_events_do_not_match() {
        let gcn = scratch().await;
        let map = || Some(peaked_multiorder_skymap(150.0, 30.0));
        let notices = [
            gw_notice("low", "S261128b", &["LVK", "GW", "Subthreshold"], 0, map()),
            gw_notice("ret", "S261128c", &["LVK", "GW", "Significant"], 1, map()),
            GcnNotice {
                trigger_time: None,
                tags: vec!["LVK".into(), "GW".into(), "retracted".into()],
                ..gw_notice("ret-r", "S261128c", &[], 1, None)
            },
            gw_notice(
                "old",
                "S261028a",
                &["LVK", "GW", "Significant"],
                -24 * 40,
                map(),
            ),
        ];
        for notice in &notices {
            store_notice(&gcn, notice).await.unwrap();
        }

        let trigger_jd = datetime_to_jd(trigger(0));
        let mut active = ActiveGwLocalizations::new(gcn.clone());
        active.refresh(trigger_jd + 1.0).await.unwrap();
        assert!(active.localizations.is_empty());
        assert!(active.matches(150.0, 30.0, trigger_jd + 0.5).is_empty());
        drop(gcn).await;
    }

    #[test]
    fn the_credible_level_grows_away_from_the_peak() {
        let skymap = parse_skymap_bytes(&peaked_multiorder_skymap(150.0, 30.0)).unwrap();
        let area = CredibleArea::build(skymap);
        let peak = area.credible_level_at(150.0, 30.0).unwrap();
        let far = area.credible_level_at(330.0, -30.0).unwrap();
        // The four peak cells hold 95% of the probability.
        assert!(peak <= 0.95 + 1e-9, "{peak}");
        assert!(far > 0.95, "{far}");
    }
}
