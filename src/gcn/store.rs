//! The `gcn_events`, `gcn_notices` and `gcn_localizations` collections.

use super::{dateobs_id, notices::datetime_to_jd, sha256_hex, GcnNotice, Localization};
use crate::utils::{
    db::{create_index, CreateIndexError},
    moc::{moc_from_cone, moc_from_skymap_bytes},
};
use chrono::Utc;
use mongodb::bson::{doc, spec::BinarySubtype, Binary, Document};
use mongodb::{Collection, Database};
use tracing::warn;

pub const GCN_EVENTS_COLLECTION: &str = "gcn_events";
pub const GCN_NOTICES_COLLECTION: &str = "gcn_notices";
pub const GCN_LOCALIZATIONS_COLLECTION: &str = "gcn_localizations";

/// Credible level of the region stored with a skymap.
pub const SKYMAP_CREDIBLE_LEVEL: f64 = 0.9;

const ALL_SKY_DEG2: f64 = 41_252.961_249_419_27;

#[derive(Clone)]
pub struct GcnCollections {
    pub events: Collection<Document>,
    pub notices: Collection<Document>,
    pub localizations: Collection<Document>,
}

impl GcnCollections {
    pub fn new(db: &Database) -> Self {
        GcnCollections {
            events: db.collection(GCN_EVENTS_COLLECTION),
            notices: db.collection(GCN_NOTICES_COLLECTION),
            localizations: db.collection(GCN_LOCALIZATIONS_COLLECTION),
        }
    }

    pub async fn initialize_indexes(&self) -> Result<(), CreateIndexError> {
        create_index(&self.events, doc! { "aliases": 1 }, false).await?;
        create_index(&self.events, doc! { "tags": 1 }, false).await?;
        create_index(&self.events, doc! { "dateobs": -1 }, false).await?;
        create_index(&self.notices, doc! { "event": 1, "notice_jd": 1 }, false).await?;
        create_index(
            &self.localizations,
            doc! { "event": 1, "notice_jd": 1 },
            false,
        )
        .await
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Stored {
    /// Stored under the event with this `_id`.
    Event(String),
    /// A retraction of an event never stored: no time to key one by.
    NoEvent,
}

/// Store a notice under its event, creating the event if none matches.
///
/// Every write is an upsert keyed by content, so a redelivered notice, or one
/// stored partway before a failure, can be stored again harmlessly.
pub async fn store_notice(
    gcn: &GcnCollections,
    notice: &GcnNotice,
) -> Result<Stored, mongodb::error::Error> {
    let Some(event) = find_event(gcn, notice).await? else {
        return Ok(Stored::NoEvent);
    };
    let notice_jd = datetime_to_jd(notice.notice_time);
    let now_jd = datetime_to_jd(Utc::now());

    let mut on_insert = doc! { "trigger_id": notice.trigger_id.as_str(), "created_jd": now_jd };
    if let (Some(dateobs), Some(trigger_time)) = (notice.dateobs(), notice.trigger_time) {
        on_insert.insert("dateobs", bson_datetime(dateobs));
        on_insert.insert("trigger_jd", datetime_to_jd(trigger_time));
    }
    gcn.events
        .update_one(
            doc! { "_id": &event },
            doc! {
                "$setOnInsert": on_insert,
                "$addToSet": {
                    "aliases": { "$each": notice.aliases.clone() },
                    "tags": { "$each": notice.tags.clone() },
                },
                "$max": { "last_notice_jd": notice_jd },
                "$set": { "updated_jd": now_jd },
            },
        )
        .upsert(true)
        .await?;

    let localization = match &notice.localization {
        Some(localization) => Some(store_localization(gcn, &event, notice, localization).await?),
        None => None,
    };

    let mut fields = doc! {
        "event": &event,
        "source": notice.source.as_str(),
        "trigger_id": notice.trigger_id.as_str(),
        "topic": notice.topic.as_str(),
        "notice_type": notice.notice_type.as_str(),
        "notice_jd": notice_jd,
        "aliases": notice.aliases.clone(),
        "tags": notice.tags.clone(),
        "properties": notice.properties.clone(),
        "content": notice.content.as_str(),
        "created_jd": now_jd,
    };
    if let Some(trigger_time) = notice.trigger_time {
        fields.insert("trigger_jd", datetime_to_jd(trigger_time));
    }
    if let Some(localization) = localization {
        fields.insert("localization", localization);
    }
    gcn.notices
        .update_one(doc! { "_id": &notice.id }, doc! { "$setOnInsert": fields })
        .upsert(true)
        .await?;
    Ok(Stored::Event(event))
}

/// The event sharing one of the notice's aliases, else the one at its `dateobs`.
async fn find_event(
    gcn: &GcnCollections,
    notice: &GcnNotice,
) -> Result<Option<String>, mongodb::error::Error> {
    if !notice.aliases.is_empty() {
        let found = gcn
            .events
            .find_one(doc! { "aliases": { "$in": notice.aliases.clone() } })
            .projection(doc! { "_id": 1 })
            .await?;
        if let Some(id) = found.as_ref().and_then(|d| d.get_str("_id").ok()) {
            return Ok(Some(id.to_string()));
        }
    }
    Ok(notice.dateobs().map(dateobs_id))
}

/// Store the localization once per event, keyed by its content, and record
/// the notice among those that carried it. Returns its `_id`.
async fn store_localization(
    gcn: &GcnCollections,
    event: &str,
    notice: &GcnNotice,
    localization: &Localization,
) -> Result<String, mongodb::error::Error> {
    // A skymap is named for its notice and digest; a circle as SkyPortal names a cone.
    let (key, name) = match localization {
        Localization::Circle {
            ra,
            dec,
            radius_deg,
        } => {
            let name = format!("{ra:.5}_{dec:.5}_{radius_deg:.5}");
            (name.clone(), name)
        }
        Localization::Skymap(fits) => {
            let digest = sha256_hex(fits);
            let name = format!(
                "{}-{}-{}",
                notice.source.as_str(),
                notice.notice_type,
                &digest[..8]
            );
            (digest[..16].to_string(), name)
        }
    };
    let id = format!("{event}/{key}");

    let known = gcn
        .localizations
        .find_one(doc! { "_id": &id })
        .projection(doc! { "_id": 1 })
        .await?
        .is_some();
    let mut update = doc! { "$addToSet": { "notices": &notice.id } };
    if !known {
        let mut fields = localization_doc(localization);
        fields.insert("event", event);
        fields.insert("localization_name", name);
        fields.insert("notice_jd", datetime_to_jd(notice.notice_time));
        fields.insert("created_jd", datetime_to_jd(Utc::now()));
        update.insert("$setOnInsert", fields);
    }
    gcn.localizations
        .update_one(doc! { "_id": &id }, update)
        .upsert(true)
        .await?;
    Ok(id)
}

/// The localization with its region as an IVOA ASCII MOC: the credible region
/// of a skymap, or the error circle. A region that cannot be built is left out.
fn localization_doc(localization: &Localization) -> Document {
    let (mut localization_doc, region) = match localization {
        Localization::Circle {
            ra,
            dec,
            radius_deg,
        } => (
            doc! { "type": "circle", "ra": *ra, "dec": *dec, "radius_deg": *radius_deg },
            moc_from_cone(*ra, *dec, *radius_deg),
        ),
        Localization::Skymap(fits) => (
            doc! {
                "type": "skymap",
                "skymap": Binary { subtype: BinarySubtype::Generic, bytes: fits.clone() },
                "credible_level": SKYMAP_CREDIBLE_LEVEL,
            },
            moc_from_skymap_bytes(fits, SKYMAP_CREDIBLE_LEVEL),
        ),
    };
    let region = region.and_then(|moc| {
        let ascii = moc.to_ascii().map_err(|e| e.to_string())?;
        Ok((ascii, moc.coverage_percentage() * ALL_SKY_DEG2))
    });
    match region {
        Ok((moc, area_deg2)) => {
            localization_doc.insert("moc", moc);
            localization_doc.insert("area_deg2", area_deg2);
        }
        Err(error) => warn!(%error, "cannot build the localization's region"),
    }
    localization_doc
}

fn bson_datetime(time: chrono::DateTime<Utc>) -> mongodb::bson::DateTime {
    mongodb::bson::DateTime::from_millis(time.timestamp_millis())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conf::get_test_db;
    use crate::gcn::Source;
    use crate::utils::moc::{is_in_moc, moc_from_ascii};
    use crate::utils::testing::peaked_multiorder_skymap;
    use chrono::{DateTime, Duration};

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

    async fn count(collection: &Collection<Document>) -> u64 {
        collection.count_documents(doc! {}).await.unwrap()
    }

    fn time(text: &str) -> DateTime<Utc> {
        DateTime::parse_from_rfc3339(text)
            .unwrap()
            .with_timezone(&Utc)
    }

    fn notice(id: &str, source: Source, localization: Option<Localization>) -> GcnNotice {
        GcnNotice {
            id: id.to_string(),
            source,
            trigger_id: "1".to_string(),
            notice_type: "TEST".to_string(),
            topic: "test".to_string(),
            trigger_time: Some(time("2026-11-28T10:00:00.7Z")),
            notice_time: time("2026-11-28T10:01:00Z"),
            aliases: vec![],
            tags: vec![],
            localization,
            properties: doc! {},
            content: id.to_string(),
        }
    }

    fn circle(radius_deg: f64) -> Option<Localization> {
        Some(Localization::Circle {
            ra: 276.95,
            dec: 1.87,
            radius_deg,
        })
    }

    #[tokio::test]
    async fn notices_for_one_trigger_share_an_event_and_keep_every_localization() {
        let gcn = scratch().await;
        let flt = GcnNotice {
            notice_type: "FLT_POS".to_string(),
            tags: vec!["Fermi".to_string()],
            ..notice("flt", Source::FermiGbm, circle(8.0))
        };
        let fin = GcnNotice {
            notice_type: "FIN_POS".to_string(),
            notice_time: flt.notice_time + Duration::minutes(10),
            aliases: vec!["FERMI#bn261128417".to_string()],
            tags: vec!["Fermi".to_string(), "GRB".to_string()],
            ..notice("fin", Source::FermiGbm, circle(2.0))
        };
        for n in [&fin, &flt, &fin] {
            assert_eq!(
                store_notice(&gcn, n).await.unwrap(),
                Stored::Event("2026-11-28T10:00:01".to_string())
            );
        }

        let event = gcn.events.find_one(doc! {}).await.unwrap().unwrap();
        assert_eq!(event.get_array("aliases").unwrap().len(), 1);
        assert_eq!(event.get_array("tags").unwrap().len(), 2);
        assert_eq!(count(&gcn.events).await, 1);
        assert_eq!(count(&gcn.notices).await, 2);
        assert_eq!(count(&gcn.localizations).await, 2);

        let fin_localization = gcn
            .localizations
            .find_one(doc! { "radius_deg": 2.0 })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            fin_localization.get_str("localization_name").unwrap(),
            "276.95000_1.87000_2.00000"
        );
        let area = fin_localization.get_f64("area_deg2").unwrap();
        let circle_area = std::f64::consts::PI * 2.0f64.powi(2);
        assert!(
            area > circle_area && area < 1.5 * circle_area,
            "{area} deg^2"
        );
        drop(gcn).await;
    }

    #[tokio::test]
    async fn an_lvk_superevent_keeps_each_distinct_skymap() {
        let gcn = scratch().await;
        let aliases = vec!["IGWN#S261128a".to_string()];
        let first_map = peaked_multiorder_skymap(150.0, 30.0);
        let second_map = peaked_multiorder_skymap(20.0, -40.0);
        let lvk = |id: &str, notice_type: &str, minutes: i64, map: Option<&Vec<u8>>| GcnNotice {
            notice_type: notice_type.to_string(),
            notice_time: time("2026-11-28T10:01:00Z") + Duration::minutes(minutes),
            aliases: aliases.clone(),
            tags: vec!["GW".to_string()],
            ..notice(
                id,
                Source::Lvk,
                map.map(|m| Localization::Skymap(m.clone())),
            )
        };
        // LVK often repeats the preliminary skymap.
        store_notice(&gcn, &lvk("p1", "PRELIMINARY", 0, Some(&first_map)))
            .await
            .unwrap();
        store_notice(&gcn, &lvk("p2", "PRELIMINARY", 1, Some(&first_map)))
            .await
            .unwrap();
        store_notice(&gcn, &lvk("u1", "UPDATE", 60, Some(&second_map)))
            .await
            .unwrap();
        let retraction = GcnNotice {
            trigger_time: None,
            tags: vec!["retracted".to_string()],
            ..lvk("r1", "RETRACTION", 90, None)
        };
        assert_eq!(
            store_notice(&gcn, &retraction).await.unwrap(),
            Stored::Event("2026-11-28T10:00:01".to_string())
        );

        assert_eq!(count(&gcn.events).await, 1);
        assert_eq!(count(&gcn.notices).await, 4);
        assert_eq!(count(&gcn.localizations).await, 2);
        let event = gcn.events.find_one(doc! {}).await.unwrap().unwrap();
        let tags = event.get_array("tags").unwrap();
        assert!(tags.iter().any(|t| t.as_str() == Some("retracted")));

        let first = gcn
            .localizations
            .find_one(doc! { "notices": "p1" })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.get_array("notices").unwrap().len(), 2);
        assert!(first
            .get_str("localization_name")
            .unwrap()
            .starts_with("LVK-PRELIMINARY-"));
        assert_eq!(first.get_binary_generic("skymap").unwrap(), &first_map);
        let moc = moc_from_ascii(first.get_str("moc").unwrap()).unwrap();
        assert!(is_in_moc(&moc, 150.0, 30.0));
        assert!(!is_in_moc(&moc, 20.0, -40.0));

        let update = gcn
            .notices
            .find_one(doc! { "_id": "u1" })
            .await
            .unwrap()
            .unwrap();
        let second = gcn
            .localizations
            .find_one(doc! { "_id": update.get_str("localization").unwrap() })
            .await
            .unwrap()
            .unwrap();
        let moc = moc_from_ascii(second.get_str("moc").unwrap()).unwrap();
        assert!(is_in_moc(&moc, 20.0, -40.0));
        drop(gcn).await;
    }

    #[tokio::test]
    async fn a_retraction_of_an_unknown_superevent_is_not_stored() {
        let gcn = scratch().await;
        let retraction = GcnNotice {
            trigger_time: None,
            aliases: vec!["IGWN#S261128z".to_string()],
            ..notice("r", Source::Lvk, None)
        };
        assert_eq!(
            store_notice(&gcn, &retraction).await.unwrap(),
            Stored::NoEvent
        );
        assert_eq!(count(&gcn.events).await, 0);
        assert_eq!(count(&gcn.notices).await, 0);
        drop(gcn).await;
    }

    #[tokio::test]
    async fn an_icecube_search_joins_its_lvk_event_by_alias() {
        let gcn = scratch().await;
        let gw = GcnNotice {
            aliases: vec!["IGWN#S261128a".to_string()],
            ..notice("gw", Source::Lvk, None)
        };
        // Two seconds off, so only the alias can join them.
        let search = GcnNotice {
            trigger_time: Some(time("2026-11-28T10:00:03Z")),
            aliases: vec!["IGWN#S261128a".to_string()],
            ..notice("nu", Source::IceCubeLvk, None)
        };
        store_notice(&gcn, &gw).await.unwrap();
        assert_eq!(
            store_notice(&gcn, &search).await.unwrap(),
            Stored::Event("2026-11-28T10:00:01".to_string())
        );
        assert_eq!(count(&gcn.events).await, 1);
        assert_eq!(count(&gcn.notices).await, 2);
        drop(gcn).await;
    }
}
