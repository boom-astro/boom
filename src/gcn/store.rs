//! The `gcn_events` collection.

use super::{notices::datetime_to_jd, GcnEvent, Localization};
use crate::utils::{
    db::{create_index, is_duplicate_key, CreateIndexError},
    moc::{moc_from_cone, moc_from_skymap_bytes},
};
use chrono::Utc;
use mongodb::bson::{doc, spec::BinarySubtype, Binary, Document};
use mongodb::Collection;
use tracing::warn;

pub const GCN_EVENTS_COLLECTION: &str = "gcn_events";

/// Credible level of the region stored with a skymap.
pub const SKYMAP_CREDIBLE_LEVEL: f64 = 0.9;

const ALL_SKY_DEG2: f64 = 41_252.961_249_419_27;

pub async fn initialize_gcn_indexes(events: &Collection<Document>) -> Result<(), CreateIndexError> {
    create_index(events, doc! { "trigger_jd": -1 }, false).await?;
    create_index(events, doc! { "source": 1, "trigger_jd": -1 }, false).await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Stored {
    Applied,
    /// A notice issued later for the same trigger is already stored.
    Stale,
}

/// Upsert `event` over its trigger's document, unless that holds a later notice.
///
/// A notice without some part (a retraction has no localization) leaves the
/// stored part in place.
pub async fn store_event(
    events: &Collection<Document>,
    event: &GcnEvent,
) -> Result<Stored, mongodb::error::Error> {
    let mut set = doc! {
        "source": event.source.as_str(),
        "trigger_id": event.trigger_id.as_str(),
        "notice_type": event.notice_type.as_str(),
        "topic": event.topic.as_str(),
        "notice_jd": event.notice_jd,
        "retracted": event.retracted,
        "updated_jd": datetime_to_jd(Utc::now()),
    };
    if let Some(trigger_jd) = event.trigger_jd {
        set.insert("trigger_jd", trigger_jd);
    }
    if let Some(localization) = &event.localization {
        set.insert("localization", localization_doc(localization));
    }
    if !event.properties.is_empty() {
        set.insert("properties", event.properties.clone());
    }

    // Matches nothing when a later notice is stored, so the upsert collides with
    // the existing _id rather than overwriting it.
    let filter = doc! { "_id": event.id(), "notice_jd": { "$lte": event.notice_jd } };
    match events
        .update_one(filter, doc! { "$set": set })
        .upsert(true)
        .await
    {
        Ok(_) => Ok(Stored::Applied),
        Err(e) if is_duplicate_key(&e) => Ok(Stored::Stale),
        Err(e) => Err(e),
    }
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conf::get_test_db;
    use crate::gcn::Source;
    use crate::utils::moc::{is_in_moc, moc_from_ascii};
    use crate::utils::testing::peaked_multiorder_skymap;

    async fn scratch_collection() -> Collection<Document> {
        get_test_db()
            .await
            .collection(&format!("gcn_events_test_{}", uuid::Uuid::new_v4()))
    }

    fn fermi(notice_type: &str, notice_jd: f64, radius_deg: f64) -> GcnEvent {
        GcnEvent {
            source: Source::FermiGbm,
            trigger_id: "799078840".to_string(),
            notice_type: notice_type.to_string(),
            topic: format!("gcn.classic.voevent.FERMI_GBM_{notice_type}"),
            trigger_jd: Some(2_461_000.0),
            notice_jd,
            retracted: false,
            localization: Some(Localization::Circle {
                ra: 276.95,
                dec: 1.87,
                radius_deg,
            }),
            properties: doc! { "Burst_Signif": "6.5" },
        }
    }

    async fn stored(events: &Collection<Document>, id: &str) -> Document {
        events
            .find_one(doc! { "_id": id })
            .await
            .unwrap()
            .expect("stored")
    }

    #[tokio::test]
    async fn a_later_notice_replaces_an_earlier_one_but_not_the_reverse() {
        let events = scratch_collection().await;
        let flt = fermi("FLT_POS", 2_461_000.01, 8.0);
        let fin = fermi("FIN_POS", 2_461_000.05, 2.0);

        assert_eq!(store_event(&events, &flt).await.unwrap(), Stored::Applied);
        assert_eq!(store_event(&events, &fin).await.unwrap(), Stored::Applied);
        // Redelivery of what is stored is harmless; an older notice is not applied.
        assert_eq!(store_event(&events, &fin).await.unwrap(), Stored::Applied);
        assert_eq!(store_event(&events, &flt).await.unwrap(), Stored::Stale);

        let doc = stored(&events, "Fermi-GBM:799078840").await;
        assert_eq!(doc.get_str("notice_type").unwrap(), "FIN_POS");
        let localization = doc.get_document("localization").unwrap();
        assert_eq!(localization.get_f64("radius_deg").unwrap(), 2.0);
        let area = localization.get_f64("area_deg2").unwrap();
        let circle = std::f64::consts::PI * 2.0f64.powi(2);
        assert!(area > circle && area < 1.5 * circle, "{area} deg^2");
        events.drop().await.unwrap();
    }

    #[tokio::test]
    async fn a_retraction_keeps_the_localization_it_retracts() {
        let events = scratch_collection().await;
        let skymap = peaked_multiorder_skymap(150.0, 30.0);
        let preliminary = GcnEvent {
            source: Source::Lvk,
            trigger_id: "S261128a".to_string(),
            notice_type: "PRELIMINARY".to_string(),
            topic: "igwn.gwalert".to_string(),
            trigger_jd: Some(2_461_372.9),
            notice_jd: 2_461_372.91,
            retracted: false,
            localization: Some(Localization::Skymap(skymap.clone())),
            properties: doc! { "far": 1.2e-10 },
        };
        let retraction = GcnEvent {
            notice_type: "RETRACTION".to_string(),
            trigger_jd: None,
            notice_jd: 2_461_372.95,
            retracted: true,
            localization: None,
            properties: Document::new(),
            ..preliminary.clone()
        };
        store_event(&events, &preliminary).await.unwrap();
        store_event(&events, &retraction).await.unwrap();

        let doc = stored(&events, "LVK:S261128a").await;
        assert!(doc.get_bool("retracted").unwrap());
        assert_eq!(doc.get_f64("trigger_jd").unwrap(), 2_461_372.9);
        assert_eq!(
            doc.get_document("properties").unwrap(),
            &doc! { "far": 1.2e-10 }
        );
        let localization = doc.get_document("localization").unwrap();
        assert_eq!(localization.get_binary_generic("skymap").unwrap(), &skymap);
        let moc = moc_from_ascii(localization.get_str("moc").unwrap()).unwrap();
        assert!(is_in_moc(&moc, 150.0, 30.0));
        assert!(!is_in_moc(&moc, 330.0, -30.0));
        events.drop().await.unwrap();
    }
}
