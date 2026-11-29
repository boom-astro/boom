//! A parser per supported GCN topic, each producing a [`GcnEvent`].

use super::{GcnEvent, Localization, Source};
use base64::{prelude::BASE64_STANDARD, Engine};
use chrono::{DateTime, NaiveDateTime, Utc};
use mongodb::bson::{Bson, Document};
use serde_json::Value;

/// Used when a Fermi GBM notice reports no radius; the onboard (FLT) median.
const FERMI_GBM_DEFAULT_RADIUS_DEG: f64 = 5.0;
/// Used when a neutrino notice reports no radius; tracks are typically under a degree.
const NEUTRINO_DEFAULT_RADIUS_DEG: f64 = 0.5;
/// Used when an FRB notice reports no radius; real-time localizations are arcminutes.
const FRB_DEFAULT_RADIUS_DEG: f64 = 0.05;

#[derive(Debug, thiserror::Error)]
pub enum NoticeError {
    #[error("no parser for topic {0}")]
    UnknownTopic(String),
    #[error("invalid JSON: {0}")]
    Json(#[from] serde_json::Error),
    #[error("payload is not UTF-8: {0}")]
    Utf8(#[from] std::str::Utf8Error),
    #[error("missing field {0}")]
    MissingField(&'static str),
    #[error("cannot parse time {0:?}")]
    Time(String),
    #[error("skymap is not valid base64: {0}")]
    Skymap(#[from] base64::DecodeError),
    #[error("cannot store the notice's fields: {0}")]
    Bson(#[from] mongodb::bson::ser::Error),
}

enum Topic {
    LvkAlert,
    FermiVoevent(Source, &'static str),
    IceCubeTrack,
    IceCubeLvk,
    Frb(Source),
}

fn topic_kind(topic: &str) -> Option<Topic> {
    Some(match topic {
        "igwn.gwalert" => Topic::LvkAlert,
        "gcn.classic.voevent.FERMI_GBM_FLT_POS" => Topic::FermiVoevent(Source::FermiGbm, "FLT_POS"),
        "gcn.classic.voevent.FERMI_GBM_GND_POS" => Topic::FermiVoevent(Source::FermiGbm, "GND_POS"),
        "gcn.classic.voevent.FERMI_GBM_FIN_POS" => Topic::FermiVoevent(Source::FermiGbm, "FIN_POS"),
        "gcn.classic.voevent.FERMI_GBM_SUBTHRESH" => {
            Topic::FermiVoevent(Source::FermiGbmSubthreshold, "SUBTHRESH")
        }
        "gcn.notices.icecube.gold_bronze_track_alerts" => Topic::IceCubeTrack,
        "gcn.notices.icecube.lvk_nu_track_search" => Topic::IceCubeLvk,
        "gcn.notices.chime.frb" => Topic::Frb(Source::ChimeFrb),
        "gcn.notices.dsa110.frb" => Topic::Frb(Source::Dsa110Frb),
        _ => return None,
    })
}

pub fn is_supported_topic(topic: &str) -> bool {
    topic_kind(topic).is_some()
}

/// Parse one notice. `published_jd` is the Kafka timestamp, used to order
/// notices that carry no issue time of their own.
///
/// `Ok(None)` is a notice about no real event: an LVK mock or test superevent,
/// or a VOEvent with `role="test"`.
pub fn decode_notice(
    topic: &str,
    payload: &[u8],
    published_jd: f64,
) -> Result<Option<GcnEvent>, NoticeError> {
    let kind = topic_kind(topic).ok_or_else(|| NoticeError::UnknownTopic(topic.to_string()))?;
    match kind {
        Topic::LvkAlert => parse_lvk_alert(topic, payload),
        Topic::FermiVoevent(source, stage) => {
            parse_fermi_voevent(source, stage, topic, payload, published_jd)
        }
        Topic::IceCubeTrack => parse_located_json(
            Source::IceCube,
            NEUTRINO_DEFAULT_RADIUS_DEG,
            topic,
            payload,
            published_jd,
        )
        .map(Some),
        Topic::IceCubeLvk => parse_icecube_lvk(topic, payload, published_jd),
        Topic::Frb(source) => {
            parse_located_json(source, FRB_DEFAULT_RADIUS_DEG, topic, payload, published_jd)
                .map(Some)
        }
    }
}

/// `igwn.gwalert`, whose skymap is inline as base64 FITS.
fn parse_lvk_alert(topic: &str, payload: &[u8]) -> Result<Option<GcnEvent>, NoticeError> {
    let mut json: Value = serde_json::from_slice(payload)?;
    let superevent_id = required_str(&json, "superevent_id")?.to_string();
    // The topic also carries mock (`MS…`) and test (`TS…`) superevents.
    if !superevent_id.starts_with('S') {
        return Ok(None);
    }
    let alert_type = required_str(&json, "alert_type")?.to_string();
    let notice_jd = iso_to_jd(required_str(&json, "time_created")?)?;

    let mut trigger_jd = None;
    let mut localization = None;
    let mut properties = Document::new();
    // A retraction has no event, and leaves the stored one's fields alone.
    if let Some(Value::Object(mut event)) = json.get_mut("event").map(Value::take) {
        if let Some(Value::String(skymap)) = event.remove("skymap") {
            localization = Some(Localization::Skymap(BASE64_STANDARD.decode(skymap)?));
        }
        if let Some(time) = event.get("time").and_then(Value::as_str) {
            trigger_jd = Some(iso_to_jd(time)?);
        }
        let mut event = Value::Object(event);
        for key in ["urls", "external_coinc"] {
            let mut value = json[key].take();
            if let Some(coinc) = value.as_object_mut() {
                coinc.remove("combined_skymap");
            }
            event[key] = value;
        }
        properties = mongodb::bson::to_document(&event)?;
    }

    Ok(Some(GcnEvent {
        source: Source::Lvk,
        trigger_id: superevent_id,
        retracted: alert_type == "RETRACTION",
        notice_type: alert_type,
        topic: topic.to_string(),
        trigger_jd,
        notice_jd,
        localization,
        properties,
    }))
}

/// `gcn.classic.voevent.FERMI_GBM_*`. The payloads are small and regular, so
/// fields are found by string search rather than with an XML parser.
fn parse_fermi_voevent(
    source: Source,
    stage: &str,
    topic: &str,
    payload: &[u8],
    published_jd: f64,
) -> Result<Option<GcnEvent>, NoticeError> {
    let xml = std::str::from_utf8(payload)?;
    if xml.contains("role=\"test\"") {
        return Ok(None);
    }
    let params = voevent_params(xml);
    let param = |name: &str| {
        params
            .iter()
            .find(|(n, _)| n == name)
            .map(|(_, v)| v.as_str())
    };
    let number = |text: Option<&str>| text.and_then(|t| t.trim().parse::<f64>().ok());

    let trigger_id = param("TrigID")
        .or_else(|| param("Trigger_Number"))
        .ok_or(NoticeError::MissingField("TrigID"))?
        .to_string();
    let trigger_jd =
        iso_to_jd(xml_element(xml, "ISOTime").ok_or(NoticeError::MissingField("ISOTime"))?)?;
    let notice_jd = match xml_element(xml, "Date") {
        Some(date) => iso_to_jd(date)?,
        None => published_jd,
    };
    // Fermi puts the position in <Position2D>; other VOEvents use <Param>s.
    let ra = number(xml_element(xml, "C1")).or_else(|| number(param("RA")));
    let dec = number(xml_element(xml, "C2")).or_else(|| number(param("Dec")));
    let radius_deg = number(xml_element(xml, "Error2Radius"))
        .or_else(|| number(param("Error2Radius")))
        .filter(|r| r.is_finite() && *r > 0.0)
        .unwrap_or(FERMI_GBM_DEFAULT_RADIUS_DEG);
    let localization = match (ra, dec) {
        (Some(ra), Some(dec)) => Some(Localization::Circle {
            ra,
            dec,
            radius_deg,
        }),
        _ => None,
    };

    Ok(Some(GcnEvent {
        source,
        trigger_id,
        notice_type: stage.to_string(),
        topic: topic.to_string(),
        trigger_jd: Some(trigger_jd),
        notice_jd,
        retracted: false,
        localization,
        properties: params
            .into_iter()
            .map(|(name, value)| (name, Bson::String(value)))
            .collect(),
    }))
}

/// Notices on the GCN core schema: `id`, `trigger_time`, `alert_datetime`,
/// `alert_type`, and `ra`/`dec`/`ra_dec_error`.
fn parse_located_json(
    source: Source,
    default_radius_deg: f64,
    topic: &str,
    payload: &[u8],
    published_jd: f64,
) -> Result<GcnEvent, NoticeError> {
    let json: Value = serde_json::from_slice(payload)?;
    let trigger_id = first_string(&json["id"]).ok_or(NoticeError::MissingField("id"))?;
    let alert_type = json["alert_type"].as_str().unwrap_or_default().to_string();
    Ok(GcnEvent {
        source,
        trigger_id,
        retracted: alert_type == "retraction",
        notice_type: alert_type,
        topic: topic.to_string(),
        trigger_jd: Some(iso_to_jd(required_str(&json, "trigger_time")?)?),
        notice_jd: optional_jd(&json, "alert_datetime", published_jd)?,
        localization: circle(&json, default_radius_deg),
        properties: mongodb::bson::to_document(&json)?,
    })
}

/// `gcn.notices.icecube.lvk_nu_track_search`, IceCube's search on an LVK
/// superevent. Located at the most probable direction when tracks coincide.
fn parse_icecube_lvk(
    topic: &str,
    payload: &[u8],
    published_jd: f64,
) -> Result<Option<GcnEvent>, NoticeError> {
    let json: Value = serde_json::from_slice(payload)?;
    let superevent_id = required_str(&json, "ref_ID")?.to_string();
    if !superevent_id.starts_with('S') {
        return Ok(None);
    }
    let alert_type = json["alert_type"].as_str().unwrap_or_default().to_string();
    Ok(Some(GcnEvent {
        source: Source::IceCubeLvk,
        trigger_id: superevent_id,
        retracted: alert_type == "retraction",
        notice_type: alert_type,
        topic: topic.to_string(),
        trigger_jd: Some(iso_to_jd(required_str(&json, "trigger_time")?)?),
        notice_jd: optional_jd(&json, "alert_datetime", published_jd)?,
        localization: circle(
            &json["most_probable_direction"],
            NEUTRINO_DEFAULT_RADIUS_DEG,
        ),
        properties: mongodb::bson::to_document(&json)?,
    }))
}

/// `ra_dec_error` is a radius, or for FRBs the axes of an ellipse, whose
/// largest is taken.
fn circle(json: &Value, default_radius_deg: f64) -> Option<Localization> {
    let ra = json["ra"].as_f64()?;
    let dec = json["dec"].as_f64()?;
    let reported = match &json["ra_dec_error"] {
        Value::Array(axes) => axes.iter().filter_map(Value::as_f64).reduce(f64::max),
        other => other.as_f64(),
    };
    Some(Localization::Circle {
        ra,
        dec,
        radius_deg: reported
            .filter(|r| r.is_finite() && *r > 0.0)
            .unwrap_or(default_radius_deg),
    })
}

/// IceCube sends `id` as an array of strings, others as a string or number.
fn first_string(value: &Value) -> Option<String> {
    match value {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        Value::Array(items) => items.first().and_then(first_string),
        _ => None,
    }
}

fn required_str<'a>(json: &'a Value, key: &'static str) -> Result<&'a str, NoticeError> {
    json[key].as_str().ok_or(NoticeError::MissingField(key))
}

fn optional_jd(json: &Value, key: &str, fallback: f64) -> Result<f64, NoticeError> {
    json[key].as_str().map_or(Ok(fallback), iso_to_jd)
}

/// ISO 8601 UTC, with or without a zone suffix (VOEvent `ISOTime` has none).
fn iso_to_jd(text: &str) -> Result<f64, NoticeError> {
    let text = text.trim();
    let time = DateTime::parse_from_rfc3339(text)
        .map(|t| t.with_timezone(&Utc))
        .or_else(|_| {
            NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f").map(|t| t.and_utc())
        })
        .map_err(|_| NoticeError::Time(text.to_string()))?;
    Ok(datetime_to_jd(time))
}

pub(crate) fn datetime_to_jd(time: DateTime<Utc>) -> f64 {
    time.timestamp_micros() as f64 / 86_400e6 + 2_440_587.5
}

/// `(name, value)` of every `<Param name="…" value="…"/>`, in document order.
fn voevent_params(xml: &str) -> Vec<(String, String)> {
    xml.split("<Param ")
        .skip(1)
        .filter_map(|rest| {
            let tag = &rest[..rest.find('>')?];
            Some((xml_attr(tag, "name")?, xml_attr(tag, "value")?))
        })
        .collect()
}

fn xml_attr(tag: &str, name: &str) -> Option<String> {
    let tag = format!(" {tag}");
    let key = format!(" {name}=\"");
    let start = tag.find(&key)? + key.len();
    let len = tag[start..].find('"')?;
    Some(tag[start..start + len].to_string())
}

fn xml_element<'a>(xml: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{tag}>");
    let start = xml.find(&open)? + open.len();
    let len = xml[start..].find(&format!("</{tag}>"))?;
    Some(xml[start..start + len].trim())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::testing::peaked_multiorder_skymap;

    const PUBLISHED_JD: f64 = 2_461_000.5;

    fn decode(topic: &str, payload: &str) -> GcnEvent {
        decode_notice(topic, payload.as_bytes(), PUBLISHED_JD)
            .expect("parses")
            .expect("a real event")
    }

    fn lvk_alert(superevent_id: &str, alert_type: &str, skymap: Option<&[u8]>) -> String {
        let event = skymap.map(|bytes| {
            serde_json::json!({
                "time": "2026-11-28T10:00:00.5Z",
                "far": 1.2e-10,
                "significant": true,
                "instruments": ["H1", "L1"],
                "group": "CBC",
                "pipeline": "gstlal",
                "search": "AllSky",
                "properties": {"HasNS": 0.9, "HasRemnant": 0.4},
                "classification": {"BNS": 0.85, "NSBH": 0.1, "BBH": 0.0, "Terrestrial": 0.05},
                "skymap": BASE64_STANDARD.encode(bytes),
            })
        });
        serde_json::json!({
            "alert_type": alert_type,
            "time_created": "2026-11-28T10:01:00Z",
            "superevent_id": superevent_id,
            "urls": {"gracedb": "https://gracedb.ligo.org/superevents/S261128a/view/"},
            "event": event,
            "external_coinc": null,
        })
        .to_string()
    }

    #[test]
    fn an_lvk_alert_keeps_its_skymap_out_of_the_properties() {
        let skymap = peaked_multiorder_skymap(150.0, 30.0);
        let event = decode(
            "igwn.gwalert",
            &lvk_alert("S261128a", "PRELIMINARY", Some(&skymap)),
        );
        assert_eq!(event.id(), "LVK:S261128a");
        assert_eq!(event.notice_type, "PRELIMINARY");
        assert!(!event.retracted);
        assert_eq!(event.localization, Some(Localization::Skymap(skymap)));
        assert!(!event.properties.contains_key("skymap"));
        assert_eq!(event.properties.get_str("pipeline").unwrap(), "gstlal");
        assert!(event.properties.get_document("urls").is_ok());
        // 2026-11-28T10:00:00.5 UTC.
        let trigger_jd = event.trigger_jd.unwrap();
        assert!(
            (trigger_jd - 2_461_372.916_672_5).abs() < 1e-6,
            "{trigger_jd}"
        );
        assert!(event.notice_jd > trigger_jd);
    }

    #[test]
    fn an_lvk_retraction_has_no_event_fields() {
        let event = decode("igwn.gwalert", &lvk_alert("S261128a", "RETRACTION", None));
        assert!(event.retracted);
        assert_eq!(event.trigger_jd, None);
        assert_eq!(event.localization, None);
        assert!(event.properties.is_empty());
    }

    #[test]
    fn lvk_mock_and_test_superevents_are_skipped() {
        for id in ["MS261128a", "TS261128a"] {
            let payload = lvk_alert(id, "PRELIMINARY", Some(&peaked_multiorder_skymap(0.0, 0.0)));
            assert_eq!(
                decode_notice("igwn.gwalert", payload.as_bytes(), PUBLISHED_JD).unwrap(),
                None,
                "{id}"
            );
        }
    }

    /// Trimmed from a real FIN_POS notice: the position is in <Position2D>.
    const FERMI_FIN_POS: &str = r#"<?xml version = '1.0' encoding = 'UTF-8'?>
<voe:VOEvent ivorn="ivo://nasa.gsfc.gcn/Fermi#GBM_Fin_Pos2026-04-28T14:20:35.68_799078840_0-777" role="observation" version="2.0">
<Who>
<Date>2026-04-28T14:31:02</Date>
</Who>
<What>
<Param name="TrigID" value="799078840" ucd="meta.id" />
<Param name="Burst_Signif" value="6.5" unit="sigma" />
<Param name="Most_Likely_Index" value="4" />
</What>
<WhereWhen>
<ObsDataLocation><ObservationLocation><AstroCoords coord_system_id="UTC-FK5-GEO">
<Time unit="s"><TimeInstant><ISOTime>2026-04-28T14:20:35.68</ISOTime></TimeInstant></Time>
<Position2D unit="deg"><Name1>RA</Name1><Name2>Dec</Name2>
<Value2><C1>276.9500</C1><C2>1.8700</C2></Value2>
<Error2Radius>2.1200</Error2Radius>
</Position2D>
</AstroCoords></ObservationLocation></ObsDataLocation>
</WhereWhen>
</voe:VOEvent>"#;

    #[test]
    fn a_fermi_voevent_reads_its_position_and_params() {
        let event = decode("gcn.classic.voevent.FERMI_GBM_FIN_POS", FERMI_FIN_POS);
        assert_eq!(event.id(), "Fermi-GBM:799078840");
        assert_eq!(event.notice_type, "FIN_POS");
        assert_eq!(
            event.localization,
            Some(Localization::Circle {
                ra: 276.95,
                dec: 1.87,
                radius_deg: 2.12
            })
        );
        assert_eq!(event.properties.get_str("Burst_Signif").unwrap(), "6.5");
        assert_eq!(event.properties.get_str("Most_Likely_Index").unwrap(), "4");
        let trigger_jd = event.trigger_jd.unwrap();
        assert!(event.notice_jd > trigger_jd && event.notice_jd - trigger_jd < 0.01);
    }

    #[test]
    fn a_fermi_voevent_without_a_radius_gets_the_default() {
        let xml = FERMI_FIN_POS.replace("<Error2Radius>2.1200</Error2Radius>", "");
        let event = decode("gcn.classic.voevent.FERMI_GBM_FLT_POS", &xml);
        let Some(Localization::Circle { radius_deg, .. }) = event.localization else {
            panic!("expected a circle");
        };
        assert_eq!(radius_deg, FERMI_GBM_DEFAULT_RADIUS_DEG);
    }

    #[test]
    fn a_test_voevent_is_skipped() {
        let xml = FERMI_FIN_POS.replace("role=\"observation\"", "role=\"test\"");
        assert_eq!(
            decode_notice(
                "gcn.classic.voevent.FERMI_GBM_FIN_POS",
                xml.as_bytes(),
                PUBLISHED_JD
            )
            .unwrap(),
            None
        );
    }

    #[test]
    fn subthreshold_triggers_are_their_own_source() {
        let event = decode("gcn.classic.voevent.FERMI_GBM_SUBTHRESH", FERMI_FIN_POS);
        assert_eq!(event.id(), "Fermi-GBM-Subthreshold:799078840");
    }

    #[test]
    fn an_icecube_track_takes_the_first_id_and_its_radius() {
        let event = decode(
            "gcn.notices.icecube.gold_bronze_track_alerts",
            r#"{"id": ["138590_39138551"], "alert_type": "initial",
                "trigger_time": "2024-09-18T07:19:10Z", "alert_datetime": "2024-09-18T07:20:00Z",
                "ra": 10.0, "dec": 20.0, "ra_dec_error": 0.8,
                "pipeline": "Gold Track Alert", "nu_energy": 180.0}"#,
        );
        assert_eq!(event.id(), "IceCube:138590_39138551");
        assert_eq!(
            event.localization,
            Some(Localization::Circle {
                ra: 10.0,
                dec: 20.0,
                radius_deg: 0.8
            })
        );
        assert!(event.notice_jd > event.trigger_jd.unwrap());
        assert_eq!(event.properties.get_f64("nu_energy").unwrap(), 180.0);
    }

    #[test]
    fn a_retraction_on_the_core_schema_is_marked() {
        let event = decode(
            "gcn.notices.icecube.gold_bronze_track_alerts",
            r#"{"id": ["1_2"], "alert_type": "retraction", "trigger_time": "2024-09-18T07:19:10Z"}"#,
        );
        assert!(event.retracted);
        assert_eq!(event.localization, None);
    }

    #[test]
    fn an_frb_takes_the_major_axis_and_falls_back_to_the_kafka_time() {
        let event = decode(
            "gcn.notices.chime.frb",
            r#"{"alert_type": "initial", "trigger_time": "2024-09-18T07:19:10.765268Z",
                "id": "427325191", "snr": 12.6985, "ra": 346.7785, "dec": 12.6324,
                "ra_dec_error": [0.5038, 0.5989, 0], "dm": 279.42}"#,
        );
        assert_eq!(event.id(), "CHIME-FRB:427325191");
        assert_eq!(event.notice_jd, PUBLISHED_JD);
        let Some(Localization::Circle { radius_deg, .. }) = event.localization else {
            panic!("expected a circle");
        };
        assert_eq!(radius_deg, 0.5989);
    }

    #[test]
    fn an_icecube_lvk_search_is_keyed_by_its_superevent() {
        let event = decode(
            "gcn.notices.icecube.lvk_nu_track_search",
            r#"{"type": "IceCube LVK Alert Nu Track Search", "ref_ID": "S230914ak",
                "alert_datetime": "2023-09-14T11:49:16.526Z", "trigger_time": "2023-09-14T11:14:01.039Z",
                "n_events_coincident": 0, "coincident_events": [],
                "pval_generic": null, "pval_bayesian": null}"#,
        );
        assert_eq!(event.id(), "IceCube-LVK:S230914ak");
        assert_eq!(event.localization, None);
        assert_eq!(event.properties.get_i64("n_events_coincident").unwrap(), 0);
    }

    #[test]
    fn every_default_topic_has_a_parser() {
        for topic in crate::gcn::DEFAULT_TOPICS {
            assert!(is_supported_topic(topic), "{topic}");
        }
        assert!(matches!(
            decode_notice("gcn.notices.boom.alert", b"{}", PUBLISHED_JD),
            Err(NoticeError::UnknownTopic(_))
        ));
    }

    #[test]
    fn times_without_a_zone_are_utc() {
        assert_eq!(iso_to_jd("1970-01-01T00:00:00").unwrap(), 2_440_587.5);
        assert_eq!(iso_to_jd("1970-01-01T12:00:00Z").unwrap(), 2_440_588.0);
        assert!(iso_to_jd("1970-01-01 00:00:00").is_err());
    }
}
