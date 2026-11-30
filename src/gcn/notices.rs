//! A parser per supported GCN topic, each producing a [`GcnNotice`]. Aliases
//! and tags follow SkyPortal's (`skyportal/utils/gcn.py`).

use super::{sha256_hex, GcnNotice, Localization, Source};
use base64::{prelude::BASE64_STANDARD, Engine};
use chrono::{DateTime, NaiveDateTime, Utc};
use mongodb::bson::{Bson, Document};
use serde_json::{Map, Value};

/// Used when a Fermi GBM notice reports no radius; the onboard (FLT) median.
const FERMI_GBM_DEFAULT_RADIUS_DEG: f64 = 5.0;
/// Fermi GBM radii are 1-sigma; sqrt(-2 ln 0.1) scales one to the 90% radius.
const FERMI_GBM_SIGMAS_FOR_90: f64 = 2.145_966_026_289_347;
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
    Frb(Source, &'static str),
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
        "gcn.notices.chime.frb" => Topic::Frb(Source::ChimeFrb, "CHIME"),
        "gcn.notices.dsa110.frb" => Topic::Frb(Source::Dsa110Frb, "DSA110"),
        _ => return None,
    })
}

pub fn is_supported_topic(topic: &str) -> bool {
    topic_kind(topic).is_some()
}

/// Parse one notice. `published` is the Kafka timestamp, which stands in for
/// the issue time of a notice that carries none.
///
/// `Ok(None)` is a notice about no real event: an LVK mock or test superevent,
/// or a VOEvent with `role="test"`.
pub fn decode_notice(
    topic: &str,
    payload: &[u8],
    published: DateTime<Utc>,
) -> Result<Option<GcnNotice>, NoticeError> {
    let kind = topic_kind(topic).ok_or_else(|| NoticeError::UnknownTopic(topic.to_string()))?;
    let notice = match kind {
        Topic::LvkAlert => parse_lvk_alert(topic, payload)?,
        Topic::FermiVoevent(source, stage) => {
            parse_fermi_voevent(source, stage, topic, payload, published)?
        }
        Topic::IceCubeTrack => Some(parse_icecube_track(topic, payload, published)?),
        Topic::IceCubeLvk => parse_icecube_lvk(topic, payload, published)?,
        Topic::Frb(source, mission) => Some(parse_frb(source, mission, topic, payload, published)?),
    };
    Ok(notice.map(|notice| GcnNotice {
        id: sha256_hex(payload),
        ..notice
    }))
}

/// `igwn.gwalert`, whose skymap is inline as base64 FITS.
fn parse_lvk_alert(topic: &str, payload: &[u8]) -> Result<Option<GcnNotice>, NoticeError> {
    let mut json: Value = serde_json::from_slice(payload)?;
    let superevent_id = required_str(&json, "superevent_id")?.to_string();
    // The topic also carries mock (`MS…`) and test (`TS…`) superevents.
    if !superevent_id.starts_with('S') {
        return Ok(None);
    }
    let alert_type = required_str(&json, "alert_type")?.to_string();
    let notice_time = parse_time(required_str(&json, "time_created")?)?;

    let skymap = json["event"]
        .as_object_mut()
        .and_then(|event| event.remove("skymap"));
    if let Some(coinc) = json["external_coinc"].as_object_mut() {
        coinc.remove("combined_skymap");
    }
    let localization = match skymap {
        Some(Value::String(encoded)) => {
            Some(Localization::Skymap(BASE64_STANDARD.decode(encoded)?))
        }
        _ => None,
    };

    // A retraction carries no event.
    let event = json["event"].as_object();
    let trigger_time = event
        .and_then(|e| e.get("time"))
        .and_then(Value::as_str)
        .map(parse_time)
        .transpose()?;
    let properties = match event {
        Some(event) => {
            let mut properties = event.clone();
            for key in ["urls", "external_coinc"] {
                properties.insert(key.to_string(), json[key].clone());
            }
            mongodb::bson::to_document(&properties)?
        }
        None => Document::new(),
    };

    Ok(Some(GcnNotice {
        id: String::new(),
        source: Source::Lvk,
        aliases: vec![format!("IGWN#{superevent_id}")],
        tags: lvk_tags(event, &alert_type),
        trigger_id: superevent_id,
        notice_type: alert_type,
        topic: topic.to_string(),
        trigger_time,
        notice_time,
        localization,
        properties,
        content: json.to_string(),
    }))
}

fn lvk_tags(event: Option<&Map<String, Value>>, alert_type: &str) -> Vec<String> {
    let mut tags = vec!["LVK".to_string(), "GW".to_string()];
    if alert_type == "RETRACTION" {
        tags.push("retracted".to_string());
    }
    let Some(event) = event else {
        return tags;
    };
    // The most probable source class.
    if let Some(Value::Object(classes)) = event.get("classification") {
        let likeliest = classes
            .iter()
            .filter_map(|(name, p)| Some((name, p.as_f64()?)))
            .max_by(|a, b| a.1.total_cmp(&b.1));
        if let Some((name, _)) = likeliest {
            tags.push(name.clone());
        }
    }
    for key in ["search", "pipeline"] {
        if let Some(value) = event.get(key).and_then(Value::as_str) {
            tags.push(value.to_string());
        }
    }
    if let Some(Value::Array(instruments)) = event.get("instruments") {
        tags.extend(
            instruments
                .iter()
                .filter_map(Value::as_str)
                .map(str::to_string),
        );
        if instruments.len() > 1 {
            tags.push("MultiInstrument".to_string());
        }
    }
    if let Some(significant) = event.get("significant").and_then(Value::as_bool) {
        tags.push(
            if significant {
                "Significant"
            } else {
                "Subthreshold"
            }
            .to_string(),
        );
    }
    tags
}

/// `gcn.classic.voevent.FERMI_GBM_*`. The payloads are small and regular, so
/// fields are found by string search rather than with an XML parser.
fn parse_fermi_voevent(
    source: Source,
    stage: &str,
    topic: &str,
    payload: &[u8],
    published: DateTime<Utc>,
) -> Result<Option<GcnNotice>, NoticeError> {
    let xml = std::str::from_utf8(payload)?;
    let params = voevent_params(xml);
    let param = |name: &str| voevent_param(&params, name);
    let number = |text: Option<&str>| text.and_then(|t| t.trim().parse::<f64>().ok());

    // Real subthreshold notices carry role="test" too.
    let is_test = match source {
        Source::FermiGbmSubthreshold => param("Test_Submission") == Some("true"),
        _ => xml.contains("role=\"test\""),
    };
    if is_test {
        return Ok(None);
    }

    let trigger_id = param("TrigID")
        .or_else(|| param("Trigger_Number"))
        .or_else(|| param("Trans_Num"))
        .ok_or(NoticeError::MissingField("TrigID"))?
        .to_string();
    let trigger_time =
        parse_time(xml_element(xml, "ISOTime").ok_or(NoticeError::MissingField("ISOTime"))?)?;
    let notice_time = match xml_element(xml, "Date") {
        Some(date) => parse_time(date)?,
        None => published,
    };
    // Fermi puts the position in <Position2D>; other VOEvents use <Param>s.
    let ra = number(xml_element(xml, "C1")).or_else(|| number(param("RA")));
    let dec = number(xml_element(xml, "C2")).or_else(|| number(param("Dec")));
    let radius_deg = number(xml_element(xml, "Error2Radius"))
        .or_else(|| number(param("Error2Radius")))
        .filter(|r| r.is_finite() && *r > 0.0)
        .unwrap_or(FERMI_GBM_DEFAULT_RADIUS_DEG)
        * FERMI_GBM_SIGMAS_FOR_90;
    let localization = match (ra, dec) {
        (Some(ra), Some(dec)) => Some(Localization::Circle {
            ra,
            dec,
            radius_deg,
        }),
        _ => None,
    };

    // The burst name (`bn…`) is only in the light curve's URL.
    let aliases = match (source, param("LightCurve_URL")) {
        (Source::FermiGbm, Some(url)) => url
            .split("/triggers/")
            .nth(1)
            .and_then(|path| path.split('/').nth(1))
            .map(|name| vec![format!("FERMI#{name}")])
            .unwrap_or_default(),
        _ => vec![],
    };

    let mut properties: Document = params
        .iter()
        .map(|(name, value)| (name.clone(), Bson::String(value.clone())))
        .collect();
    let ivorn = xml_attr(xml, "ivorn");
    if let Some(ivorn) = &ivorn {
        properties.insert("ivorn", ivorn.as_str());
    }

    Ok(Some(GcnNotice {
        id: String::new(),
        source,
        trigger_id,
        notice_type: stage.to_string(),
        topic: topic.to_string(),
        trigger_time: Some(trigger_time),
        notice_time,
        aliases,
        tags: voevent_tags(xml, ivorn.as_deref(), &params),
        localization,
        properties,
        content: xml.to_string(),
    }))
}

fn voevent_tags(xml: &str, ivorn: Option<&str>, params: &[(String, String)]) -> Vec<String> {
    let param = |name: &str| voevent_param(params, name);
    let mut tags = vec![];
    // The mission is the ivorn's path, e.g. `Fermi` in `ivo://nasa.gsfc.gcn/Fermi#GBM_…`.
    let mission = ivorn
        .and_then(|i| i.strip_prefix("ivo://"))
        .and_then(|i| i.split_once('/'))
        .map(|(_, path)| path.split('#').next().unwrap_or(path));
    if let Some(mission) = mission.filter(|m| !m.is_empty()) {
        tags.push(mission.to_string());
    }
    match xml_element(xml, "Concept") {
        Some("process.variation.burst;em.gamma") => tags.push(
            if param("GRB_Identified") == Some("false") {
                "Not GRB"
            } else {
                "GRB"
            }
            .to_string(),
        ),
        Some("process.variation.trans;em.gamma") => tags.push("transient".to_string()),
        _ => {}
    }
    // Subthreshold notices name the duration class differently.
    for name in ["Long_short", "Duration_class"] {
        if let Some(class) = param(name).map(str::to_lowercase) {
            if class != "unknown" {
                tags.push(class);
            }
        }
    }
    tags
}

/// `gcn.notices.icecube.gold_bronze_track_alerts`.
fn parse_icecube_track(
    topic: &str,
    payload: &[u8],
    published: DateTime<Utc>,
) -> Result<GcnNotice, NoticeError> {
    let json: Value = serde_json::from_slice(payload)?;
    let mut notice = parse_core_json(
        Source::IceCube,
        NEUTRINO_DEFAULT_RADIUS_DEG,
        topic,
        &json,
        published,
    )?;
    notice
        .tags
        .splice(0..0, ["IceCube".to_string(), "Neutrino".to_string()]);
    let pipeline = json["pipeline"].as_str().unwrap_or_default().to_lowercase();
    for class in ["Gold", "Bronze"] {
        if pipeline.contains(&class.to_lowercase()) {
            notice.tags.push(class.to_string());
        }
    }
    if let Some(name) = first_string(&json["event_name"]) {
        notice.aliases.push(format!("IceCube#{name}"));
    }
    Ok(notice)
}

/// `gcn.notices.chime.frb` and `gcn.notices.dsa110.frb`.
fn parse_frb(
    source: Source,
    mission: &str,
    topic: &str,
    payload: &[u8],
    published: DateTime<Utc>,
) -> Result<GcnNotice, NoticeError> {
    let json: Value = serde_json::from_slice(payload)?;
    let mut notice = parse_core_json(source, FRB_DEFAULT_RADIUS_DEG, topic, &json, published)?;
    notice
        .tags
        .splice(0..0, [mission.to_string(), "FRB".to_string()]);
    Ok(notice)
}

/// Notices on the GCN core schema: `id`, `trigger_time`, `alert_datetime`,
/// `alert_type`, and `ra`/`dec`/`ra_dec_error`.
fn parse_core_json(
    source: Source,
    default_radius_deg: f64,
    topic: &str,
    json: &Value,
    published: DateTime<Utc>,
) -> Result<GcnNotice, NoticeError> {
    let trigger_id = first_string(&json["id"]).ok_or(NoticeError::MissingField("id"))?;
    let alert_type = json["alert_type"].as_str().unwrap_or_default().to_string();
    Ok(GcnNotice {
        id: String::new(),
        source,
        trigger_id,
        tags: if alert_type == "retraction" {
            vec!["retracted".to_string()]
        } else {
            vec![]
        },
        aliases: vec![],
        notice_type: alert_type,
        topic: topic.to_string(),
        trigger_time: Some(parse_time(required_str(json, "trigger_time")?)?),
        notice_time: optional_time(json, "alert_datetime", published)?,
        localization: circle(json, default_radius_deg),
        properties: mongodb::bson::to_document(json)?,
        content: json.to_string(),
    })
}

/// `gcn.notices.icecube.lvk_nu_track_search`, IceCube's search on an LVK
/// superevent, which joins that superevent's event through its alias.
fn parse_icecube_lvk(
    topic: &str,
    payload: &[u8],
    published: DateTime<Utc>,
) -> Result<Option<GcnNotice>, NoticeError> {
    let json: Value = serde_json::from_slice(payload)?;
    let superevent_id = required_str(&json, "ref_ID")?.to_string();
    if !superevent_id.starts_with('S') {
        return Ok(None);
    }
    Ok(Some(GcnNotice {
        id: String::new(),
        source: Source::IceCubeLvk,
        aliases: vec![format!("IGWN#{superevent_id}")],
        tags: vec![],
        trigger_id: superevent_id,
        notice_type: json["alert_type"].as_str().unwrap_or_default().to_string(),
        topic: topic.to_string(),
        trigger_time: Some(parse_time(required_str(&json, "trigger_time")?)?),
        notice_time: optional_time(&json, "alert_datetime", published)?,
        localization: circle(
            &json["most_probable_direction"],
            NEUTRINO_DEFAULT_RADIUS_DEG,
        ),
        properties: mongodb::bson::to_document(&json)?,
        content: json.to_string(),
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

/// IceCube sends `id` and `event_name` as arrays of strings, others as a string or number.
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

fn optional_time(
    json: &Value,
    key: &str,
    fallback: DateTime<Utc>,
) -> Result<DateTime<Utc>, NoticeError> {
    json[key].as_str().map_or(Ok(fallback), parse_time)
}

/// ISO 8601 UTC, with or without a zone suffix (VOEvent `ISOTime` has none).
fn parse_time(text: &str) -> Result<DateTime<Utc>, NoticeError> {
    let text = text.trim();
    DateTime::parse_from_rfc3339(text)
        .map(|t| t.with_timezone(&Utc))
        .or_else(|_| {
            NaiveDateTime::parse_from_str(text, "%Y-%m-%dT%H:%M:%S%.f").map(|t| t.and_utc())
        })
        .map_err(|_| NoticeError::Time(text.to_string()))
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

fn voevent_param<'a>(params: &'a [(String, String)], name: &str) -> Option<&'a str> {
    params
        .iter()
        .find(|(n, _)| n == name)
        .map(|(_, v)| v.as_str())
}

/// The first `name="…"` attribute in `text`.
fn xml_attr(text: &str, name: &str) -> Option<String> {
    let text = format!(" {text}");
    let key = format!(" {name}=\"");
    let start = text.find(&key)? + key.len();
    let len = text[start..].find('"')?;
    Some(text[start..start + len].to_string())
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
    use crate::gcn::dateobs_id;
    use crate::utils::testing::peaked_multiorder_skymap;

    fn published() -> DateTime<Utc> {
        parse_time("2026-11-29T00:00:00Z").unwrap()
    }

    fn decode(topic: &str, payload: &str) -> GcnNotice {
        decode_notice(topic, payload.as_bytes(), published())
            .expect("parses")
            .expect("a real event")
    }

    fn has_tags(notice: &GcnNotice, expected: &[&str]) {
        for tag in expected {
            assert!(
                notice.tags.iter().any(|t| t == tag),
                "{tag} not in {:?}",
                notice.tags
            );
        }
    }

    fn lvk_alert(superevent_id: &str, alert_type: &str, skymap: Option<&[u8]>) -> String {
        let event = skymap.map(|bytes| {
            serde_json::json!({
                "time": "2026-11-28T10:00:00.7Z",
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
    fn an_lvk_alert_keeps_its_skymap_out_of_the_content_and_properties() {
        let skymap = peaked_multiorder_skymap(150.0, 30.0);
        let payload = lvk_alert("S261128a", "PRELIMINARY", Some(&skymap));
        let notice = decode("igwn.gwalert", &payload);
        assert_eq!(notice.id, sha256_hex(payload.as_bytes()));
        assert_eq!(notice.notice_type, "PRELIMINARY");
        assert_eq!(notice.aliases, ["IGWN#S261128a"]);
        has_tags(
            &notice,
            &[
                "LVK",
                "GW",
                "BNS",
                "AllSky",
                "gstlal",
                "H1",
                "L1",
                "MultiInstrument",
                "Significant",
            ],
        );
        assert_eq!(dateobs_id(notice.dateobs().unwrap()), "2026-11-28T10:00:01");
        assert_eq!(notice.localization, Some(Localization::Skymap(skymap)));
        assert!(!notice.properties.contains_key("skymap"));
        assert_eq!(notice.properties.get_str("pipeline").unwrap(), "gstlal");
        assert!(notice.properties.get_document("urls").is_ok());
        assert!(!notice.content.contains("\"skymap\""));
        assert!(notice.content.contains("S261128a"));
    }

    #[test]
    fn an_lvk_retraction_has_no_event_fields() {
        let notice = decode("igwn.gwalert", &lvk_alert("S261128a", "RETRACTION", None));
        assert_eq!(notice.aliases, ["IGWN#S261128a"]);
        assert_eq!(notice.tags, ["LVK", "GW", "retracted"]);
        assert_eq!(notice.trigger_time, None);
        assert_eq!(notice.localization, None);
        assert!(notice.properties.is_empty());
    }

    #[test]
    fn lvk_mock_and_test_superevents_are_skipped() {
        for id in ["MS261128a", "TS261128a"] {
            let payload = lvk_alert(id, "PRELIMINARY", Some(&peaked_multiorder_skymap(0.0, 0.0)));
            assert_eq!(
                decode_notice("igwn.gwalert", payload.as_bytes(), published()).unwrap(),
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
<Param name="Long_short" value="Long" />
<Param name="LightCurve_URL" value="http://heasarc.gsfc.nasa.gov/FTP/fermi/data/gbm/triggers/2026/bn260428597/quicklook/glg_lc_medres34_bn260428597.gif" />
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
<Why importance="0.9">
<Inference probability="1.0"><Concept>process.variation.burst;em.gamma</Concept></Inference>
</Why>
</voe:VOEvent>"#;

    #[test]
    fn a_fermi_voevent_reads_its_position_alias_and_tags() {
        let notice = decode("gcn.classic.voevent.FERMI_GBM_FIN_POS", FERMI_FIN_POS);
        assert_eq!(notice.trigger_id, "799078840");
        assert_eq!(notice.notice_type, "FIN_POS");
        assert_eq!(notice.aliases, ["FERMI#bn260428597"]);
        assert_eq!(notice.tags, ["Fermi", "GRB", "long"]);
        assert_eq!(dateobs_id(notice.dateobs().unwrap()), "2026-04-28T14:20:36");
        assert_eq!(
            notice.localization,
            Some(Localization::Circle {
                ra: 276.95,
                dec: 1.87,
                radius_deg: 2.12 * FERMI_GBM_SIGMAS_FOR_90
            })
        );
        assert_eq!(notice.properties.get_str("Burst_Signif").unwrap(), "6.5");
        assert!(notice
            .properties
            .get_str("ivorn")
            .unwrap()
            .starts_with("ivo://nasa.gsfc.gcn/Fermi#"));
        assert_eq!(notice.content, FERMI_FIN_POS);
        let delay = notice.notice_time - notice.trigger_time.unwrap();
        assert_eq!(delay.num_seconds(), 626);
    }

    #[test]
    fn a_fermi_voevent_without_a_radius_gets_the_default() {
        let xml = FERMI_FIN_POS.replace("<Error2Radius>2.1200</Error2Radius>", "");
        let notice = decode("gcn.classic.voevent.FERMI_GBM_FLT_POS", &xml);
        let Some(Localization::Circle { radius_deg, .. }) = notice.localization else {
            panic!("expected a circle");
        };
        assert_eq!(
            radius_deg,
            FERMI_GBM_DEFAULT_RADIUS_DEG * FERMI_GBM_SIGMAS_FOR_90
        );
    }

    #[test]
    fn a_test_voevent_is_skipped() {
        let xml = FERMI_FIN_POS.replace("role=\"observation\"", "role=\"test\"");
        assert_eq!(
            decode_notice(
                "gcn.classic.voevent.FERMI_GBM_FIN_POS",
                xml.as_bytes(),
                published()
            )
            .unwrap(),
            None
        );
    }

    const FERMI_SUBTHRESH: &str = r#"<?xml version = '1.0' encoding = 'UTF-8'?>
<voe:VOEvent ivorn="ivo://nasa.gsfc.gcn/Fermi#GBM_SubThresh_2021-06-23T01:26:03.00_646104368_0-701" role="test" version="2.0">
<Who>
<Date>2021-06-23T06:24:03</Date>
</Who>
<What>
<Param name="Trans_Num" value="646104368" ucd="meta.id" />
<Param name="Trigger_ID" value="0x0" />
<Group name="Trigger_ID">
<Param name="Test_Submission" value="false" />
</Group>
<Group name="Misc_Flags">
<Param name="Duration_class" value="short" />
</Group>
<Param name="HealPix_URL" value="https://gcn.gsfc.nasa.gov/notices_gbm_sub/gbm_subthresh_646104368.383999_healpix.fits" ucd="meta.ref.url" />
</What>
<WhereWhen>
<ObsDataLocation><ObservationLocation><AstroCoords coord_system_id="UTC-FK5-GEO">
<Time unit="s"><TimeInstant><ISOTime>2021-06-23T01:26:03.38</ISOTime></TimeInstant></Time>
<Position2D unit="deg"><Name1>RA</Name1><Name2>Dec</Name2>
<Value2><C1>222.3199</C1><C2>21.8900</C2></Value2>
<Error2Radius>44.3900</Error2Radius>
</Position2D>
</AstroCoords></ObservationLocation></ObsDataLocation>
</WhereWhen>
<Why importance="0.5">
<Inference probability="0.5"><Concept>process.variation.trans;em.gamma</Concept></Inference>
</Why>
</voe:VOEvent>"#;

    #[test]
    fn subthreshold_triggers_have_no_burst_alias() {
        let notice = decode("gcn.classic.voevent.FERMI_GBM_SUBTHRESH", FERMI_SUBTHRESH);
        assert_eq!(notice.source, Source::FermiGbmSubthreshold);
        assert_eq!(notice.trigger_id, "646104368");
        assert!(notice.aliases.is_empty());

        let xml = FERMI_SUBTHRESH.replace(
            r#"name="Test_Submission" value="false""#,
            r#"name="Test_Submission" value="true""#,
        );
        assert_eq!(
            decode_notice(
                "gcn.classic.voevent.FERMI_GBM_SUBTHRESH",
                xml.as_bytes(),
                published()
            )
            .unwrap(),
            None
        );
    }

    #[test]
    fn an_icecube_track_takes_the_first_id_and_its_radius() {
        let notice = decode(
            "gcn.notices.icecube.gold_bronze_track_alerts",
            r#"{"id": ["138590_39138551"], "event_name": ["IceCube-240918A"], "alert_type": "initial",
                "trigger_time": "2024-09-18T07:19:10Z", "alert_datetime": "2024-09-18T07:20:00Z",
                "ra": 10.0, "dec": 20.0, "ra_dec_error": 0.8,
                "pipeline": "Gold Track Alert", "nu_energy": 180.0}"#,
        );
        assert_eq!(notice.trigger_id, "138590_39138551");
        assert_eq!(notice.aliases, ["IceCube#IceCube-240918A"]);
        assert_eq!(notice.tags, ["IceCube", "Neutrino", "Gold"]);
        assert_eq!(
            notice.localization,
            Some(Localization::Circle {
                ra: 10.0,
                dec: 20.0,
                radius_deg: 0.8
            })
        );
        assert!(notice.notice_time > notice.trigger_time.unwrap());
        assert_eq!(notice.properties.get_f64("nu_energy").unwrap(), 180.0);
    }

    #[test]
    fn a_retraction_on_the_core_schema_is_tagged() {
        let notice = decode(
            "gcn.notices.icecube.gold_bronze_track_alerts",
            r#"{"id": ["1_2"], "alert_type": "retraction", "trigger_time": "2024-09-18T07:19:10Z"}"#,
        );
        has_tags(&notice, &["retracted"]);
        assert_eq!(notice.localization, None);
    }

    #[test]
    fn an_frb_takes_the_major_axis_and_falls_back_to_the_kafka_time() {
        let notice = decode(
            "gcn.notices.chime.frb",
            r#"{"alert_type": "initial", "trigger_time": "2024-09-18T07:19:10.765268Z",
                "id": "427325191", "snr": 12.6985, "ra": 346.7785, "dec": 12.6324,
                "ra_dec_error": [0.5038, 0.5989, 0], "dm": 279.42}"#,
        );
        assert_eq!(notice.trigger_id, "427325191");
        assert_eq!(notice.tags, ["CHIME", "FRB"]);
        assert_eq!(notice.notice_time, published());
        let Some(Localization::Circle { radius_deg, .. }) = notice.localization else {
            panic!("expected a circle");
        };
        assert_eq!(radius_deg, 0.5989);
    }

    #[test]
    fn an_icecube_lvk_search_carries_its_superevents_alias() {
        let notice = decode(
            "gcn.notices.icecube.lvk_nu_track_search",
            r#"{"type": "IceCube LVK Alert Nu Track Search", "ref_ID": "S230914ak",
                "alert_datetime": "2023-09-14T11:49:16.526Z", "trigger_time": "2023-09-14T11:14:01.039Z",
                "n_events_coincident": 0, "coincident_events": [],
                "pval_generic": null, "pval_bayesian": null}"#,
        );
        assert_eq!(notice.source, Source::IceCubeLvk);
        assert_eq!(notice.aliases, ["IGWN#S230914ak"]);
        assert!(notice.tags.is_empty());
        assert_eq!(notice.localization, None);
        assert_eq!(notice.properties.get_i64("n_events_coincident").unwrap(), 0);
    }

    #[test]
    fn every_default_topic_has_a_parser() {
        for topic in crate::gcn::DEFAULT_TOPICS {
            assert!(is_supported_topic(topic), "{topic}");
        }
        assert!(matches!(
            decode_notice("gcn.notices.boom.alert", b"{}", published()),
            Err(NoticeError::UnknownTopic(_))
        ));
    }

    #[test]
    fn times_without_a_zone_are_utc() {
        assert_eq!(
            datetime_to_jd(parse_time("1970-01-01T00:00:00").unwrap()),
            2_440_587.5
        );
        assert_eq!(
            datetime_to_jd(parse_time("1970-01-01T12:00:00Z").unwrap()),
            2_440_588.0
        );
        assert!(parse_time("1970-01-01 00:00:00").is_err());
    }

    #[test]
    fn dateobs_rounds_to_the_nearest_second() {
        let mut notice = decode(
            "gcn.notices.chime.frb",
            r#"{"id": "1", "trigger_time": "2024-09-18T07:19:10.49Z"}"#,
        );
        assert_eq!(dateobs_id(notice.dateobs().unwrap()), "2024-09-18T07:19:10");
        notice.trigger_time = Some(parse_time("2024-09-18T07:19:59.7Z").unwrap());
        assert_eq!(dateobs_id(notice.dateobs().unwrap()), "2024-09-18T07:20:00");
    }
}
