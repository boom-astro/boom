#![recursion_limit = "512"] // for large bson docs and CutoutStorage's s3 client
use apache_avro::{types::Value, Reader, Writer};
use boom::{
    alert::AlertWorker,
    conf::get_test_db,
    enrichment::{EnrichmentWorker, ZtfSkydiffEnrichmentWorker},
    filter::{
        alert_to_avro_bytes, load_alert_schema, Alert, FilterWorker, Origin, ZtfSkydiffFilterWorker,
    },
    utils::{
        enums::Survey,
        testing::{
            drop_alert_from_collections, insert_custom_test_filter, remove_test_filter,
            ztf_alert_worker, ztf_skydiff_alert_worker, AlertRandomizer, TEST_CONFIG_FILE,
        },
    },
};
use mongodb::bson::{doc, Document};

const LIGHT_CURVE_FILTER: &str = r#"[
    {"$match": {"candidate.reliability": {"$gt": 0.5}, "prv_candidates.0": {"$exists": true}}},
    {"$project": {
        "objectId": 1,
        "annotations.detections": {"$size": "$prv_candidates"},
        "annotations.fluxes": {"$size": "$fp_hists"}
    }}
]"#;

/// The alert of an image of this program, a day earlier, as is the first of its forced fluxes.
/// The others are the same.
fn earlier(packet: &[u8], program: &str) -> Vec<u8> {
    let reader = Reader::new(packet).unwrap();
    let schema = reader.writer_schema().clone();
    let Value::Record(mut alert) = reader.into_iter().next().unwrap().unwrap() else {
        panic!("an alert must be a record")
    };
    for (name, value) in &mut alert {
        match (name.as_str(), value) {
            ("prvDiaSources", Value::Union(_, history)) => **history = Value::Array(Vec::new()),
            ("prvDiaForcedSources", Value::Union(_, history)) => {
                let Value::Array(fluxes) = &mut **history else {
                    panic!("the alert must have forced fluxes")
                };
                let Value::Record(first) = &mut fluxes[0] else {
                    panic!("a flux must be a record")
                };
                for (name, value) in first {
                    if let ("midpointMjd", Value::Double(mjd)) = (name.as_str(), value) {
                        *mjd -= 1.0;
                    }
                }
            }
            ("diaSource", Value::Record(source)) => {
                for (name, value) in source {
                    match (name.as_str(), value) {
                        ("midpointMjd", Value::Double(mjd)) => *mjd -= 1.0,
                        ("programCategory", Value::Union(_, category)) => {
                            **category = Value::String(program.to_string());
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    let mut writer = Writer::new(&schema, Vec::new());
    writer.append(Value::Record(alert)).unwrap();
    writer.into_inner().unwrap()
}

fn programids(alert: &Alert, origin: Origin) -> Vec<i32> {
    let points = alert.photometry.iter().filter(|p| p.origin == origin);
    points.map(|p| p.programid).collect()
}

/// What only the partnership may see does not pass a filter for public alerts, nor do its
/// points reach that filter in the light curve of a public alert.
#[tokio::test]
async fn test_ztf_skydiff_alerts_through_every_worker() {
    let db = get_test_db().await;
    let mut alert_worker = ztf_skydiff_alert_worker().await;
    let (single, number, ra, dec, single_bytes) =
        AlertRandomizer::new_randomized(Survey::ZtfSkydiff)
            .dec(30.0)
            .get()
            .await;
    let object_id = format!("ZTFSKYDIFF-{number}");
    let (stacked, _, _, _, stacked_bytes) = AlertRandomizer::new_randomized(Survey::ZtfSkydiff)
        .path("tests/data/alerts/ztfskydiff/stack.avro")
        .objectid(number.clone())
        .ra(ra)
        .dec(dec)
        .get()
        .await;
    let (private, _, _, _, private_bytes) = AlertRandomizer::new_randomized(Survey::ZtfSkydiff)
        .objectid(number)
        .ra(ra)
        .dec(dec)
        .get()
        .await;
    let private_bytes = earlier(&private_bytes, "2");

    // ZTF's own object at the same place.
    let mut ztf_worker = ztf_alert_worker().await;
    let (ztf_candid, ztf_id, _, _, ztf_bytes) = AlertRandomizer::new_randomized(Survey::Ztf)
        .ra(ra)
        .dec(dec)
        .get()
        .await;
    ztf_worker.process_alert(&ztf_bytes).await.unwrap();

    for bytes in [&private_bytes, &single_bytes, &stacked_bytes] {
        alert_worker.process_alert(bytes).await.unwrap();
    }

    let aux = db
        .collection::<Document>("ZTFSKYDIFF_alerts_aux")
        .find_one(doc! {"_id": &object_id})
        .await
        .unwrap()
        .unwrap();
    let points = |field: &str| -> Vec<(Option<i32>, Option<i32>)> {
        let points = aux.get_array(field).unwrap().iter();
        let points = points.map(|p| p.as_document().unwrap());
        points
            .map(|p| (p.get_i32("programid").ok(), p.get_i32("cadence").ok()))
            .collect()
    };
    let public = (Some(1), None);
    assert_eq!(
        points("prv_candidates"),
        [public, public, (Some(2), None), public]
    );
    let mut fluxes = points("fp_hists");
    fluxes.sort();
    assert_eq!(fluxes[..7], [public; 7]);
    assert_eq!(fluxes[7..], [(Some(2), None)]);
    assert_eq!(points("stack_candidates"), [(Some(1), Some(604_800))]);
    assert_eq!(points("stack_fp_hists"), [(Some(1), Some(604_800))]);
    let aliases = aux.get_document("aliases").unwrap();
    let linked = aliases.get_array("ZTF").unwrap();
    assert!(linked.iter().any(|id| id.as_str() == Some(&ztf_id)));
    let ztf_aux = db
        .collection::<Document>("ZTF_alerts_aux")
        .find_one(doc! {"_id": &ztf_id})
        .await
        .unwrap()
        .unwrap();
    let back = ztf_aux.get_document("aliases").unwrap();
    assert!(!back.contains_key("ZTFSKYDIFF"));

    let mut enrichment_worker = ZtfSkydiffEnrichmentWorker::new(TEST_CONFIG_FILE, None)
        .await
        .unwrap();
    let candids = [single, stacked, private];
    enrichment_worker.process_alerts(&candids).await.unwrap();
    for (candid, program, stationary) in [(single, 1, true), (stacked, 1, true), (private, 2, true)]
    {
        let alert = db
            .collection::<Document>("ZTFSKYDIFF_alerts")
            .find_one(doc! {"_id": candid})
            .await
            .unwrap()
            .unwrap();
        let candidate = alert.get_document("candidate").unwrap();
        assert_eq!(candidate.get_str("band").unwrap(), "r");
        assert_eq!(candidate.get_i32("programid").unwrap(), program);
        let properties = alert.get_document("properties").unwrap();
        assert_eq!(properties.get_bool("stationary").unwrap(), stationary);
        let photstats = properties.get_document("photstats").unwrap();
        assert!(photstats.get_document("r").is_ok());
    }

    let filter_id = insert_custom_test_filter(&Survey::ZtfSkydiff, LIGHT_CURVE_FILTER)
        .await
        .unwrap();
    let filters = Some(vec![filter_id.clone()]);
    let mut filter_worker = ZtfSkydiffFilterWorker::new(TEST_CONFIG_FILE, filters)
        .await
        .unwrap();
    let ids = candids.map(|id| id.to_string());
    let mut alerts = filter_worker.process_alerts(&ids).await.unwrap();
    remove_test_filter(&filter_id, &Survey::ZtfSkydiff)
        .await
        .unwrap();
    alerts.sort_by_key(|alert| alert.candid != single);
    let passed: Vec<i64> = alerts.iter().map(|alert| alert.candid).collect();
    assert_eq!(passed, [single, stacked]);
    for (alert, annotations) in alerts.iter().zip([
        r#"{"detections":3,"fluxes":7}"#,
        r#"{"detections":1,"fluxes":1}"#,
    ]) {
        assert_eq!(alert.filters[0].annotations, annotations);
        assert!(alert.photometry.iter().all(|p| p.band == "ztfr"));
        assert!(!alert.cutout_difference.is_empty());
        alert_to_avro_bytes(alert, &load_alert_schema().unwrap()).unwrap();
    }
    assert_eq!(programids(&alerts[0], Origin::Alert), [1, 1, 2, 1]);
    let mut fluxes = programids(&alerts[0], Origin::ForcedPhot);
    fluxes.sort();
    assert_eq!(fluxes, [1, 1, 1, 1, 1, 1, 1, 2]);
    assert_eq!(programids(&alerts[1], Origin::Alert), [1]);

    for candid in candids {
        drop_alert_from_collections(candid, &Survey::ZtfSkydiff)
            .await
            .unwrap();
    }
    drop_alert_from_collections(ztf_candid, &Survey::Ztf)
        .await
        .unwrap();
}
