#![recursion_limit = "512"] // for large bson docs and CutoutStorage's s3 client
use boom::{
    alert::{AlertWorker, ProcessAlertStatus},
    conf::{get_test_cutout_storage, get_test_db},
    enrichment::{EnrichmentWorker, JwstEnrichmentWorker},
    filter::{alert_to_avro_bytes, load_alert_schema, FilterWorker, JwstFilterWorker},
    utils::{
        enums::Survey,
        testing::{
            drop_alert_from_collections, insert_test_filter, jwst_alert_worker, remove_test_filter,
            roman_alert_worker, AlertRandomizer, TEST_CONFIG_FILE,
        },
    },
};
use mongodb::bson::{doc, Document};

/// SN 2023adzr in COSMOS: the last of seven detections, in F115W and F150W.
#[tokio::test]
async fn test_jwst_alert_through_every_worker() {
    let mut alert_worker = jwst_alert_worker().await;
    let (candid, object_id, ra, dec, bytes_content) =
        AlertRandomizer::new_randomized(Survey::Jwst).get().await;
    let object_id = format!("JWST-{object_id}");
    let status = alert_worker.process_alert(&bytes_content).await.unwrap();
    assert_eq!(status, ProcessAlertStatus::Added(candid));
    let status = alert_worker.process_alert(&bytes_content).await.unwrap();
    assert_eq!(status, ProcessAlertStatus::Exists(candid));

    let mut enrichment_worker = JwstEnrichmentWorker::new(TEST_CONFIG_FILE, None)
        .await
        .unwrap();
    let processed = enrichment_worker.process_alerts(&[candid]).await.unwrap();
    assert_eq!(processed, vec![format!("{}", candid)]);

    let db = get_test_db().await;
    let alert = db
        .collection::<Document>("JWST_alerts")
        .find_one(doc! {"_id": candid})
        .await
        .unwrap()
        .unwrap();
    assert_eq!(alert.get_str("objectId").unwrap(), object_id);
    let candidate = alert.get_document("candidate").unwrap();
    assert_eq!(candidate.get_f64("ra").unwrap(), ra);
    assert_eq!(candidate.get_f64("dec").unwrap(), dec);
    assert_eq!(candidate.get_str("band").unwrap(), "F150W");
    let properties = alert.get_document("properties").unwrap();
    assert!(!properties.get_bool("rock").unwrap());
    let photstats = properties.get_document("photstats").unwrap();
    let mut bands: Vec<&String> = photstats.keys().collect();
    bands.sort();
    assert_eq!(bands, ["f115w", "f150w"]);

    let aux = db
        .collection::<Document>("JWST_alerts_aux")
        .find_one(doc! {"_id": &object_id})
        .await
        .unwrap()
        .unwrap();
    assert_eq!(aux.get_array("prv_candidates").unwrap().len(), 7);
    assert_eq!(aux.get_array("fp_hists").unwrap().len(), 8);

    let filter_id = insert_test_filter(&Survey::Jwst, true).await.unwrap();
    let mut filter_worker = JwstFilterWorker::new(TEST_CONFIG_FILE, Some(vec![filter_id.clone()]))
        .await
        .unwrap();
    let result = filter_worker.process_alerts(&[format!("{}", candid)]).await;
    remove_test_filter(&filter_id, &Survey::Jwst).await.unwrap();
    let alerts = result.unwrap();
    assert_eq!(alerts.len(), 1);
    assert_eq!(alerts[0].object_id, object_id);
    assert_eq!(alerts[0].survey, Survey::Jwst);
    assert_eq!(alerts[0].photometry.len(), 15);
    assert!(alerts[0]
        .photometry
        .iter()
        .all(|p| ["jwstF115W", "jwstF150W"].contains(&p.band.as_str())));
    alert_to_avro_bytes(&alerts[0], &load_alert_schema().unwrap()).unwrap();

    let cutouts = get_test_cutout_storage(&Survey::Jwst)
        .await
        .retrieve_cutouts(candid, false)
        .await
        .unwrap();
    assert!(!cutouts.cutout_difference.is_empty());

    drop_alert_from_collections(candid, &Survey::Jwst)
        .await
        .unwrap();
}

/// The same number in the two surveys is two objects, linked when they share a position.
#[tokio::test]
async fn test_jwst_and_roman_objects_are_linked() {
    let mut jwst = jwst_alert_worker().await;
    let mut roman = roman_alert_worker().await;
    let (jwst_candid, number, ra, dec, bytes) =
        AlertRandomizer::new_randomized(Survey::Jwst).get().await;
    jwst.process_alert(&bytes).await.unwrap();
    let (roman_candid, _, _, _, bytes) = AlertRandomizer::new_randomized(Survey::Roman)
        .objectid(number.clone())
        .ra(ra)
        .dec(dec)
        .get()
        .await;
    roman.process_alert(&bytes).await.unwrap();

    let db = get_test_db().await;
    for (survey, other) in [("JWST", "ROMAN"), ("ROMAN", "JWST")] {
        let aux = db
            .collection::<Document>(&format!("{survey}_alerts_aux"))
            .find_one(doc! {"_id": format!("{survey}-{number}")})
            .await
            .unwrap()
            .unwrap();
        let aliases = aux.get_document("aliases").unwrap();
        let linked: Vec<&str> = aliases
            .get_array(other)
            .unwrap()
            .iter()
            .filter_map(|id| id.as_str())
            .collect();
        assert_eq!(linked, [format!("{other}-{number}")]);
    }

    drop_alert_from_collections(jwst_candid, &Survey::Jwst)
        .await
        .unwrap();
    drop_alert_from_collections(roman_candid, &Survey::Roman)
        .await
        .unwrap();
}
