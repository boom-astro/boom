#![recursion_limit = "512"]
use apache_avro::types::Value;
use boom::{
    alert::{AlertWorker, DesiSpectra, FritzSpectra, ProcessAlertStatus},
    conf::get_test_db,
    enrichment::{EnrichmentWorker, SpectraEnrichmentWorker},
    filter::{alert_to_avro_bytes, load_alert_schema, FilterWorker, SpectraFilterWorker},
    utils::{
        enums::Survey,
        testing::{
            drop_alert_from_collections, insert_custom_test_filter, insert_test_filter,
            remove_test_filter, spectra_alert_worker, AlertRandomizer, TEST_CONFIG_FILE,
        },
    },
};
use mongodb::bson::doc;

fn spectrum(survey: Survey, object_id: &str, exposure_id: &str, jd: f64) -> AlertRandomizer {
    AlertRandomizer::new_randomized(survey)
        .objectid(object_id)
        .rand_candid()
        .candidate_field("exposure_id", Value::String(exposure_id.to_string()))
        .candidate_field("jd", Value::Double(jd))
}

#[tokio::test]
async fn test_process_desi_spectrum() {
    let mut worker = spectra_alert_worker::<DesiSpectra>().await;
    let (candid, object_id, ra, dec, bytes) =
        AlertRandomizer::new_randomized(Survey::Desi).get().await;
    assert_eq!(
        worker.process_alert(&bytes).await.unwrap(),
        ProcessAlertStatus::Added(candid)
    );
    assert_eq!(
        worker.process_alert(&bytes).await.unwrap(),
        ProcessAlertStatus::Exists(candid)
    );

    let db = get_test_db().await;
    let alert = db
        .collection::<mongodb::bson::Document>("DESI_alerts")
        .find_one(doc! { "_id": candid })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(alert.get_str("objectId").unwrap(), object_id);
    let candidate = alert.get_document("candidate").unwrap();
    assert_eq!(candidate.get_f64("ra").unwrap(), ra);
    assert_eq!(candidate.get_f64("dec").unwrap(), dec);
    assert_eq!(
        alert
            .get_document("spectrum")
            .unwrap()
            .get_array("flux")
            .unwrap()
            .len(),
        3
    );

    let aux = db
        .collection::<mongodb::bson::Document>("DESI_alerts_aux")
        .find_one(doc! { "_id": &object_id })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(aux.get_array("spectra").unwrap().len(), 1);
    assert!(aux
        .get_document("aliases")
        .unwrap()
        .get_array("ZTF")
        .is_ok());

    drop_alert_from_collections(candid, &Survey::Desi)
        .await
        .unwrap();
}

#[tokio::test]
async fn test_a_new_rv_epoch_passes_a_spectrum_filter() {
    let mut alert_worker = spectra_alert_worker::<DesiSpectra>().await;
    let object_id = format!("DESI-{}", uuid::Uuid::new_v4());
    let (first_candid, .., first) = spectrum(Survey::Desi, &object_id, "a", 2459300.75)
        .get()
        .await;
    let (second_candid, .., second) = spectrum(Survey::Desi, &object_id, "b", 2459310.75)
        .candidate_field("rv", Value::Union(1, Box::new(Value::Float(40.0))))
        .get()
        .await;
    let mut enrichment = SpectraEnrichmentWorker::<DesiSpectra>::new(TEST_CONFIG_FILE, None)
        .await
        .unwrap();
    // Each spectrum is enriched on arrival, as the scheduler does it.
    assert_eq!(
        alert_worker.process_alert(&first).await.unwrap(),
        ProcessAlertStatus::Added(first_candid)
    );
    enrichment.process_alerts(&[first_candid]).await.unwrap();
    alert_worker.process_alert(&second).await.unwrap();
    enrichment.process_alerts(&[second_candid]).await.unwrap();

    let filter_id = insert_custom_test_filter(
        &Survey::Desi,
        r#"[{"$match": {"properties.new_epoch": true, "properties.rv_delta_sig": {"$gt": 5}}},
            {"$project": {"objectId": 1, "annotations.rv_delta": "$properties.rv_delta"}}]"#,
    )
    .await
    .unwrap();
    let mut filter_worker =
        SpectraFilterWorker::<DesiSpectra>::new(TEST_CONFIG_FILE, Some(vec![filter_id.clone()]))
            .await
            .unwrap();
    let result = filter_worker
        .process_alerts(&[first_candid.to_string(), second_candid.to_string()])
        .await;
    remove_test_filter(&filter_id, &Survey::Desi).await.unwrap();

    // Only the second spectrum adds an epoch, 60 km/s from the first.
    let alerts = result.unwrap();
    assert_eq!(alerts.len(), 1);
    let alert = &alerts[0];
    assert_eq!(alert.candid, second_candid);
    assert_eq!(alert.survey, Survey::Desi);
    assert_eq!(alert.filters[0].annotations, r#"{"rv_delta":60.0}"#);
    let properties = alert
        .spectrum
        .as_ref()
        .unwrap()
        .properties
        .as_ref()
        .unwrap();
    assert_eq!(properties.n_spectra, 2);
    assert_eq!(properties.n_epochs, 2);
    assert!(!properties.first_spectrum);
    assert!(properties.new_epoch);
    assert_eq!(properties.rv_delta, Some(60.0));
    let _ = alert_to_avro_bytes(alert, &load_alert_schema().unwrap()).unwrap();

    for candid in [first_candid, second_candid] {
        drop_alert_from_collections(candid, &Survey::Desi)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn test_fritz_filters_see_only_their_groups() {
    let mut alert_worker = spectra_alert_worker::<FritzSpectra>().await;
    let mut candids = Vec::new();
    for group in [1, 2] {
        let object_id = format!("ZTF{}", uuid::Uuid::new_v4().simple());
        let (candid, .., bytes) = spectrum(Survey::Fritz, &object_id, "1", 2459300.75)
            .candidate_field("groups", Value::Array(vec![Value::Int(group)]))
            .get()
            .await;
        alert_worker.process_alert(&bytes).await.unwrap();
        candids.push(candid);
    }
    let mut enrichment = SpectraEnrichmentWorker::<FritzSpectra>::new(TEST_CONFIG_FILE, None)
        .await
        .unwrap();
    enrichment.process_alerts(&candids).await.unwrap();

    // The test filter holds permission for Fritz group 1 only.
    let filter_id = insert_test_filter(&Survey::Fritz, false).await.unwrap();
    let mut filter_worker =
        SpectraFilterWorker::<FritzSpectra>::new(TEST_CONFIG_FILE, Some(vec![filter_id.clone()]))
            .await
            .unwrap();
    let result = filter_worker
        .process_alerts(&candids.iter().map(i64::to_string).collect::<Vec<_>>())
        .await;
    remove_test_filter(&filter_id, &Survey::Fritz)
        .await
        .unwrap();

    let alerts = result.unwrap();
    assert_eq!(alerts.len(), 1);
    assert_eq!(alerts[0].candid, candids[0]);
    assert_eq!(
        alerts[0].spectrum.as_ref().unwrap().candidate.groups,
        vec![1]
    );

    for candid in candids {
        drop_alert_from_collections(candid, &Survey::Fritz)
            .await
            .unwrap();
    }
}
