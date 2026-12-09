#![recursion_limit = "512"] // for large bson docs and CutoutStorage's s3 client
use boom::{
    alert::{
        AlertWorker, ProcessAlertStatus, DECAM_DEC_RANGE, LSST_DEC_RANGE, ZTF_DECAM_XMATCH_RADIUS,
        ZTF_LSST_XMATCH_RADIUS,
    },
    clickhouse::ClickhouseClient,
    conf::{get_test_cutout_storage, get_test_db, AppConfig},
    enrichment::{
        add_decam_match, attach_photometry, create_ztf_alert_pipeline, fetch_alerts,
        fetch_ztf_lightcurves, EnrichmentWorker, EnrichmentWorkerError, ZtfAlertForEnrichment,
        ZtfEnrichmentWorker,
    },
    filter::{alert_to_avro_bytes, load_alert_schema, FilterWorker, Origin, ZtfFilterWorker},
    utils::{
        enums::Survey,
        lightcurves::{flux2mag, ZTF_ZP},
        testing::{
            decam_alert_worker, drop_alert_from_collections, insert_test_filter, lsst_alert_worker,
            remove_test_filter, ztf_alert_worker, AlertRandomizer, TEST_CONFIG_FILE,
        },
    },
};
use mongodb::bson::{doc, Document};

#[tokio::test]
async fn test_process_ztf_alert() {
    let mut alert_worker = ztf_alert_worker().await;

    let (candid, object_id, ra, dec, bytes_content) =
        AlertRandomizer::new_randomized(Survey::Ztf).get().await;
    let status = alert_worker.process_alert(&bytes_content).await.unwrap();
    assert_eq!(status, ProcessAlertStatus::Added(candid));

    // Attempting to insert the error again is a no-op, not an error:
    let status = alert_worker.process_alert(&bytes_content).await.unwrap();
    assert_eq!(status, ProcessAlertStatus::Exists(candid));

    // let's query the database to check if the alert was inserted
    let db = get_test_db().await;
    let alert_collection_name = "ZTF_alerts";
    let filter = doc! {"_id": candid};

    let alert = db
        .collection::<mongodb::bson::Document>(alert_collection_name)
        .find_one(filter.clone())
        .await
        .unwrap();
    assert!(alert.is_some());
    let alert = alert.unwrap();
    assert_eq!(alert.get_i64("_id").unwrap(), candid);
    assert_eq!(alert.get_str("objectId").unwrap(), object_id);
    let candidate = alert.get_document("candidate").unwrap();
    assert_eq!(candidate.get_f64("ra").unwrap(), ra);
    assert_eq!(candidate.get_f64("dec").unwrap(), dec);

    // check that the cutouts were inserted
    let cutout_storage = get_test_cutout_storage(&Survey::Ztf).await;
    let cutouts = cutout_storage
        .retrieve_cutouts(candid, false)
        .await
        .unwrap();
    assert_eq!(cutouts.candid, candid);

    // check that the aux collection was inserted
    let aux_collection_name = "ZTF_alerts_aux";
    let filter_aux = doc! {"_id": &object_id};
    let aux = db
        .collection::<mongodb::bson::Document>(aux_collection_name)
        .find_one(filter_aux.clone())
        .await
        .unwrap();

    assert!(aux.is_some());
    let aux = aux.unwrap();
    assert_eq!(aux.get_str("_id").unwrap(), &object_id);
    for field in ["prv_candidates", "prv_nondetections", "fp_hists"] {
        assert!(!aux.contains_key(field), "aux should not hold {field}");
    }

    // the light curve is in ClickHouse
    let config = AppConfig::from_path(TEST_CONFIG_FILE).unwrap();
    let ch = ClickhouseClient::new(&config.clickhouse).unwrap();
    let lightcurve = fetch_ztf_lightcurves(&ch, &[object_id.as_str()])
        .await
        .unwrap()
        .remove(&object_id)
        .unwrap();
    assert_eq!(lightcurve.prv_candidates.len(), 8);
    assert_eq!(lightcurve.prv_nondetections.len(), 3);
    assert_eq!(lightcurve.fp_hists.len(), 10);

    drop_alert_from_collections(candid, &Survey::Ztf)
        .await
        .unwrap();
}

#[tokio::test]
async fn test_process_ztf_alert_xmatch() {
    let db = get_test_db().await;

    // ZTF setup: the dec should be *below* the LSST dec limit:
    let mut alert_worker = ztf_alert_worker().await;
    let ztf_alert_randomizer =
        AlertRandomizer::new_randomized(Survey::Ztf).dec(LSST_DEC_RANGE.1 - 10.0);

    let (_, object_id, ra, dec, bytes_content) = ztf_alert_randomizer.clone().get().await;
    let aux_collection_name = "ZTF_alerts_aux";
    let filter_aux = doc! {"_id": &object_id};

    // LSST setup
    let mut lsst_alert_worker = lsst_alert_worker().await;

    // 1. LSST alert further than max radius, ZTF alert should not have an LSST alias
    let (_, _, _, _, lsst_bytes_content) = AlertRandomizer::new_randomized(Survey::Lsst)
        .ra(ra)
        .dec(dec + 1.1 * ZTF_LSST_XMATCH_RADIUS.to_degrees())
        .get()
        .await;
    lsst_alert_worker
        .process_alert(&lsst_bytes_content)
        .await
        .unwrap();

    alert_worker.process_alert(&bytes_content).await.unwrap();
    let aux = db
        .collection::<mongodb::bson::Document>(aux_collection_name)
        .find_one(filter_aux.clone())
        .await
        .unwrap()
        .unwrap();
    let matches = aux
        .get_document("aliases")
        .unwrap()
        .get_array("LSST")
        .unwrap();
    assert_eq!(matches.len(), 0);

    // 2. nearby LSST alert, ZTF alert should have an LSST alias
    let (_, lsst_object_id, _, _, lsst_bytes_content) =
        AlertRandomizer::new_randomized(Survey::Lsst)
            .ra(ra)
            .dec(dec + 0.9 * ZTF_LSST_XMATCH_RADIUS.to_degrees())
            .get()
            .await;
    lsst_alert_worker
        .process_alert(&lsst_bytes_content)
        .await
        .unwrap();

    let (_, _, _, _, bytes_content) = ztf_alert_randomizer.clone().rand_candid().get().await;
    alert_worker.process_alert(&bytes_content).await.unwrap();
    let aux = db
        .collection::<mongodb::bson::Document>(aux_collection_name)
        .find_one(filter_aux.clone())
        .await
        .unwrap()
        .unwrap();
    let lsst_matches = aux
        .get_document("aliases")
        .unwrap()
        .get_array("LSST")
        .unwrap()
        .iter()
        .map(|x| x.as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(lsst_matches, vec![lsst_object_id.clone()]);

    // 3. Closer LSST alert, ZTF alert should have a new LSST alias
    let (_, lsst_object_id, _, _, lsst_bytes_content) =
        AlertRandomizer::new_randomized(Survey::Lsst)
            .ra(ra)
            .dec(dec + 0.1 * ZTF_LSST_XMATCH_RADIUS.to_degrees())
            .get()
            .await;
    lsst_alert_worker
        .process_alert(&lsst_bytes_content)
        .await
        .unwrap();

    let (_, _, _, _, bytes_content) = ztf_alert_randomizer.clone().rand_candid().get().await;
    alert_worker.process_alert(&bytes_content).await.unwrap();
    let aux = db
        .collection::<mongodb::bson::Document>(aux_collection_name)
        .find_one(filter_aux.clone())
        .await
        .unwrap()
        .unwrap();
    let lsst_matches = aux
        .get_document("aliases")
        .unwrap()
        .get_array("LSST")
        .unwrap()
        .iter()
        .map(|x| x.as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(lsst_matches, vec![lsst_object_id.clone()]);

    // 4. Further LSST alert, ZTF alert should NOT have a new LSST alias
    let (_, bad_lsst_object_id, _, _, lsst_bytes_content) =
        AlertRandomizer::new_randomized(Survey::Lsst)
            .ra(ra)
            .dec(dec + 0.5 * ZTF_LSST_XMATCH_RADIUS.to_degrees())
            .get()
            .await;
    lsst_alert_worker
        .process_alert(&lsst_bytes_content)
        .await
        .unwrap();

    let (_, _, _, _, bytes_content) = ztf_alert_randomizer.clone().rand_candid().get().await;
    alert_worker.process_alert(&bytes_content).await.unwrap();
    let aux = db
        .collection::<mongodb::bson::Document>(aux_collection_name)
        .find_one(filter_aux.clone())
        .await
        .unwrap()
        .unwrap();
    let lsst_matches = aux
        .get_document("aliases")
        .unwrap()
        .get_array("LSST")
        .unwrap()
        .iter()
        .map(|x| x.as_str().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(lsst_matches, vec![lsst_object_id.clone()]);
    assert_ne!(lsst_matches, vec![bad_lsst_object_id]);

    // 5. This ZTF alert is above the LSST dec cutoff and therefore should not
    //    even attempt to match. Test this by creating an LSST alert with an
    //    unrealistically high dec that ZTF would otherwise match without this
    //    constraint:
    let (_, bad_object_id, bad_ra, bad_dec, bytes_content) =
        AlertRandomizer::new_randomized(Survey::Ztf)
            .dec(LSST_DEC_RANGE.1 + 10.0)
            .get()
            .await;

    let (_, _, _, _, lsst_bytes_content) = AlertRandomizer::new_randomized(Survey::Lsst)
        .ra(bad_ra)
        .dec(bad_dec + 0.9 * ZTF_LSST_XMATCH_RADIUS.to_degrees())
        .get()
        .await;
    lsst_alert_worker
        .process_alert(&lsst_bytes_content)
        .await
        .unwrap();

    alert_worker.process_alert(&bytes_content).await.unwrap();
    let bad_filter_aux = doc! {"_id": &bad_object_id};
    let aux = db
        .collection::<mongodb::bson::Document>(aux_collection_name)
        .find_one(bad_filter_aux)
        .await
        .unwrap()
        .unwrap();
    let lsst_matches = aux
        .get_document("aliases")
        .unwrap()
        .get_array("LSST")
        .unwrap()
        .iter()
        .map(|x| x.as_i64().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(lsst_matches.len(), 0);

    // DECAM setup (here we just verify that xmatching is done, and do not test all possible cases):
    let ztf_alert_randomizer =
        AlertRandomizer::new_randomized(Survey::Ztf).dec(DECAM_DEC_RANGE.1 - 10.0);

    let (_, object_id, ra, dec, bytes_content) = ztf_alert_randomizer.get().await;
    let filter_aux = doc! {"_id": &object_id};

    let mut decam_alert_worker = decam_alert_worker().await;
    let (_, decam_object_id, _, _, decam_bytes_content) =
        AlertRandomizer::new_randomized(Survey::Decam)
            .ra(ra)
            .dec(dec + 0.9 * ZTF_DECAM_XMATCH_RADIUS.to_degrees())
            .get()
            .await;

    decam_alert_worker
        .process_alert(&decam_bytes_content)
        .await
        .unwrap();

    alert_worker.process_alert(&bytes_content).await.unwrap();
    let aux = db
        .collection::<mongodb::bson::Document>(aux_collection_name)
        .find_one(filter_aux.clone())
        .await
        .unwrap()
        .unwrap();
    let matches = aux
        .get_document("aliases")
        .unwrap()
        .get_array("DECAM")
        .unwrap();
    assert_eq!(matches.len(), 1);
    assert_eq!(matches.get(0).unwrap().as_str().unwrap(), &decam_object_id);
}

#[tokio::test]
async fn test_enrichment_reads_the_light_curve_from_clickhouse() {
    let mut alert_worker = ztf_alert_worker().await;
    let (candid, object_id, _, _, bytes_content) =
        AlertRandomizer::new_randomized(Survey::Ztf).get().await;
    let status = alert_worker.process_alert(&bytes_content).await.unwrap();
    assert_eq!(status, ProcessAlertStatus::Added(candid));

    let db = get_test_db().await;
    let mut alerts: Vec<ZtfAlertForEnrichment> = fetch_alerts(
        &[candid],
        &add_decam_match(create_ztf_alert_pipeline(false)),
        &db.collection("ZTF_alerts"),
    )
    .await
    .unwrap();
    assert_eq!(alerts.len(), 1);
    assert!(alerts[0].prv_candidates.is_empty());

    let config = AppConfig::from_path(TEST_CONFIG_FILE).unwrap();
    let ch = ClickhouseClient::new(&config.clickhouse).unwrap();
    attach_photometry(&ch, &mut alerts).await.unwrap();
    let alert = &alerts[0];
    assert_eq!(alert.object_id, object_id);
    assert_eq!(alert.prv_candidates.len(), 8);
    assert_eq!(alert.prv_nondetections.len(), 3);
    assert_eq!(alert.fp_hists.len(), 10);
    assert!(alert.prv_candidates.windows(2).all(|w| w[0].jd <= w[1].jd));

    drop_alert_from_collections(candid, &Survey::Ztf)
        .await
        .unwrap();
}

#[tokio::test]
async fn test_enrich_ztf_alert() {
    let mut alert_worker = ztf_alert_worker().await;

    // we only randomize the candid and object_id here, since the ra/dec
    // are features of the models and would change the results
    let (candid, _, _, _, bytes_content) = AlertRandomizer::new(Survey::Ztf)
        .rand_candid()
        .rand_object_id()
        .get()
        .await;
    let status = alert_worker.process_alert(&bytes_content).await.unwrap();
    assert_eq!(status, ProcessAlertStatus::Added(candid));

    let mut enrichment_worker = ZtfEnrichmentWorker::new(TEST_CONFIG_FILE, None)
        .await
        .unwrap();
    let result = enrichment_worker.process_alerts(&[candid]).await;
    assert!(result.is_ok(), "Enrichment failed: {:?}", result.err());

    // the result should be a vec of String, for ZTF with the format
    // "programid,candid" which is what the filter worker expects
    let alerts_output = result.unwrap();
    assert_eq!(alerts_output.len(), 1);
    let alert = &alerts_output[0];
    assert_eq!(alert, &format!("1,{}", candid));

    // check that the alert was inserted in the DB, and ML scores added later
    let db = get_test_db().await;
    let alert_collection_name = "ZTF_alerts";
    let filter = doc! {"_id": candid};
    let alert = db
        .collection::<mongodb::bson::Document>(alert_collection_name)
        .find_one(filter.clone())
        .await
        .unwrap();
    assert!(alert.is_some());
    let alert = alert.unwrap();

    // this object is a variable star, so all scores except acai_v should be ~0.0
    // (we've also verified that the scores we get here were close to Kowalski's)
    let classifications = alert.get_document("classifications").unwrap();
    assert!(classifications.get_f64("acai_h").unwrap() < 0.01);
    assert!(classifications.get_f64("acai_n").unwrap() < 0.01);
    assert!(classifications.get_f64("acai_v").unwrap() > 0.99);
    assert!(classifications.get_f64("acai_o").unwrap() < 0.01);
    assert!(classifications.get_f64("acai_b").unwrap() < 0.01);
    let btsbot = classifications.get_f64("btsbot").unwrap();
    // Bounded as well as small: the model emits a logit, and a large negative
    // one satisfies "< 0.01" just as well as a probability does.
    assert!(
        (0.0..=1.0).contains(&btsbot),
        "btsbot {btsbot} is not a probability"
    );
    assert!(btsbot < 0.01);

    // the enrichment worker also adds "properties" to the alert
    let properties = alert.get_document("properties").unwrap();
    assert_eq!(properties.get_bool("rock").unwrap(), false);
    assert_eq!(properties.get_bool("star").unwrap(), true);
    assert_eq!(properties.get_bool("near_brightstar").unwrap(), true);
    assert_eq!(properties.get_bool("stationary").unwrap(), true);

    // Written for every enriched alert, with every key null when the light
    // curve cannot be fitted.
    let gp_fit = alert
        .get_document("gp_fit")
        .expect("gp_fit must be written");
    assert!(gp_fit.contains_key("reduced_chi2"));

    // only the first epoch of each band has a positive flux
    let photstats = properties.get_document("photstats").unwrap();
    for (band, peak_mag, peak_jd) in [
        ("g", 20.801506, 2460420.9637616),
        ("r", 17.040075, 2460423.9562384),
    ] {
        let stats = photstats.get_document(band).unwrap();
        assert!((stats.get_f64("peak_mag").unwrap() - peak_mag).abs() < 1e-5);
        assert!((stats.get_f64("peak_jd").unwrap() - peak_jd).abs() < 1e-6);
        assert_eq!(stats.get_i32("nb_data").unwrap(), 1);
        assert_eq!(stats.get("rising"), Some(&mongodb::bson::Bson::Null));
        assert_eq!(stats.get("fading"), Some(&mongodb::bson::Bson::Null));
    }
}

#[tokio::test]
async fn test_enrich_ztf_alert_missing_cutout() {
    let mut alert_worker = ztf_alert_worker().await;

    let (candid, _object_id, _ra, _dec, bytes_content) =
        AlertRandomizer::new_randomized(Survey::Ztf).get().await;
    let status = alert_worker.process_alert(&bytes_content).await.unwrap();
    assert_eq!(status, ProcessAlertStatus::Added(candid));

    // Delete the cutout from storage to simulate a missing cutout
    let cutout_storage = get_test_cutout_storage(&Survey::Ztf).await;
    cutout_storage.delete_cutouts(candid).await.unwrap();

    let mut enrichment_worker = ZtfEnrichmentWorker::new(TEST_CONFIG_FILE, None)
        .await
        .unwrap();
    let result = enrichment_worker.process_alerts(&[candid]).await;
    assert!(
        matches!(result, Err(EnrichmentWorkerError::MissingCutouts(c)) if c == candid),
        "Expected MissingCutouts({candid}), got: {:?}",
        result
    );

    drop_alert_from_collections(candid, &Survey::Ztf)
        .await
        .unwrap();
}

#[tokio::test]
async fn test_filter_reads_the_light_curve_from_clickhouse() {
    let mut alert_worker = ztf_alert_worker().await;
    let (candid, object_id, _, _, bytes_content) =
        AlertRandomizer::new_randomized(Survey::Ztf).get().await;
    let status = alert_worker.process_alert(&bytes_content).await.unwrap();
    assert_eq!(status, ProcessAlertStatus::Added(candid));

    let mut enrichment_worker = ZtfEnrichmentWorker::new(TEST_CONFIG_FILE, None)
        .await
        .unwrap();
    let enrichment_output = enrichment_worker.process_alerts(&[candid]).await.unwrap();

    // The filter needs prv_candidates, so it can only pass by reading ClickHouse.
    let db = get_test_db().await;
    db.collection::<Document>("ZTF_alerts_aux")
        .update_one(
            doc! { "_id": &object_id },
            doc! { "$unset": { "prv_candidates": "", "prv_nondetections": "", "fp_hists": "" } },
        )
        .await
        .unwrap();

    let filter_id = insert_test_filter(&Survey::Ztf, true).await.unwrap();
    let mut filter_worker = ZtfFilterWorker::new(TEST_CONFIG_FILE, Some(vec![filter_id.clone()]))
        .await
        .unwrap();
    let result = filter_worker.process_alerts(&enrichment_output).await;
    remove_test_filter(&filter_id, &Survey::Ztf).await.unwrap();

    let alerts_output = result.unwrap();
    assert_eq!(alerts_output.len(), 1);
    assert_eq!(alerts_output[0].candid, candid);
    assert_eq!(alerts_output[0].photometry.len(), 21);

    let staged = db
        .collection::<Document>("ZTF_filter_lightcurves")
        .count_documents(doc! { "_id": candid })
        .await
        .unwrap();
    assert_eq!(staged, 0, "staged light curves are cleared after the batch");

    drop_alert_from_collections(candid, &Survey::Ztf)
        .await
        .unwrap();
}

#[tokio::test]
async fn test_filter_ztf_alert() {
    let mut alert_worker = ztf_alert_worker().await;

    let (candid, object_id, _ra, _dec, bytes_content) =
        AlertRandomizer::new_randomized(Survey::Ztf).get().await;
    let status = alert_worker.process_alert(&bytes_content).await.unwrap();
    assert_eq!(status, ProcessAlertStatus::Added(candid));

    // then run the enrichment worker to get the classifications
    let mut enrichment_worker = ZtfEnrichmentWorker::new(TEST_CONFIG_FILE, None)
        .await
        .unwrap();
    let result = enrichment_worker.process_alerts(&[candid]).await;
    assert!(result.is_ok(), "Enrichment failed: {:?}", result.err());
    // the result should be a vec of String, for ZTF with the format
    // "programid,candid" which is what the filter worker expects
    let enrichment_output = result.unwrap();
    assert_eq!(enrichment_output.len(), 1);
    let candid_programid_str = &enrichment_output[0];
    assert_eq!(candid_programid_str, &format!("1,{}", candid));

    let filter_id = insert_test_filter(&Survey::Ztf, true).await.unwrap();

    let mut filter_worker = ZtfFilterWorker::new(TEST_CONFIG_FILE, Some(vec![filter_id.clone()]))
        .await
        .unwrap();
    let result = filter_worker
        .process_alerts(&[candid_programid_str.clone()])
        .await;

    remove_test_filter(&filter_id, &Survey::Ztf).await.unwrap();
    assert!(result.is_ok(), "Filter failed: {:?}", result.err());

    let alerts_output: Vec<_> = result.unwrap();
    assert_eq!(alerts_output.len(), 1);
    let alert = &alerts_output[0];
    assert_eq!(alert.candid, candid);
    assert_eq!(alert.object_id, object_id);
    assert_eq!(alert.photometry.len(), 21); // prv_candidates + prv_nondetections + fp_hists

    // let's validate that the photometry points were correctly parsed, and that the flux and flux_err values are consistent with the original values in the alert
    let fp_point = alert
        .photometry
        .iter()
        .find(|p| p.jd == 2460447.9202778 && p.origin == Origin::ForcedPhot)
        .unwrap();
    assert!(fp_point.flux.is_some());
    let flux = fp_point.flux.unwrap();
    assert!(flux < 0.0); // the first point is a negative detection, so the flux should be negative
    let flux_err = fp_point.flux_err;
    let band = &fp_point.band;
    assert_eq!(band, "ztfg");

    // we compute magpsf and magpsf_err from the flux values from the alert packet
    let magzpsci = 26.1352;
    let forcediffimflux = -11859.88;
    let forcediffimfluxunc = 25.300741;
    let (magpsf_forcediffimflux, magpsf_err) =
        flux2mag(-forcediffimflux, forcediffimfluxunc, magzpsci);

    // then we compute magpsf and magpsf_err from the flux and flux_err values
    // we compute in the alert worker (at a fixed ZP)
    let (magpsf, magpsf_err_from_flux) = flux2mag(-flux as f32, flux_err as f32, ZTF_ZP);

    // they should be consistent within a small tolerance
    assert!((magpsf_forcediffimflux - magpsf).abs() < 1e-5);
    assert!((magpsf_err - magpsf_err_from_flux).abs() < 1e-6);

    // let's do a similar validation for the first prv_candidates point, where the ZP is fixed at ZTF_ZP
    let alert_points = alert
        .photometry
        .iter()
        .filter(|p| p.origin == Origin::Alert && p.flux.is_some())
        .collect::<Vec<_>>();
    assert!(
        !alert_points.is_empty(),
        "No Alert photometry points with flux found"
    );
    let prv_candidate_point = alert
        .photometry
        .iter()
        .find(|p| p.jd == 2460423.9562384 && p.origin == Origin::Alert && p.flux.is_some())
        .unwrap();
    assert!(prv_candidate_point.flux.is_some());
    let flux = prv_candidate_point.flux.unwrap();
    let flux_err = prv_candidate_point.flux_err;
    let (magpsf_prv_candidate, magpsf_err_prv_candidate) =
        flux2mag(flux.abs() as f32, flux_err as f32, ZTF_ZP);
    assert!((magpsf_prv_candidate - 16.8002).abs() < 1e-4);
    assert!((magpsf_err_prv_candidate - 0.1788).abs() < 1e-4);

    let filter_passed = alert
        .filters
        .iter()
        .find(|f| f.filter_id == filter_id)
        .unwrap();
    assert_eq!(filter_passed.annotations, "{\"mag_now\":14.91}");

    let classifications = &alert.classifications;
    // the 5 ACAI scores, the BTSBot score, rb, drb, sgscore = 9 values in total
    assert_eq!(classifications.len(), 9);

    // verify the survey field is correct
    assert_eq!(alert.survey, Survey::Ztf);

    // verify cutouts are non-empty
    assert!(
        !alert.cutout_science.is_empty(),
        "cutout_science should not be empty"
    );
    assert!(
        !alert.cutout_template.is_empty(),
        "cutout_template should not be empty"
    );
    assert!(
        !alert.cutout_difference.is_empty(),
        "cutout_difference should not be empty"
    );

    // verify that we can convert the alert to avro bytes
    let schema = load_alert_schema().unwrap();
    let _ = alert_to_avro_bytes(&alert, &schema).unwrap();
}

#[tokio::test]
async fn test_filter_ztf_alert_skips_non_finite_photometry() {
    let mut alert_worker = ztf_alert_worker().await;
    let (candid, object_id, _ra, _dec, bytes_content) =
        AlertRandomizer::new_randomized(Survey::Ztf).get().await;
    alert_worker.process_alert(&bytes_content).await.unwrap();

    // A newer version of the first non-detection replaces it under `FINAL`, with
    // a limit so bright that its computed flux error overflows to infinity.
    let config = AppConfig::from_path(TEST_CONFIG_FILE).unwrap();
    let ch = ClickhouseClient::new(&config.clickhouse).unwrap();
    let table = ch.qualified("ztf_prv_nondetections");
    ch.query(
        &format!(
            "INSERT INTO {table} SELECT * REPLACE \
             (toFloat32(-1000) AS diffmaglim, _version + 1 AS _version) \
             FROM {table} FINAL WHERE objectId = {{oid:String}} ORDER BY jd LIMIT 1"
        ),
        &[("oid", object_id.as_str())],
    )
    .await
    .unwrap();

    let filter_id = insert_test_filter(&Survey::Ztf, true).await.unwrap();
    let mut filter_worker = ZtfFilterWorker::new(TEST_CONFIG_FILE, Some(vec![filter_id.clone()]))
        .await
        .unwrap();
    let result = filter_worker
        .process_alerts(&[format!("1,{}", candid)])
        .await;
    remove_test_filter(&filter_id, &Survey::Ztf).await.unwrap();
    drop_alert_from_collections(candid, &Survey::Ztf)
        .await
        .unwrap();

    let alerts_output = result.unwrap();
    assert_eq!(alerts_output.len(), 1);
    let photometry = &alerts_output[0].photometry;
    assert_eq!(photometry.len(), 20);
    assert!(photometry.iter().all(|p| p.flux_err.is_finite()));
}

#[tokio::test]
async fn test_filter_ztf_alert_with_lsst_match() {
    // Place the ZTF alert within the LSST observable dec range so cross-survey
    // matching is attempted.
    let ztf_alert_randomizer =
        AlertRandomizer::new_randomized(Survey::Ztf).dec(LSST_DEC_RANGE.1 - 10.0);

    let (candid, object_id, ra, dec, bytes_content) = ztf_alert_randomizer.clone().get().await;

    // Insert an LSST alert close enough to the ZTF alert to trigger an alias.
    let mut lsst_worker = lsst_alert_worker().await;
    let (_, lsst_object_id, _, _, lsst_bytes_content) =
        AlertRandomizer::new_randomized(Survey::Lsst)
            .ra(ra)
            .dec(dec + 0.9 * ZTF_LSST_XMATCH_RADIUS.to_degrees())
            .get()
            .await;
    lsst_worker
        .process_alert(&lsst_bytes_content)
        .await
        .unwrap();

    // Process the ZTF alert – it should pick up the LSST alias.
    let mut alert_worker = ztf_alert_worker().await;
    alert_worker.process_alert(&bytes_content).await.unwrap();

    // Enrich the ZTF alert to satisfy the filter's prv_candidates requirement.
    let mut enrichment_worker = ZtfEnrichmentWorker::new(TEST_CONFIG_FILE, None)
        .await
        .unwrap();
    let enrichment_output = enrichment_worker.process_alerts(&[candid]).await.unwrap();
    assert_eq!(enrichment_output.len(), 1);
    let candid_programid_str = &enrichment_output[0];

    let filter_id = insert_test_filter(&Survey::Ztf, true).await.unwrap();
    let mut filter_worker = ZtfFilterWorker::new(TEST_CONFIG_FILE, Some(vec![filter_id.clone()]))
        .await
        .unwrap();
    let result = filter_worker
        .process_alerts(&[candid_programid_str.clone()])
        .await;

    remove_test_filter(&filter_id, &Survey::Ztf).await.unwrap();
    assert!(result.is_ok(), "Filter failed: {:?}", result.err());

    let alerts_output: Vec<_> = result.unwrap();
    assert_eq!(alerts_output.len(), 1);
    let alert = &alerts_output[0];
    assert_eq!(alert.candid, candid);
    assert_eq!(alert.object_id, object_id);

    // The LSST survey match must be populated.
    let lsst_match = alert
        .survey_matches
        .lsst
        .as_ref()
        .expect("survey_matches.lsst should be Some when an LSST alias exists");
    assert_eq!(lsst_match.object_id, lsst_object_id);
    // LSST test data has 1 prv_candidate and 0 fp_hists → 1 photometry point.
    assert_eq!(lsst_match.photometry.len(), 1);

    // verify the survey field is correct
    assert_eq!(alert.survey, Survey::Ztf);

    // verify cutouts are non-empty
    assert!(
        !alert.cutout_science.is_empty(),
        "cutout_science should not be empty"
    );
    assert!(
        !alert.cutout_template.is_empty(),
        "cutout_template should not be empty"
    );
    assert!(
        !alert.cutout_difference.is_empty(),
        "cutout_difference should not be empty"
    );

    // verify the alert serialises cleanly to Avro
    let schema = load_alert_schema().unwrap();
    let _ = alert_to_avro_bytes(&alert, &schema).unwrap();
}
