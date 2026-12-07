use std::collections::HashMap;

use boom::{
    conf::{get_test_db, AppConfig},
    filter::build_filter_pipeline,
    utils::{enums::Survey, spatial::xmatch, testing::TEST_CONFIG_FILE},
};
use futures::TryStreamExt;
use mongodb::{
    bson::{doc, Document},
    IndexModel,
};
use uuid::Uuid;

const CATALOG: &str = "Archival_Spectrum_Objects";
const OVERLAY: &str = include_str!("../docs/examples/archival-spectrum-crossmatch.yaml");
const FILTER: &str = include_str!("../docs/examples/archival-spectrum-filter.json");

#[tokio::test]
async fn archival_coverage_filter_matches_ztf_and_lsst() {
    let cfg: AppConfig = config::Config::builder()
        .add_source(config::File::with_name(TEST_CONFIG_FILE))
        .add_source(config::File::from_str(OVERLAY, config::FileFormat::Yaml))
        .build()
        .unwrap()
        .try_deserialize()
        .unwrap();
    let user_pipeline = serde_json::from_str(FILTER).unwrap();
    let db = get_test_db().await;
    let catalog = db.collection::<Document>(CATALOG);
    catalog
        .create_index(
            IndexModel::builder()
                .keys(doc! { "coordinates.radec_geojson": "2dsphere" })
                .build(),
        )
        .await
        .unwrap();

    let prefix = Uuid::new_v4().to_string();
    let targets = [
        (format!("{prefix}-covered"), 10.0, 2_i64),
        (format!("{prefix}-waiting"), 20.0, 0_i64),
        (format!("{prefix}-neighbor"), 20.0 + 0.5 / 3600.0, 1_i64),
    ];
    catalog
        .insert_many(targets.iter().map(|(id, ra, count)| {
            doc! {
                "_id": id,
                "ra": *ra,
                "dec": 0.0,
                "spectrum_records": *count,
                "independent_visits": *count,
                "coordinates": {
                    "radec_geojson": { "type": "Point", "coordinates": [*ra - 180.0, 0.0] }
                }
            }
        }))
        .await
        .unwrap();

    let positions = [
        (format!("{prefix}-alert-covered"), 10.0),
        (format!("{prefix}-alert-waiting"), 20.0),
        (format!("{prefix}-alert-unmatched"), 30.0),
    ];
    let ids: Vec<_> = positions.iter().map(|(id, _)| id.clone()).collect();

    for survey in [Survey::Ztf, Survey::Lsst] {
        let alert_collection = db.collection::<Document>(&format!("{survey}_alerts"));
        let aux_collection = db.collection::<Document>(&format!("{survey}_alerts_aux"));
        let crossmatch_config = cfg.crossmatch[&survey]
            .iter()
            .find(|entry| entry.catalog == CATALOG)
            .unwrap();
        let candids: Vec<_> = (0..positions.len())
            .map(|_| Uuid::new_v4().as_u128() as i64)
            .collect();

        for ((id, ra), candid) in positions.iter().zip(&candids) {
            let matches = xmatch(
                *ra,
                0.0,
                id,
                &survey,
                std::slice::from_ref(crossmatch_config),
                &db,
            )
            .await
            .unwrap();
            aux_collection
                .insert_one(doc! { "_id": id, "cross_matches": mongodb::bson::to_document(&matches).unwrap() })
                .await
                .unwrap();
            alert_collection
                .insert_one(
                    doc! { "_id": *candid, "objectId": id, "candidate": { "programid": 1 } },
                )
                .await
                .unwrap();
        }

        let permissions = HashMap::from([(Survey::Ztf, vec![1])]);
        let mut built = build_filter_pipeline(&user_pipeline, &permissions, &survey)
            .await
            .unwrap();
        built[0].insert("$match", doc! { "_id": { "$in": &candids } });
        let results: Vec<Document> = alert_collection
            .aggregate(built)
            .await
            .unwrap()
            .try_collect()
            .await
            .unwrap();
        alert_collection
            .delete_many(doc! { "_id": { "$in": &candids } })
            .await
            .unwrap();
        aux_collection
            .delete_many(doc! { "_id": { "$in": &ids } })
            .await
            .unwrap();

        assert_eq!(results.len(), 1, "{survey}");
        assert_eq!(results[0].get_str("objectId").unwrap(), ids[0]);
        assert!(results[0]
            .get_document("annotations")
            .unwrap()
            .get_bool("has_archival_spectrum")
            .unwrap());
    }
    let target_ids: Vec<_> = targets.into_iter().map(|(id, _, _)| id).collect();
    catalog
        .delete_many(doc! { "_id": { "$in": target_ids } })
        .await
        .unwrap();
}
