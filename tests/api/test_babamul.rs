#[cfg(test)]
mod tests {
    use actix_web::http::StatusCode;
    use actix_web::middleware::from_fn;
    use actix_web::{test, web, App};
    use base64::prelude::*;
    use boom::alert::{AlertWorker, ProcessAlertStatus};
    use boom::api::auth::{babamul_auth_middleware, get_test_auth, hash_token};
    use boom::api::db::get_test_db_api;
    use boom::api::email::EmailService;
    use boom::api::routes;
    use boom::api::routes::babamul::{create_babamul_jwt, BabamulUser};
    use boom::api::test_utils::{read_json_response, read_str_response};
    use boom::conf::{load_dotenv, AppConfig};
    use boom::enrichment::{EnrichmentWorker, LsstEnrichmentWorker, ZtfEnrichmentWorker};
    use boom::utils::cutouts::{AlertCutout, CutoutStorage};
    use boom::utils::enums::Survey;
    use boom::utils::moc::{parse_3d_skymap, LIGO3dskymap};
    use boom::utils::testing::{
        drop_alert_from_collections, lsst_alert_worker, ztf_alert_worker, AlertRandomizer,
        TEST_CONFIG_FILE,
    };
    use boom::utils::tracks::{commit_upsert, plan_upsert, TRACKS_COLLECTION};
    use mongodb::bson::doc;
    use mongodb::Database;
    use std::collections::HashMap;

    /// Serializes the tests that demote an admin.
    ///
    /// Demotions are serialized in the API by a lock document, deliberately:
    /// "at least one admin remains" spans documents, so counting and then
    /// writing is only sound while nothing else is doing the same. That lock is
    /// deployment-wide, and this suite shares one database -- so a test that
    /// holds it on purpose would make a concurrent demotion elsewhere fail with
    /// the 409 it is designed to give.
    static DEMOTION_LOCK: std::sync::LazyLock<tokio::sync::Mutex<()>> =
        std::sync::LazyLock::new(|| tokio::sync::Mutex::new(()));

    struct TestUser {
        pub user: BabamulUser,
        pub token: String,
        database: Database,
    }

    impl TestUser {
        async fn create(
            database: &Database,
            auth_app_data: &boom::api::auth::AuthProvider,
        ) -> Self {
            let id = uuid::Uuid::new_v4().to_string();
            let test_email = format!("test+{}@babamul.example.com", id);
            let test_user = BabamulUser {
                id: id.clone(),
                username: "testuser".to_string(),
                email: test_email.clone(),
                password_hash: "hash".to_string(),
                activation_code: None,
                is_activated: true,
                created_at: 0,
                kafka_credentials: vec![],
                tokens: vec![],
                password_reset_token_hash: None,
                password_reset_token_expires_at: None,
                password_last_changed_at: None,
                identities: vec![],
                orcid_id: None,
                name: None,
                is_admin: false,
                acls: vec![],
            };

            let babamul_users_collection: mongodb::Collection<BabamulUser> =
                database.collection("babamul_users");
            babamul_users_collection
                .insert_one(&test_user)
                .await
                .expect("Failed to insert test user");

            let (token, _) = create_babamul_jwt(auth_app_data, &test_user.id)
                .await
                .expect("Failed to create JWT");

            Self {
                user: test_user,
                token,
                database: database.clone(),
            }
        }
    }

    impl Drop for TestUser {
        fn drop(&mut self) {
            let database = self.database.clone();
            let user_id = self.user.id.clone();

            tokio::spawn(async move {
                let babamul_users_collection: mongodb::Collection<BabamulUser> =
                    database.collection("babamul_users");
                babamul_users_collection
                    .delete_one(doc! { "_id": &user_id })
                    .await
                    .ok();
            });
        }
    }

    /// Gives a ZTF aux object one detection per program, which is all that
    /// Babamul's visible-object check reads.
    async fn set_ztf_programids(database: &Database, object_id: &str, programids: &[i32]) {
        let prv_candidates: Vec<_> = programids
            .iter()
            .map(|p| doc! { "programid": *p })
            .collect();
        database
            .collection::<mongodb::bson::Document>("ZTF_alerts_aux")
            .update_one(
                doc! { "_id": object_id },
                doc! { "$set": { "prv_candidates": prv_candidates } },
            )
            .await
            .expect("Failed to set ZTF detections");
    }

    #[actix_rt::test]
    async fn test_babamul_signup() {
        load_dotenv();
        let config = AppConfig::from_test_config().unwrap();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(config.clone()))
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .app_data(web::Data::new(EmailService::new()))
                    .service(routes::babamul::post_babamul_signup),
            ),
        )
        .await;

        let id = uuid::Uuid::new_v4().to_string();
        let test_email = format!("test+{}@babamul.example.com", id);

        let req = test::TestRequest::post()
            .uri("/babamul/signup")
            .set_json(serde_json::json!({
                "email": test_email,
                "name": "Test User"
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Signup should succeed with valid email (error: {})",
            read_str_response(resp).await
        );

        let body = read_json_response(resp).await;
        assert!(
            body["message"].is_string(),
            "Response should contain message"
        );
        assert!(
            body["activation_required"].as_bool().unwrap(),
            "Activation should be required"
        );

        assert!(
            body["password"].is_null() || !body.get("password").is_some(),
            "Password should not be returned before activation"
        );

        let babamul_users_collection: mongodb::Collection<BabamulUser> =
            database.collection("babamul_users");
        let user = babamul_users_collection
            .find_one(doc! { "email": &test_email })
            .await
            .unwrap();
        assert!(user.is_some(), "User should be created in database");

        let user = user.unwrap();
        assert_eq!(user.email, test_email);
        assert!(!user.is_activated, "User should not be activated yet");
        assert!(
            user.activation_code.is_some(),
            "Activation code should be set"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/signup")
            .set_json(serde_json::json!({
                "email": test_email,
                "name": "Test User"
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Re-signup should succeed for unactivated account (error: {})",
            read_str_response(resp).await
        );

        let body = read_json_response(resp).await;
        assert!(
            body["message"].is_string(),
            "Response should contain message"
        );
        assert!(
            body["activation_required"].as_bool().unwrap(),
            "Activation should be required"
        );

        let user_after = babamul_users_collection
            .find_one(doc! { "email": &test_email })
            .await
            .unwrap()
            .unwrap();
        assert_ne!(
            user.activation_code, user_after.activation_code,
            "A new activation code should be generated on re-signup"
        );

        babamul_users_collection
            .delete_one(doc! { "email": &test_email })
            .await
            .unwrap();
    }

    /// Needs the Kafka CLI tools (`brew install kafka`) and a reachable broker.
    #[actix_rt::test]
    async fn test_babamul_activate() {
        load_dotenv();
        let config = AppConfig::from_test_config().unwrap();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(config.clone()))
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .app_data(web::Data::new(EmailService::new()))
                    .service(routes::babamul::post_babamul_signup)
                    .service(routes::babamul::post_babamul_activate)
                    .service(routes::babamul::post_babamul_auth),
            ),
        )
        .await;

        let id = uuid::Uuid::new_v4().to_string();
        let test_email = format!("test+{}@babamul.example.com", id);

        let req = test::TestRequest::post()
            .uri("/babamul/signup")
            .set_json(serde_json::json!({
                "email": test_email,
                "name": "Test User"
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let babamul_users_collection: mongodb::Collection<BabamulUser> =
            database.collection("babamul_users");
        let user = babamul_users_collection
            .find_one(doc! { "email": &test_email })
            .await
            .unwrap()
            .unwrap();
        let activation_code = user.activation_code.clone().unwrap();

        let req = test::TestRequest::post()
            .uri("/babamul/activate")
            .set_json(serde_json::json!({
                "email": test_email,
                "activation_code": "wrong-code"
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Wrong activation code should be rejected"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/activate")
            .set_json(serde_json::json!({
                "email": test_email,
                "activation_code": activation_code
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK, "Activation should succeed");

        let body = read_json_response(resp).await;
        assert!(body["activated"].as_bool().unwrap());
        assert!(
            body["password"].is_string(),
            "Password should be returned on activation"
        );

        let password = body["password"].as_str().unwrap();
        assert_eq!(password.len(), 32, "Password should be 32 characters");

        let user_password = password.to_string();

        let user = babamul_users_collection
            .find_one(doc! { "email": &test_email })
            .await
            .unwrap()
            .unwrap();
        assert!(user.is_activated, "User should be activated");
        assert!(
            user.activation_code.is_none(),
            "Activation code should be cleared"
        );

        assert!(
            !user.password_hash.is_empty(),
            "Password hash should be stored"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/auth")
            .set_form(serde_json::json!({
                "email": test_email,
                "password": user_password
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Authentication should succeed (error: {})",
            read_str_response(resp).await
        );

        let auth_body = read_json_response(resp).await;
        assert!(
            auth_body["access_token"].is_string(),
            "Should return access token"
        );
        assert_eq!(auth_body["token_type"].as_str().unwrap(), "Bearer");

        let req = test::TestRequest::post()
            .uri("/babamul/activate")
            .set_json(serde_json::json!({
                "email": test_email,
                "activation_code": activation_code
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json_response(resp).await;
        assert!(body["message"]
            .as_str()
            .unwrap()
            .contains("already activated"));
        assert!(
            body["password"].is_null(),
            "Password should not be returned for already-activated account"
        );

        babamul_users_collection
            .delete_one(doc! { "email": &test_email })
            .await
            .unwrap();
    }

    /// `registration_enabled = false` must hold against a direct POST, not just a hidden link.
    #[actix_rt::test]
    async fn test_babamul_signup_honors_registration_enabled() {
        load_dotenv();
        let mut config = AppConfig::from_test_config().unwrap();
        config.babamul.registration_enabled = false;
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(config.clone()))
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .app_data(web::Data::new(EmailService::new()))
                    .service(routes::babamul::post_babamul_signup),
            ),
        )
        .await;

        let email = format!("test+{}@babamul.example.com", uuid::Uuid::new_v4());
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/signup")
                .set_json(serde_json::json!({ "email": &email, "name": "Test User" }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);

        let users: mongodb::Collection<BabamulUser> = database.collection("babamul_users");
        assert_eq!(
            users
                .count_documents(doc! { "email": &email })
                .await
                .unwrap(),
            0,
            "the refused signup must not have created anything"
        );
    }

    #[actix_rt::test]
    async fn test_babamul_signup_invalid_email() {
        load_dotenv();
        let config = AppConfig::from_test_config().unwrap();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(config.clone()))
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .app_data(web::Data::new(EmailService::new()))
                    .service(routes::babamul::post_babamul_signup),
            ),
        )
        .await;

        for invalid_email in &["invalid", "no-at-sign", "@nodomain", ""] {
            let req = test::TestRequest::post()
                .uri("/babamul/signup")
                .set_json(serde_json::json!({
                    "email": invalid_email,
                    "name": "Test User"
                }))
                .to_request();

            let resp = test::call_service(&app, req).await;
            assert_eq!(
                resp.status(),
                StatusCode::BAD_REQUEST,
                "Invalid email '{}' should be rejected",
                invalid_email
            );
        }
    }

    #[actix_rt::test]
    async fn test_get_babamul_schema() {
        load_dotenv();
        let babamul_schemas = boom::api::routes::babamul::surveys::BabamulAvroSchemas::new();

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(babamul_schemas))
                    .service(routes::babamul::surveys::get_babamul_schema),
            ),
        )
        .await;

        let req = test::TestRequest::get()
            .uri("/babamul/surveys/ztf/schemas")
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should successfully retrieve ZTF schema"
        );

        let body = read_json_response(resp).await;
        assert!(body.is_object(), "Schema should be a JSON object");
        assert!(
            body.get("name").is_some(),
            "Schema should contain a 'name' field"
        );

        let req = test::TestRequest::get()
            .uri("/babamul/surveys/lsst/schemas")
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should successfully retrieve LSST schema"
        );

        let body = read_json_response(resp).await;
        assert!(body.is_object(), "Schema should be a JSON object");
        assert!(
            body.get("name").is_some(),
            "Schema should contain a 'name' field"
        );

        let req = test::TestRequest::get()
            .uri("/babamul/surveys/invalid_survey/schemas")
            .to_request();

        let resp = test::call_service(&app, req).await;
        // Invalid survey routes don't match the handler pattern, so they get 404
        assert!(
            resp.status() == StatusCode::NOT_FOUND || resp.status() == StatusCode::BAD_REQUEST,
            "Should reject invalid survey"
        );
    }

    #[actix_rt::test]
    async fn test_get_alert_cutouts() {
        load_dotenv();
        let config = AppConfig::from_test_config().unwrap();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let test_user = TestUser::create(&database, &auth_app_data).await;

        let ztf_cutouts_storage = config
            .build_cutout_storage(&Survey::Ztf)
            .await
            .expect("Failed to build ZTF cutout storage");
        let test_candid = uuid::Uuid::new_v4().as_u128() as i64;
        let private_candid = test_candid.wrapping_add(1);

        for candid in [test_candid, private_candid] {
            ztf_cutouts_storage
                .insert_cutouts(AlertCutout {
                    candid,
                    cutout_science: vec![1, 2, 3],
                    cutout_template: vec![4, 5, 6],
                    cutout_difference: vec![7, 8, 9],
                })
                .await
                .expect("Failed to store test cutout");
        }

        let mut cutout_storage_map: HashMap<Survey, CutoutStorage> = HashMap::new();
        cutout_storage_map.insert(Survey::Ztf, ztf_cutouts_storage);

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(config.clone()))
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .app_data(web::Data::new(cutout_storage_map))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::surveys::get_cutouts),
            ),
        )
        .await;

        let get = |candid: i64| {
            test::TestRequest::get()
                .uri(&format!("/babamul/surveys/ztf/cutouts?candid={}", candid))
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .to_request()
        };

        let resp = test::call_service(&app, get(test_candid)).await;
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "Cutouts without an alert should not be served"
        );

        let alerts =
            database.collection::<mongodb::bson::Document>(&format!("{}_alerts", Survey::Ztf));
        alerts
            .insert_many([
                doc! { "_id": test_candid, "candidate": { "programid": 1, "jd": 2460000.5 } },
                doc! { "_id": private_candid, "candidate": { "programid": 2, "jd": 2460000.5 } },
            ])
            .await
            .expect("Failed to insert test alerts");

        let resp = test::call_service(&app, get(private_candid)).await;
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "A private alert's cutouts should not be served"
        );

        let resp = test::call_service(&app, get(test_candid)).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should successfully retrieve cutouts: {}",
            read_str_response(resp).await
        );

        let body = read_json_response(resp).await;
        assert_eq!(
            body["data"]["candid"].as_i64().unwrap(),
            test_candid,
            "Response should contain correct candid"
        );
        assert!(
            body["data"]["cutoutScience"].is_string(),
            "Cutout should be base64 encoded string"
        );

        let storage = config
            .build_cutout_storage(&Survey::Ztf)
            .await
            .expect("Failed to build ZTF cutout storage for cleanup");
        for candid in [test_candid, private_candid] {
            storage
                .delete_cutouts(candid)
                .await
                .expect("Failed to delete test cutout");
        }
        alerts
            .delete_many(doc! { "_id": { "$in": [test_candid, private_candid] } })
            .await
            .expect("Failed to delete test alerts");

        let req = test::TestRequest::get()
            .uri("/babamul/surveys/ztf/cutouts?candid=8888888888")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "Should return 404 for non-existent candid"
        );

        let req = test::TestRequest::get()
            .uri(&format!(
                "/babamul/surveys/winter/cutouts?candid={}",
                test_candid
            ))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Should reject surveys other than ZTF and LSST"
        );
    }

    #[actix_rt::test]
    async fn test_get_batch_cutouts_serves_only_public_ztf_alerts() {
        load_dotenv();
        let config = AppConfig::from_test_config().unwrap();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let test_user = TestUser::create(&database, &auth_app_data).await;

        let base = (uuid::Uuid::new_v4().as_u128() as i64).abs() / 16;
        // Public alert, private alert, and cutouts with no alert at all.
        let (public, private, orphan) = (base, base + 1, base + 2);
        let alerts =
            database.collection::<mongodb::bson::Document>(&format!("{}_alerts", Survey::Ztf));
        alerts
            .insert_many([
                doc! { "_id": public, "candidate": { "programid": 1, "jd": 2460000.5 } },
                doc! { "_id": private, "candidate": { "programid": 2, "jd": 2460001.5 } },
            ])
            .await
            .expect("Failed to insert test alerts");
        let storage = config
            .build_cutout_storage(&Survey::Ztf)
            .await
            .expect("Failed to build ZTF cutout storage");
        for candid in [public, private, orphan] {
            storage
                .insert_cutouts(AlertCutout {
                    candid,
                    cutout_science: vec![1, 2, 3],
                    cutout_template: vec![4, 5, 6],
                    cutout_difference: vec![7, 8, 9],
                })
                .await
                .expect("Failed to store test cutout");
        }

        let mut cutout_storage_map: HashMap<Survey, CutoutStorage> = HashMap::new();
        cutout_storage_map.insert(Survey::Ztf, storage);
        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .app_data(web::Data::new(cutout_storage_map))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::surveys::get_batch_cutouts),
            ),
        )
        .await;

        let req = test::TestRequest::post()
            .uri("/babamul/surveys/ztf/cutouts")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({ "candids": [private, public, orphan] }))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "{}",
            read_str_response(resp).await
        );
        let body = read_json_response(resp).await;
        let served: Vec<i64> = body["data"]["cutouts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["candid"].as_i64().unwrap())
            .collect();
        assert_eq!(served, vec![public], "only the public alert is served");
        assert_eq!(body["data"]["cutouts"][0]["jd"], 2460000.5);
        assert_eq!(
            body["data"]["missing"],
            serde_json::json!([private, orphan]),
            "private and unknown candids are indistinguishable from missing ones"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/surveys/ztf/cutouts")
            .set_json(serde_json::json!({ "candids": [public] }))
            .to_request();
        // The middleware rejects with an `Err`, not a response, hence `try_call_service`.
        let resp = test::try_call_service(&app, req).await;
        assert_eq!(
            resp.err().unwrap().as_response_error().status_code(),
            StatusCode::UNAUTHORIZED
        );

        alerts
            .delete_many(doc! { "_id": { "$in": [public, private] } })
            .await
            .unwrap();
        let storage = config.build_cutout_storage(&Survey::Ztf).await.unwrap();
        for candid in [public, private, orphan] {
            storage.delete_cutouts(candid).await.unwrap();
        }
    }

    #[actix_rt::test]
    async fn test_get_lsst_alerts() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let test_user = TestUser::create(&database, &auth_app_data).await;

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::surveys::get_alerts),
            ),
        )
        .await;

        let mut alert_worker = lsst_alert_worker().await;
        let (candid, object_id, _, _, bytes_content) =
            AlertRandomizer::new_randomized(Survey::Lsst)
                .ra(180.0)
                .dec(0.0)
                .get()
                .await;
        let status = alert_worker.process_alert(&bytes_content).await.unwrap();
        assert_eq!(status, ProcessAlertStatus::Added(candid));
        let mut enrichment_worker = LsstEnrichmentWorker::new(TEST_CONFIG_FILE, None)
            .await
            .unwrap();
        let result = enrichment_worker.process_alerts(&[candid]).await;
        assert!(result.is_ok(), "Enrichment failed: {:?}", result.err());
        let req = test::TestRequest::get()
            .uri("/babamul/surveys/lsst/alerts?ra=180.0&dec=0.0&radius_arcsec=60&min_magpsf=11&max_magpsf=26")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should successfully retrieve alerts (error: {})",
            read_str_response(resp).await
        );
        let body = read_json_response(resp).await;
        let alerts = body["data"].as_array().unwrap();
        assert!(
            !alerts.is_empty(),
            "Response should contain at least one alert"
        );
        assert!(
            alerts
                .iter()
                .any(|alert| alert["objectId"].as_str().unwrap() == object_id
                    && alert["candid"].as_i64().unwrap() == candid),
            "Response should contain the inserted alert"
        );

        drop_alert_from_collections(candid, &Survey::Lsst)
            .await
            .unwrap();
    }

    #[actix_rt::test]
    async fn test_get_ztf_alerts() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let test_user = TestUser::create(&database, &auth_app_data).await;

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::surveys::get_alerts),
            ),
        )
        .await;

        let mut alert_worker = ztf_alert_worker().await;
        let (candid, object_id, _, _, bytes_content) = AlertRandomizer::new_randomized(Survey::Ztf)
            .ra(180.0)
            .dec(0.0)
            .get()
            .await;
        let status = alert_worker.process_alert(&bytes_content).await.unwrap();
        assert_eq!(status, ProcessAlertStatus::Added(candid));
        let mut enrichment_worker = ZtfEnrichmentWorker::new(TEST_CONFIG_FILE, None)
            .await
            .unwrap();
        let result = enrichment_worker.process_alerts(&[candid]).await;
        assert!(result.is_ok(), "Enrichment failed: {:?}", result.err());
        let req = test::TestRequest::get()
            .uri("/babamul/surveys/ztf/alerts?ra=180.0&dec=0.0&radius_arcsec=60&min_magpsf=11&max_magpsf=26")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should successfully retrieve alerts (error: {})",
            read_str_response(resp).await
        );
        let body = read_json_response(resp).await;
        let alerts = body["data"].as_array().unwrap();
        assert!(
            !alerts.is_empty(),
            "Response should contain at least one alert"
        );
        assert!(
            alerts
                .iter()
                .any(|alert| alert["objectId"].as_str().unwrap() == object_id
                    && alert["candid"].as_i64().unwrap() == candid),
            "Response should contain the inserted alert"
        );

        drop_alert_from_collections(candid, &Survey::Ztf)
            .await
            .unwrap();
    }

    #[actix_rt::test]
    async fn test_get_lsst_object() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let test_user = TestUser::create(&database, &auth_app_data).await;

        let mut alert_worker = lsst_alert_worker().await;
        let (candid, object_id, _, _, bytes_content) =
            AlertRandomizer::new_randomized(Survey::Lsst).get().await;
        let status = alert_worker.process_alert(&bytes_content).await.unwrap();
        assert_eq!(status, ProcessAlertStatus::Added(candid));
        let mut enrichment_worker = LsstEnrichmentWorker::new(TEST_CONFIG_FILE, None)
            .await
            .unwrap();
        let result = enrichment_worker.process_alerts(&[candid]).await;
        assert!(result.is_ok(), "Enrichment failed: {:?}", result.err());

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::surveys::get_object),
            ),
        )
        .await;

        let req = test::TestRequest::get()
            .uri(&format!("/babamul/surveys/lsst/objects/{}", object_id))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should successfully retrieve object (error: {})",
            read_str_response(resp).await
        );

        let body = read_json_response(resp).await;
        assert_eq!(
            body["data"]["objectId"].as_str().unwrap(),
            &object_id,
            "Response should contain correct objectId"
        );
        assert!(
            body["data"]["candidate"].is_object(),
            "Response should contain candidate"
        );

        drop_alert_from_collections(candid, &Survey::Lsst)
            .await
            .unwrap();

        let req = test::TestRequest::get()
            .uri("/babamul/surveys/lsst/objects/nonexistent_object")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "Should return 404 for non-existent object"
        );
    }

    #[actix_rt::test]
    async fn test_get_ztf_object() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let test_user = TestUser::create(&database, &auth_app_data).await;

        let mut alert_worker = ztf_alert_worker().await;
        let (candid, object_id, _, _, bytes_content) =
            AlertRandomizer::new_randomized(Survey::Ztf).get().await;
        let status = alert_worker.process_alert(&bytes_content).await.unwrap();
        assert_eq!(status, ProcessAlertStatus::Added(candid));
        let mut enrichment_worker = ZtfEnrichmentWorker::new(TEST_CONFIG_FILE, None)
            .await
            .unwrap();
        let result = enrichment_worker.process_alerts(&[candid]).await;
        assert!(result.is_ok(), "Enrichment failed: {:?}", result.err());

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::surveys::get_object),
            ),
        )
        .await;

        let req = test::TestRequest::get()
            .uri(&format!("/babamul/surveys/ztf/objects/{}", object_id))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should successfully retrieve object (error: {})",
            read_str_response(resp).await
        );

        let body = read_json_response(resp).await;
        assert_eq!(
            body["data"]["objectId"].as_str().unwrap(),
            &object_id,
            "Response should contain correct objectId"
        );
        assert!(
            body["data"]["candidate"].is_object(),
            "Response should contain candidate"
        );

        drop_alert_from_collections(candid, &Survey::Ztf)
            .await
            .unwrap();

        let req = test::TestRequest::get()
            .uri("/babamul/surveys/ztf/objects/nonexistent_object")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "Should return 404 for non-existent object"
        );
    }

    #[actix_rt::test]
    async fn test_get_objects_validation() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let test_user = TestUser::create(&database, &auth_app_data).await;

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::surveys::get_objects),
            ),
        )
        .await;

        for value in ["Z", "ZT", "ZTF", "ZTF20a", "20a"] {
            let req = test::TestRequest::get()
                .uri(&format!("/babamul/objects?object_id={}", value))
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .to_request();

            let resp = test::call_service(&app, req).await;
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "Should accept valid object_id pattern '{}'",
                value
            );
        }

        for value in ["Z2", "ZTF231", "ZTF2a", "ZTF20aaaaaaaa"] {
            let req = test::TestRequest::get()
                .uri(&format!("/babamul/objects?object_id={}", value))
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .to_request();

            let resp = test::call_service(&app, req).await;
            assert_eq!(
                resp.status(),
                StatusCode::BAD_REQUEST,
                "Should reject invalid object_id pattern '{}'",
                value
            );
        }

        for value in ["L", "LS", "LSS", "LSST", "LSST1", "1", "LSST123", "123"] {
            let req = test::TestRequest::get()
                .uri(&format!("/babamul/objects?object_id={}", value))
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .to_request();
            let resp = test::call_service(&app, req).await;
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "Should accept valid object_id pattern '{}'",
                value
            );
        }

        for value in ["L2", "LSSTA", "1a", "ROMANA", "ROMAN-1a"] {
            let req = test::TestRequest::get()
                .uri(&format!("/babamul/objects?object_id={}", value))
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .to_request();
            let resp = test::call_service(&app, req).await;
            assert_eq!(
                resp.status(),
                StatusCode::BAD_REQUEST,
                "Should reject invalid object_id pattern '{}'",
                value
            );
        }

        for value in ["R", "ROMAN", "ROMAN-", "ROMAN-123", "roman123"] {
            let req = test::TestRequest::get()
                .uri(&format!("/babamul/objects?object_id={}", value))
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .to_request();
            let resp = test::call_service(&app, req).await;
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "Should accept valid object_id pattern '{}'",
                value
            );
        }

        for value in ["C", "T2025", "C202510011234567p123456", "D", "DECAM-123"] {
            let req = test::TestRequest::get()
                .uri(&format!("/babamul/objects?object_id={}", value))
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .to_request();
            let resp = test::call_service(&app, req).await;
            assert_eq!(
                resp.status(),
                StatusCode::FORBIDDEN,
                "Should refuse DECam object_id '{}' without DECam access",
                value
            );
        }
    }

    #[actix_rt::test]
    async fn test_get_objects_cone_search() {
        use boom::utils::spatial::Coordinates;

        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let test_user = TestUser::create(&database, &auth_app_data).await;

        let unique_suffix = uuid::Uuid::new_v4().to_string()[..8].to_string();

        use rand::RngExt;
        let mut rng = rand::rng();
        // Random position away from poles so arcsec offsets are well-behaved
        let ztf_ra: f64 = rng.random_range(10.0..350.0);
        let ztf_dec: f64 = rng.random_range(-70.0..70.0);
        // LSST object ~3 arcsec away in both axes
        let offset_arcsec = 3.0_f64 / 3600.0;
        let lsst_ra = ztf_ra + offset_arcsec;
        let lsst_dec = ztf_dec + offset_arcsec;

        // $nearSphere needs the 2dsphere index, whatever order the suite runs in.
        boom::utils::db::initialize_survey_indexes(&Survey::Ztf, &database)
            .await
            .expect("Failed to initialize ZTF indexes");
        boom::utils::db::initialize_survey_indexes(&Survey::Lsst, &database)
            .await
            .expect("Failed to initialize LSST indexes");

        let ztf_aux: mongodb::Collection<boom::alert::ZtfObject> =
            database.collection("ZTF_alerts_aux");
        let lsst_aux: mongodb::Collection<boom::alert::LsstObject> =
            database.collection("LSST_alerts_aux");

        // Real-format IDs, so the object_id search can find them.
        let random_ztf_id = || {
            let letters: String = uuid::Uuid::new_v4().as_bytes()[..7]
                .iter()
                .map(|b| (b'a' + b % 26) as char)
                .collect();
            format!("ZTF98{}", letters)
        };
        let ztf_id = random_ztf_id();
        let private_ztf_id = random_ztf_id();
        let lsst_id = format!("111{}", unique_suffix);

        // Only the first has a public (programid 1) detection.
        for (object_id, programids) in [(&ztf_id, vec![2, 1]), (&private_ztf_id, vec![2])] {
            ztf_aux
                .insert_one(boom::alert::ZtfObject {
                    object_id: object_id.clone(),
                    coordinates: Coordinates::new(ztf_ra, ztf_dec),
                    prv_candidates: vec![],
                    prv_nondetections: vec![],
                    fp_hists: vec![],
                    aliases: None,
                    created_at: 0.0,
                    updated_at: 0.0,
                    cross_matches: None,
                    host_galaxy: None,
                })
                .await
                .expect("Failed to insert ZTF test object");
            set_ztf_programids(&database, object_id, &programids).await;
        }

        lsst_aux
            .insert_one(boom::alert::LsstObject {
                object_id: lsst_id.clone(),
                coordinates: Coordinates::new(lsst_ra, lsst_dec),
                prv_candidates: vec![],
                fp_hists: vec![],
                is_sso: false,
                designation: None,
                aliases: None,
                created_at: 0.0,
                updated_at: 0.0,
                cross_matches: None,
                host_galaxy: None,
            })
            .await
            .expect("Failed to insert LSST test object");

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::surveys::get_objects),
            ),
        )
        .await;

        let req = test::TestRequest::get()
            .uri(&format!(
                "/babamul/objects?ra={}&dec={}&radius=10&limit=10",
                ztf_ra, ztf_dec
            ))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Cone search should succeed (error: {})",
            read_str_response(resp).await
        );

        let body = read_json_response(resp).await;
        let results = body["data"].as_array().expect("data should be an array");
        let ids: Vec<&str> = results
            .iter()
            .filter_map(|r| r["objectId"].as_str())
            .collect();
        assert!(
            ids.contains(&ztf_id.as_str()),
            "ZTF object should be in results"
        );
        assert!(
            !ids.contains(&private_ztf_id.as_str()),
            "A private ZTF object should not be in results"
        );
        assert!(
            ids.contains(&lsst_id.as_str()),
            "LSST object should be in results"
        );

        // Results must be sorted nearest-first
        let distances: Vec<f64> = results
            .iter()
            .filter_map(|r| r["distance_arcsec"].as_f64())
            .collect();
        assert!(
            distances.windows(2).all(|w| w[0] <= w[1]),
            "Results should be sorted by distance ascending"
        );

        let req = test::TestRequest::get()
            .uri(&format!(
                "/babamul/objects?ra={}&dec={}&radius=0.001&limit=10",
                ztf_ra + 1.0,
                ztf_dec + 1.0
            ))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json_response(resp).await;
        assert_eq!(
            body["data"].as_array().unwrap().len(),
            0,
            "Should return no results for tiny radius far from test objects"
        );

        let req = test::TestRequest::get()
            .uri(&format!(
                "/babamul/objects?object_id=ZTF24abc&ra={}&dec={}&radius=10",
                ztf_ra, ztf_dec
            ))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Should reject both object_id and ra/dec/radius"
        );

        let req = test::TestRequest::get()
            .uri(&format!("/babamul/objects?ra={}&dec={}", ztf_ra, ztf_dec))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Should reject incomplete position params (missing radius)"
        );

        let req = test::TestRequest::get()
            .uri("/babamul/objects?ra=400&dec=0&radius=10")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Should reject RA out of range"
        );

        let req = test::TestRequest::get()
            .uri("/babamul/objects?ra=83&dec=-5&radius=700")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Should reject radius > 600"
        );

        let req = test::TestRequest::get()
            .uri("/babamul/objects")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Should reject request with no search params"
        );

        for (object_id, expected) in [(&ztf_id, 1), (&private_ztf_id, 0)] {
            let req = test::TestRequest::get()
                .uri(&format!("/babamul/objects?object_id={}", object_id))
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .to_request();
            let body = read_json_response(test::call_service(&app, req).await).await;
            assert_eq!(
                body["data"].as_array().unwrap().len(),
                expected,
                "object_id search for {}",
                object_id
            );
        }

        // Partnership access covers programid 2.
        database
            .collection::<mongodb::bson::Document>("babamul_users")
            .update_one(
                doc! { "_id": &test_user.user.id },
                doc! { "$set": { "acls": ["ztf_partnership"] } },
            )
            .await
            .expect("Failed to grant partnership access");
        let req = test::TestRequest::get()
            .uri(&format!("/babamul/objects?object_id={}", private_ztf_id))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();
        let body = read_json_response(test::call_service(&app, req).await).await;
        assert_eq!(
            body["data"].as_array().unwrap().len(),
            1,
            "A partnership user should find a programid 2 object"
        );

        ztf_aux.delete_one(doc! { "_id": &ztf_id }).await.ok();
        ztf_aux
            .delete_one(doc! { "_id": &private_ztf_id })
            .await
            .ok();
        lsst_aux.delete_one(doc! { "_id": &lsst_id }).await.ok();
    }

    /// Needs the Kafka CLI tools (`brew install kafka`) and a reachable broker.
    #[actix_rt::test]
    async fn test_create_kafka_credential() {
        load_dotenv();
        let config = AppConfig::from_test_config().unwrap();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let test_user = TestUser::create(&database, &auth_app_data).await;

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(config.clone()))
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::post_kafka_credentials)
                    .service(routes::babamul::get_kafka_credentials)
                    .service(routes::babamul::delete_kafka_credential),
            ),
        )
        .await;

        let credential_name = "My Test Kafka Credential";
        let req = test::TestRequest::post()
            .uri("/babamul/kafka-credentials")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "name": credential_name
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should successfully create Kafka credential (error: {})",
            read_str_response(resp).await
        );

        let body = read_json_response(resp).await;
        assert!(
            body["message"].is_string(),
            "Response should contain message"
        );
        assert!(
            body["data"].is_object(),
            "Response should contain credential object"
        );

        let credential = &body["data"];
        assert!(credential["id"].is_string(), "Credential should have id");
        assert_eq!(
            credential["name"].as_str().unwrap(),
            credential_name,
            "Credential name should match"
        );
        assert!(
            credential["kafka_username"].is_string(),
            "Credential should have kafka_username"
        );
        assert!(
            credential["kafka_password"].is_string(),
            "Credential should have kafka_password"
        );
        assert!(
            credential["created_at"].is_i64(),
            "Credential should have created_at timestamp"
        );

        let kafka_username = credential["kafka_username"].as_str().unwrap();
        assert!(
            kafka_username.starts_with("babamul-"),
            "Kafka username should start with 'babamul-'"
        );

        let kafka_password = credential["kafka_password"].as_str().unwrap();
        assert_eq!(
            kafka_password.len(),
            32,
            "Kafka password should be 32 characters"
        );

        let credential_id = credential["id"].as_str().unwrap();

        let babamul_users_collection: mongodb::Collection<BabamulUser> =
            database.collection("babamul_users");
        let user = babamul_users_collection
            .find_one(doc! { "_id": &test_user.user.id })
            .await
            .unwrap()
            .expect("User should exist");

        assert_eq!(
            user.kafka_credentials.len(),
            1,
            "User should have 1 Kafka credential"
        );
        assert_eq!(
            user.kafka_credentials[0].id, credential_id,
            "Credential ID should match"
        );
        assert_eq!(
            user.kafka_credentials[0].name, credential_name,
            "Credential name should match"
        );

        let req = test::TestRequest::delete()
            .uri(&format!("/babamul/kafka-credentials/{}", credential_id))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should successfully delete Kafka credential"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/kafka-credentials")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "name": ""
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Should reject empty credential name"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/kafka-credentials")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "name": "   "
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Should reject whitespace-only credential name"
        );
    }

    /// Needs the Kafka CLI tools (`brew install kafka`) and a reachable broker.
    #[actix_rt::test]
    async fn test_list_kafka_credentials() {
        load_dotenv();
        let config = AppConfig::from_test_config().unwrap();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let test_user = TestUser::create(&database, &auth_app_data).await;

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(config.clone()))
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::post_kafka_credentials)
                    .service(routes::babamul::get_kafka_credentials)
                    .service(routes::babamul::delete_kafka_credential),
            ),
        )
        .await;

        let req = test::TestRequest::get()
            .uri("/babamul/kafka-credentials")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should successfully retrieve credentials list"
        );

        let body = read_json_response(resp).await;
        let credentials = body["data"].as_array().unwrap();
        assert_eq!(
            credentials.len(),
            0,
            "User should initially have no credentials"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/kafka-credentials")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "name": "Credential 1"
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body1 = read_json_response(resp).await;
        let credential_id_1 = body1["data"]["id"].as_str().unwrap();

        let req = test::TestRequest::post()
            .uri("/babamul/kafka-credentials")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "name": "Credential 2"
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body2 = read_json_response(resp).await;
        let credential_id_2 = body2["data"]["id"].as_str().unwrap();

        let req = test::TestRequest::get()
            .uri("/babamul/kafka-credentials")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let body = read_json_response(resp).await;
        let credentials = body["data"].as_array().unwrap();
        assert_eq!(credentials.len(), 2, "User should have 2 credentials");

        let cred_ids: Vec<&str> = credentials
            .iter()
            .map(|c| c["id"].as_str().unwrap())
            .collect();
        assert!(cred_ids.contains(&credential_id_1));
        assert!(cred_ids.contains(&credential_id_2));

        for cred in credentials {
            assert!(
                cred["kafka_password"].is_string(),
                "Credential should include kafka_password"
            );
            assert!(cred["kafka_username"]
                .as_str()
                .unwrap()
                .starts_with("babamul-"));
        }

        let req = test::TestRequest::delete()
            .uri(&format!("/babamul/kafka-credentials/{}", credential_id_1))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();
        test::call_service(&app, req).await;

        let req = test::TestRequest::delete()
            .uri(&format!("/babamul/kafka-credentials/{}", credential_id_2))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();
        test::call_service(&app, req).await;
    }

    /// Needs the Kafka CLI tools (`brew install kafka`) and a reachable broker.
    #[actix_rt::test]
    async fn test_delete_kafka_credential() {
        load_dotenv();
        let config = AppConfig::from_test_config().unwrap();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let test_user = TestUser::create(&database, &auth_app_data).await;

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(config.clone()))
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::post_kafka_credentials)
                    .service(routes::babamul::get_kafka_credentials)
                    .service(routes::babamul::delete_kafka_credential),
            ),
        )
        .await;

        let req = test::TestRequest::post()
            .uri("/babamul/kafka-credentials")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "name": "Credential to Delete"
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let body = read_json_response(resp).await;
        let credential_id = body["data"]["id"].as_str().unwrap();

        let req = test::TestRequest::get()
            .uri("/babamul/kafka-credentials")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        let body = read_json_response(resp).await;
        let credentials = body["data"].as_array().unwrap();
        assert_eq!(credentials.len(), 1);

        let req = test::TestRequest::delete()
            .uri(&format!("/babamul/kafka-credentials/{}", credential_id))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should successfully delete credential (error: {})",
            read_str_response(resp).await
        );

        let body = read_json_response(resp).await;
        assert!(
            body["deleted"].as_bool().unwrap(),
            "Response should indicate deletion"
        );
        assert!(
            body["message"].is_string(),
            "Response should contain message"
        );

        let babamul_users_collection: mongodb::Collection<BabamulUser> =
            database.collection("babamul_users");
        let user = babamul_users_collection
            .find_one(doc! { "_id": &test_user.user.id })
            .await
            .unwrap()
            .expect("User should exist");

        assert_eq!(
            user.kafka_credentials.len(),
            0,
            "User should have no credentials after deletion"
        );

        let req = test::TestRequest::get()
            .uri("/babamul/kafka-credentials")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        let body = read_json_response(resp).await;
        let credentials = body["data"].as_array().unwrap();
        assert_eq!(credentials.len(), 0);

        let fake_credential_id = uuid::Uuid::new_v4().to_string();
        let req = test::TestRequest::delete()
            .uri(&format!(
                "/babamul/kafka-credentials/{}",
                fake_credential_id
            ))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "Should return 404 for non-existent credential"
        );
    }

    /// The display name round-trips, can be cleared, and cannot store something unbounded.
    #[actix_rt::test]
    async fn test_patch_babamul_profile_name() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let test_user = TestUser::create(&database, &auth_app_data).await;

        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(database.clone()))
                .app_data(web::Data::new(auth_app_data))
                .service(
                    web::scope("/babamul")
                        .wrap(from_fn(babamul_auth_middleware))
                        .service(routes::babamul::get_babamul_profile)
                        .service(routes::babamul::patch_babamul_profile),
                ),
        )
        .await;

        let patch = |body: serde_json::Value| {
            test::TestRequest::patch()
                .uri("/babamul/profile")
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .set_json(body)
                .to_request()
        };
        let users: mongodb::Collection<BabamulUser> = database.collection("babamul_users");
        let stored_name = || async {
            users
                .find_one(doc! { "_id": &test_user.user.id })
                .await
                .unwrap()
                .unwrap()
                .name
        };

        // Accounts start with no name at all.
        assert!(stored_name().await.is_none());

        // Set one — surrounding whitespace is not part of it.
        let resp = test::call_service(
            &app,
            patch(serde_json::json!({ "name": "  Ada Lovelace  " })),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json_response(resp).await;
        assert_eq!(body["data"]["name"].as_str().unwrap(), "Ada Lovelace");
        assert_eq!(stored_name().await.as_deref(), Some("Ada Lovelace"));

        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/babamul/profile")
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .to_request(),
        )
        .await;
        let body = read_json_response(resp).await;
        assert_eq!(body["data"]["name"].as_str().unwrap(), "Ada Lovelace");

        // Omitting the field must not wipe the name a later PATCH leaves alone.
        let resp = test::call_service(&app, patch(serde_json::json!({}))).await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(stored_name().await.as_deref(), Some("Ada Lovelace"));

        // Too long, and a name carrying a newline, are both refused.
        let resp =
            test::call_service(&app, patch(serde_json::json!({ "name": "a".repeat(101) }))).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        let resp =
            test::call_service(&app, patch(serde_json::json!({ "name": "Ada\nLovelace" }))).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            stored_name().await.as_deref(),
            Some("Ada Lovelace"),
            "a rejected update must not change the stored name"
        );

        // Blank unsets the field rather than storing "", which renders as a blank name.
        let resp = test::call_service(&app, patch(serde_json::json!({ "name": "   " }))).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json_response(resp).await;
        assert!(body["data"]["name"].is_null());
        assert!(stored_name().await.is_none());

        // The middleware rejects with an `Err`, not a response, hence `try_call_service`.
        let result = test::try_call_service(
            &app,
            test::TestRequest::patch()
                .uri("/babamul/profile")
                .set_json(serde_json::json!({ "name": "Mallory" }))
                .to_request(),
        )
        .await;
        assert!(
            result.is_err(),
            "PATCH /babamul/profile must require a token"
        );
        assert!(stored_name().await.is_none());
    }

    #[actix_rt::test]
    async fn test_post_token() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let test_user = TestUser::create(&database, &auth_app_data).await;

        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(database.clone()))
                .app_data(web::Data::new(auth_app_data))
                .service(
                    web::scope("/babamul")
                        .wrap(from_fn(babamul_auth_middleware))
                        .service(routes::babamul::tokens::post_token)
                        .service(routes::babamul::tokens::get_tokens)
                        .service(routes::babamul::get_babamul_profile),
                ),
        )
        .await;

        let req = test::TestRequest::post()
            .uri("/babamul/tokens")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "name": "My First Token",
                "expires_in_days": 30
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Token creation should succeed"
        );

        let body = read_json_response(resp).await;
        assert!(body["id"].is_string(), "Response should have token id");
        assert_eq!(body["name"].as_str().unwrap(), "My First Token");
        assert!(
            body["access_token"].is_string(),
            "Response should have access_token"
        );

        let access_token = body["access_token"].as_str().unwrap();
        assert!(
            access_token.starts_with("bbml_"),
            "Token should start with bbml_"
        );
        assert_eq!(
            access_token.len(),
            41,
            "Token should be bbml_ (5 chars) + 36 random chars"
        );

        assert!(
            body["created_at"].is_i64(),
            "created_at should be timestamp"
        );
        assert!(
            body["expires_at"].is_i64(),
            "expires_at should be timestamp"
        );

        let created_at = body["created_at"].as_i64().unwrap();
        let expires_at = body["expires_at"].as_i64().unwrap();
        assert!(
            expires_at > created_at,
            "expires_at should be after created_at"
        );
        assert!(
            expires_at - created_at >= 30 * 86400 - 10
                && expires_at - created_at <= 30 * 86400 + 10,
            "Token should expire in ~30 days"
        );

        let req = test::TestRequest::get()
            .uri("/babamul/profile")
            .insert_header(("Authorization", format!("Bearer {}", access_token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "PAT should authenticate successfully"
        );

        let profile_body = read_json_response(resp).await;
        assert_eq!(
            profile_body["data"]["email"].as_str().unwrap(),
            test_user.user.email,
            "Profile should return correct user email"
        );
        assert_eq!(
            profile_body["data"]["id"].as_str().unwrap(),
            test_user.user.id,
            "Profile should return the user id as `id`, which is what the web client identifies on"
        );
        assert!(
            profile_body["data"]["_id"].is_null(),
            "Profile should no longer send the legacy `_id` spelling"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/tokens")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "name": "",
                "expires_in_days": 30
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Empty name should be rejected"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/tokens")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "name": "   ",
                "expires_in_days": 30
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Whitespace-only name should be rejected"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/tokens")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "name": "Default Expiration Token"
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Token creation with default expiration should succeed"
        );

        let body = read_json_response(resp).await;
        let created_at = body["created_at"].as_i64().unwrap();
        let expires_at = body["expires_at"].as_i64().unwrap();
        assert!(
            expires_at - created_at >= 365 * 86400 - 10
                && expires_at - created_at <= 365 * 86400 + 10,
            "Token should expire in ~365 days by default"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/tokens")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "name": "Zero Expiration Token",
                "expires_in_days": 0
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Zero days expiration should be rejected"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/tokens")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "name": "Too Long Expiration Token",
                "expires_in_days": 1096
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Expiration > 3 years should be rejected"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/tokens")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "name": "3 Year Token",
                "expires_in_days": 1095
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "3 years expiration should succeed"
        );

        let body = read_json_response(resp).await;
        let created_at = body["created_at"].as_i64().unwrap();
        let expires_at = body["expires_at"].as_i64().unwrap();
        assert!(
            expires_at - created_at >= 1095 * 86400 - 10
                && expires_at - created_at <= 1095 * 86400 + 10,
            "Token should expire in ~1095 days"
        );
    }

    #[actix_rt::test]
    async fn test_expired_token_is_rejected() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let test_user = TestUser::create(&database, &auth_app_data).await;

        let now = flare::Time::now().to_utc().timestamp();
        // A UUID string is exactly the 36 characters a token secret has.
        let expired = uuid::Uuid::new_v4().to_string();
        let valid = uuid::Uuid::new_v4().to_string();
        let token = |name: &str, secret: &str, expires_at: i64| {
            doc! {
                "id": uuid::Uuid::new_v4().to_string(),
                "name": name,
                "token_hash": hash_token(secret),
                "created_at": now - 86400,
                "expires_at": expires_at,
            }
        };
        let tokens = vec![
            token("expired", &expired, now - 1),
            token("valid", &valid, now + 86400),
        ];
        database
            .collection::<BabamulUser>("babamul_users")
            .update_one(
                doc! { "_id": &test_user.user.id },
                doc! { "$set": { "tokens": tokens } },
            )
            .await
            .unwrap();

        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(database.clone()))
                .app_data(web::Data::new(auth_app_data))
                .service(
                    web::scope("/babamul")
                        .wrap(from_fn(babamul_auth_middleware))
                        .service(routes::babamul::get_babamul_profile),
                ),
        )
        .await;
        let profile = |secret: &str| {
            test::TestRequest::get()
                .uri("/babamul/profile")
                .insert_header(("Authorization", format!("Bearer bbml_{}", secret)))
                .to_request()
        };

        let resp = test::call_service(&app, profile(&valid)).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let resp = test::try_call_service(&app, profile(&expired)).await;
        assert_eq!(
            resp.err().unwrap().as_response_error().status_code(),
            StatusCode::UNAUTHORIZED
        );
    }

    #[actix_rt::test]
    async fn test_post_token_limit() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let test_user = TestUser::create(&database, &auth_app_data).await;

        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(database.clone()))
                .app_data(web::Data::new(auth_app_data))
                .service(
                    web::scope("/babamul")
                        .wrap(from_fn(babamul_auth_middleware))
                        .service(routes::babamul::tokens::post_token)
                        .service(routes::babamul::tokens::delete_token),
                ),
        )
        .await;

        let mut token_ids = Vec::new();
        for i in 1..=10 {
            let req = test::TestRequest::post()
                .uri("/babamul/tokens")
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .set_json(serde_json::json!({
                    "name": format!("Token {}", i),
                    "expires_in_days": 30
                }))
                .to_request();

            let resp = test::call_service(&app, req).await;
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "Token {} creation should succeed",
                i
            );

            let body = read_json_response(resp).await;
            token_ids.push(body["id"].as_str().unwrap().to_string());
        }

        let req = test::TestRequest::post()
            .uri("/babamul/tokens")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "name": "Token 11",
                "expires_in_days": 30
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "11th token creation should fail due to limit"
        );

        let body = read_str_response(resp).await;
        assert!(
            body.contains("Maximum number of tokens"),
            "Error message should mention token limit"
        );

        let req = test::TestRequest::delete()
            .uri(&format!("/babamul/tokens/{}", token_ids[0]))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let req = test::TestRequest::post()
            .uri("/babamul/tokens")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "name": "New Token After Delete",
                "expires_in_days": 30
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Token creation should succeed after deleting one"
        );

        for token_id in &token_ids[1..] {
            let req = test::TestRequest::delete()
                .uri(&format!("/babamul/tokens/{}", token_id))
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .to_request();
            test::call_service(&app, req).await;
        }
    }

    #[actix_rt::test]
    async fn test_get_tokens() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let test_user = TestUser::create(&database, &auth_app_data).await;

        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(database.clone()))
                .app_data(web::Data::new(auth_app_data))
                .service(
                    web::scope("/babamul")
                        .wrap(from_fn(babamul_auth_middleware))
                        .service(routes::babamul::tokens::post_token)
                        .service(routes::babamul::tokens::get_tokens),
                ),
        )
        .await;

        let req = test::TestRequest::get()
            .uri("/babamul/tokens")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let body = read_json_response(resp).await;
        let tokens = body.as_array().unwrap();
        assert_eq!(tokens.len(), 0, "User should start with no tokens");

        let token_names = vec!["Token 1", "Token 2", "Token 3"];
        let mut created_token_ids = Vec::new();

        for name in &token_names {
            let req = test::TestRequest::post()
                .uri("/babamul/tokens")
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .set_json(serde_json::json!({
                    "name": name,
                    "expires_in_days": 30
                }))
                .to_request();

            let resp = test::call_service(&app, req).await;
            assert_eq!(resp.status(), StatusCode::OK);

            let body = read_json_response(resp).await;
            created_token_ids.push(body["id"].as_str().unwrap().to_string());
        }

        let req = test::TestRequest::get()
            .uri("/babamul/tokens")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let body = read_json_response(resp).await;
        let tokens = body.as_array().unwrap();
        assert_eq!(tokens.len(), 3, "User should have 3 tokens");

        for (i, token) in tokens.iter().enumerate() {
            assert!(token["id"].is_string(), "Token should have id");
            assert!(token["name"].is_string(), "Token should have name");
            assert_eq!(
                token["name"].as_str().unwrap(),
                token_names[i],
                "Token name should match"
            );
            assert!(token["created_at"].is_i64(), "Token should have created_at");
            assert!(token["expires_at"].is_i64(), "Token should have expires_at");
            assert!(
                token["last_used_at"].is_null(),
                "Token should have null last_used_at initially"
            );

            assert!(
                token.get("token_hash").is_none(),
                "Token hash should not be exposed"
            );
            assert!(
                token.get("access_token").is_none(),
                "Access token should not be exposed in list"
            );
            assert!(
                token.get("user_id").is_none(),
                "User ID should not be exposed"
            );

            assert!(created_token_ids.contains(&token["id"].as_str().unwrap().to_string()));
        }

        let returned_names: Vec<&str> =
            tokens.iter().map(|t| t["name"].as_str().unwrap()).collect();
        for name in &token_names {
            assert!(
                returned_names.contains(name),
                "Token name should be in response"
            );
        }
    }

    #[actix_rt::test]
    async fn test_delete_token() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let test_user = TestUser::create(&database, &auth_app_data).await;

        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(database.clone()))
                .app_data(web::Data::new(auth_app_data))
                .service(
                    web::scope("/babamul")
                        .wrap(from_fn(babamul_auth_middleware))
                        .service(routes::babamul::tokens::post_token)
                        .service(routes::babamul::tokens::get_tokens)
                        .service(routes::babamul::tokens::delete_token),
                ),
        )
        .await;

        let req = test::TestRequest::post()
            .uri("/babamul/tokens")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "name": "Token to Delete",
                "expires_in_days": 30
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let body = read_json_response(resp).await;
        let token_id = body["id"].as_str().unwrap().to_string();

        let req = test::TestRequest::get()
            .uri("/babamul/tokens")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let body = read_json_response(resp).await;
        let tokens = body.as_array().unwrap();
        assert_eq!(tokens.len(), 1, "Should have 1 token before delete");

        let req = test::TestRequest::delete()
            .uri(&format!("/babamul/tokens/{}", token_id))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let body = read_json_response(resp).await;
        assert_eq!(
            body["message"].as_str().unwrap(),
            "Token deleted successfully"
        );

        let req = test::TestRequest::get()
            .uri("/babamul/tokens")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let body = read_json_response(resp).await;
        let tokens = body.as_array().unwrap();
        assert_eq!(tokens.len(), 0, "Token should be deleted");

        let req = test::TestRequest::delete()
            .uri(&format!("/babamul/tokens/{}", token_id))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        let body = read_json_response(resp).await;
        assert_eq!(body["error"].as_str().unwrap(), "Token not found");
    }

    #[actix_rt::test]
    async fn test_delete_token_unauthorized() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let user1 = TestUser::create(&database, &auth_app_data).await;
        let user2 = TestUser::create(&database, &auth_app_data).await;

        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(database.clone()))
                .app_data(web::Data::new(auth_app_data))
                .service(
                    web::scope("/babamul")
                        .wrap(from_fn(babamul_auth_middleware))
                        .service(routes::babamul::tokens::post_token)
                        .service(routes::babamul::tokens::delete_token),
                ),
        )
        .await;

        let req = test::TestRequest::post()
            .uri("/babamul/tokens")
            .insert_header(("Authorization", format!("Bearer {}", user1.token)))
            .set_json(serde_json::json!({
                "name": "User 1 Token",
                "expires_in_days": 30
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);

        let body = read_json_response(resp).await;
        let token_id = body["id"].as_str().unwrap().to_string();

        let req = test::TestRequest::delete()
            .uri(&format!("/babamul/tokens/{}", token_id))
            .insert_header(("Authorization", format!("Bearer {}", user2.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "Should not be able to delete another user's token"
        );
    }

    #[actix_rt::test]
    async fn test_get_object_xmatches() {
        use boom::utils::spatial::Coordinates;

        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let test_user = TestUser::create(&database, &auth_app_data).await;

        let aux_collection = database.collection::<boom::alert::ZtfObject>("ZTF_alerts_aux");
        let test_object_id = "ZTF24aaaaaaa".to_string();

        let test_object = boom::alert::ZtfObject {
            object_id: test_object_id.clone(),
            coordinates: Coordinates::new(124.5, -12.3),
            prv_candidates: vec![],
            prv_nondetections: vec![],
            fp_hists: vec![],
            aliases: None,
            host_galaxy: None,
            created_at: 0.0,
            updated_at: 0.0,
            cross_matches: Some(
                serde_json::json!({
                    "gaia": [{"mag": 15.2, "distance": 0.5}],
                    "panstarrs": []
                })
                .as_object()
                .unwrap()
                .iter()
                .map(|(k, v)| {
                    (
                        k.clone(),
                        v.as_array()
                            .unwrap()
                            .iter()
                            .filter_map(|item| mongodb::bson::to_document(item).ok())
                            .collect::<Vec<_>>(),
                    )
                })
                .collect::<std::collections::HashMap<_, _>>(),
            ),
        };

        aux_collection
            .insert_one(&test_object)
            .await
            .expect("Failed to insert test object");

        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(database.clone()))
                .app_data(web::Data::new(auth_app_data))
                .service(
                    web::scope("/babamul")
                        .wrap(from_fn(babamul_auth_middleware))
                        .service(routes::babamul::surveys::get_object_xmatches),
                ),
        )
        .await;

        let req = test::TestRequest::get()
            .uri(&format!(
                "/babamul/surveys/ztf/objects/{}/cross-matches",
                test_object_id
            ))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should successfully retrieve cross-matches"
        );

        let body = read_json_response(resp).await;
        assert_eq!(body["status"].as_str().unwrap(), "success");
        assert!(
            body["data"].is_object(),
            "Should contain cross_matches data"
        );

        let req = test::TestRequest::get()
            .uri("/babamul/surveys/ztf/objects/ZTF99nonexistent/cross-matches")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        aux_collection
            .delete_one(doc! { "_id": &test_object_id })
            .await
            .ok();
    }

    #[actix_rt::test]
    async fn test_get_cross_matches_batch() {
        use boom::utils::spatial::Coordinates;

        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let test_user = TestUser::create(&database, &auth_app_data).await;
        let aux_collection = database.collection::<boom::alert::ZtfObject>("ZTF_alerts_aux");
        let unique_suffix = uuid::Uuid::new_v4().to_string()[..8].to_string();
        let test_objects = vec![
            boom::alert::ZtfObject {
                object_id: format!("ZTF24obj001_{}", unique_suffix),
                coordinates: Coordinates::new(125.0, -12.0),
                prv_candidates: vec![],
                prv_nondetections: vec![],
                fp_hists: vec![],
                aliases: None,
                host_galaxy: None,
                created_at: 0.0,
                updated_at: 0.0,
                cross_matches: Some(
                    serde_json::json!({
                        "gaia": [{"mag": 15.2, "distance": 0.5}],
                        "panstarrs": []
                    })
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(k, v)| {
                        (
                            k.clone(),
                            v.as_array()
                                .unwrap()
                                .iter()
                                .filter_map(|item| mongodb::bson::to_document(item).ok())
                                .collect::<Vec<_>>(),
                        )
                    })
                    .collect::<std::collections::HashMap<_, _>>(),
                ),
            },
            boom::alert::ZtfObject {
                object_id: format!("ZTF24obj002_{}", unique_suffix),
                coordinates: Coordinates::new(126.0, -11.5),
                prv_candidates: vec![],
                prv_nondetections: vec![],
                fp_hists: vec![],
                aliases: None,
                host_galaxy: None,
                created_at: 0.0,
                updated_at: 0.0,
                cross_matches: Some(
                    serde_json::json!({
                        "gaia": [{"mag": 16.5, "distance": 1.0}],
                        "panstarrs": [{"mag": 17.0, "distance": 0.8}]
                    })
                    .as_object()
                    .unwrap()
                    .iter()
                    .map(|(k, v)| {
                        (
                            k.clone(),
                            v.as_array()
                                .unwrap()
                                .iter()
                                .filter_map(|item| mongodb::bson::to_document(item).ok())
                                .collect::<Vec<_>>(),
                        )
                    })
                    .collect::<std::collections::HashMap<_, _>>(),
                ),
            },
        ];

        for obj in &test_objects {
            aux_collection
                .insert_one(obj)
                .await
                .expect("Failed to insert test object");
        }

        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(database.clone()))
                .app_data(web::Data::new(auth_app_data))
                .service(
                    web::scope("/babamul")
                        .wrap(from_fn(babamul_auth_middleware))
                        .service(routes::babamul::surveys::get_objects_xmatches),
                ),
        )
        .await;

        let req = test::TestRequest::post()
            .uri("/babamul/surveys/ztf/objects/cross-matches")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "objectIds": [
                    format!("ZTF24obj001_{}", unique_suffix),
                    format!("ZTF24obj002_{}", unique_suffix)
                ]
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should successfully retrieve batch cross-matches"
        );
        let body = read_json_response(resp).await;
        assert_eq!(body["status"].as_str().unwrap(), "success");
        assert!(
            body["data"].is_object(),
            "Should contain cross_matches data"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/surveys/ztf/objects/cross-matches")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "objectIds": [
                    format!("ZTF24obj001_{}", unique_suffix),
                    "ZTF99nonexistent"
                ]
            }))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should successfully retrieve cross-matches even if some object IDs do not exist"
        );
        let body = read_json_response(resp).await;
        assert_eq!(body["status"].as_str().unwrap(), "success");
        assert!(
            body["data"].is_object(),
            "Should contain cross_matches data for existing object"
        );
        assert!(
            body["data"].get("ZTF99nonexistent").is_none(),
            "Should not have data for non-existent object"
        );

        for obj in test_objects {
            aux_collection
                .delete_one(doc! { "_id": &obj.object_id })
                .await
                .ok();
        }
    }

    #[actix_rt::test]
    async fn test_get_decam_object_with_stacks() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let test_user = TestUser::create(&database, &auth_app_data).await;
        database
            .collection::<BabamulUser>("babamul_users")
            .update_one(
                doc! { "_id": &test_user.user.id },
                doc! { "$set": { "acls": ["decam"] } },
            )
            .await
            .unwrap();

        let packet = std::fs::read("tests/data/alerts/decam/stack.avro").unwrap();
        let mut alert_worker = boom::utils::testing::decam_alert_worker().await;
        let status = alert_worker.process_alert(&packet).await.unwrap();
        let ProcessAlertStatus::Added(candid) = status else {
            panic!("the alert was already there: {status:?}")
        };
        boom::enrichment::DecamEnrichmentWorker::new(TEST_CONFIG_FILE, None)
            .await
            .unwrap()
            .process_alerts(&[candid])
            .await
            .unwrap();
        let alert = database
            .collection::<mongodb::bson::Document>("DECAM_alerts")
            .find_one(doc! { "_id": candid })
            .await
            .unwrap()
            .unwrap();
        let object_id = alert.get_str("objectId").unwrap();

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::surveys::get_object),
            ),
        )
        .await;
        let req = test::TestRequest::get()
            .uri(&format!("/babamul/surveys/decam/objects/{object_id}"))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json_response(resp).await;
        let points = |field: &str| body["data"][field].as_array().unwrap().len();
        assert_eq!(points("prv_candidates") + points("fp_hists"), 0);
        assert_eq!(points("stack_candidates"), 1);
        assert_eq!(points("stack_fp_hists"), 2);

        drop_alert_from_collections(candid, &Survey::Decam)
            .await
            .unwrap();
    }

    #[actix_rt::test]
    async fn test_cone_search_objects() {
        use boom::utils::spatial::Coordinates;

        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let test_user = TestUser::create(&database, &auth_app_data).await;

        let aux_collection = database.collection::<boom::alert::ZtfObject>("ZTF_alerts_aux");
        let unique_suffix = uuid::Uuid::new_v4().to_string()[..8].to_string();
        let test_objects = vec![
            boom::alert::ZtfObject {
                object_id: format!("ZTF24obj001_{}", unique_suffix),
                coordinates: Coordinates::new(125.0, -12.0),
                prv_candidates: vec![],
                prv_nondetections: vec![],
                fp_hists: vec![],
                aliases: None,
                created_at: 0.0,
                updated_at: 0.0,
                cross_matches: None,
                host_galaxy: None,
            },
            boom::alert::ZtfObject {
                object_id: format!("ZTF24obj002_{}", unique_suffix),
                coordinates: Coordinates::new(126.0, -11.5),
                prv_candidates: vec![],
                prv_nondetections: vec![],
                fp_hists: vec![],
                aliases: None,
                created_at: 0.0,
                updated_at: 0.0,
                cross_matches: None,
                host_galaxy: None,
            },
        ];

        for obj in &test_objects {
            aux_collection
                .insert_one(obj)
                .await
                .expect("Failed to insert test object");
        }
        // Only the first has a public (programid 1) detection.
        set_ztf_programids(&database, &test_objects[0].object_id, &[1]).await;
        set_ztf_programids(&database, &test_objects[1].object_id, &[2]).await;

        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(database.clone()))
                .app_data(web::Data::new(auth_app_data.clone()))
                .service(
                    web::scope("/babamul")
                        .wrap(from_fn(babamul_auth_middleware))
                        .service(routes::babamul::surveys::cone_search_objects),
                ),
        )
        .await;

        let req = test::TestRequest::post()
            .uri("/babamul/surveys/ztf/objects/cone-search")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "coordinates": {
                    "search1": [125.0, -12.0],
                    "search2": [126.0, -11.5]
                },
                "radius_arcsec": 60.0
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Cone search should succeed (error: {})",
            read_str_response(resp).await
        );

        let body = read_json_response(resp).await;
        assert!(body["data"].is_object(), "Should return results as object");
        let found = |search: &str| -> Vec<String> {
            body["data"][search]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|r| r["objectId"].as_str().map(String::from))
                .collect()
        };
        assert!(found("search1").contains(&test_objects[0].object_id));
        assert!(
            !found("search2").contains(&test_objects[1].object_id),
            "A private ZTF object should not be in results"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/surveys/ztf/objects/cone-search")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "coordinates": {
                    "search1": [125.0, -12.0]
                },
                "radius_arcsec": 700.0
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Should reject radius > 600 arcsec"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/surveys/ztf/objects/cone-search")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "coordinates": {},
                "radius_arcsec": 60.0
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Should reject empty coordinates"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/surveys/winter/objects/cone-search")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "coordinates": {
                    "search1": [125.0, -12.0]
                },
                "radius_arcsec": 60.0
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Should reject surveys other than ZTF and LSST"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/surveys/ztf/objects/cone-search")
            .set_json(serde_json::json!({
                "coordinates": {
                    "search1": [125.0, -12.0]
                },
                "radius_arcsec": 60.0
            }))
            .to_request();

        let resp = test::try_call_service(&app, req).await;
        assert!(resp.is_err());
        assert_eq!(
            resp.err().unwrap().as_response_error().status_code(),
            StatusCode::UNAUTHORIZED
        );

        for obj in test_objects {
            aux_collection
                .delete_one(doc! { "_id": &obj.object_id })
                .await
                .ok();
        }
    }

    #[actix_rt::test]
    async fn test_cone_search_alerts() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let test_user = TestUser::create(&database, &auth_app_data).await;

        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(database.clone()))
                .app_data(web::Data::new(auth_app_data.clone()))
                .service(
                    web::scope("/babamul")
                        .wrap(from_fn(babamul_auth_middleware))
                        .service(routes::babamul::surveys::cone_search_alerts),
                ),
        )
        .await;

        let req = test::TestRequest::post()
            .uri("/babamul/surveys/ztf/alerts/cone-search")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "coordinates": {
                    "search1": [125.0, -12.0]
                },
                "radius_arcsec": 0.0
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Should reject radius <= 0"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/surveys/ztf/alerts/cone-search")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "coordinates": {
                    "search1": [125.0, -12.0]
                },
                "radius_arcsec": 700.0
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Should reject radius > 600"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/surveys/ztf/alerts/cone-search")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "coordinates": {},
                "radius_arcsec": 60.0
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "Should reject empty coordinates"
        );

        let req = test::TestRequest::post()
            .uri("/babamul/surveys/ztf/alerts/cone-search")
            .set_json(serde_json::json!({
                "coordinates": {
                    "search1": [125.0, -12.0]
                },
                "radius_arcsec": 60.0
            }))
            .to_request();

        let resp = test::try_call_service(&app, req).await;
        assert!(resp.is_err());
        assert_eq!(
            resp.err().unwrap().as_response_error().status_code(),
            StatusCode::UNAUTHORIZED
        );

        let req = test::TestRequest::post()
            .uri("/babamul/surveys/ztf/alerts/cone-search")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .set_json(serde_json::json!({
                "coordinates": {
                    "search1": [125.0, -12.0]
                },
                "radius_arcsec": 60.0,
                "start_jd": 2450000.0,
                "end_jd": 2460000.0,
                "min_magpsf": 10.0,
                "max_magpsf": 20.0,
                "is_rock": false,
                "is_star": false
            }))
            .to_request();

        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Cone search with valid parameters should succeed (error: {})",
            read_str_response(resp).await
        );

        let body = read_json_response(resp).await;
        assert!(body["message"].is_string(), "Should include a message");
        assert!(body["data"].is_object(), "Should return results as object");
    }

    async fn set_reset_token(database: &Database, user_id: &str, raw_token: &str, expires_at: i64) {
        let col: mongodb::Collection<BabamulUser> = database.collection("babamul_users");
        let token_hash = hash_token(raw_token);
        col.update_one(
            doc! { "_id": user_id },
            doc! {
                "$set": {
                    "password_reset_token_hash": &token_hash,
                    "password_reset_token_expires_at": expires_at
                }
            },
        )
        .await
        .expect("Failed to set reset token in DB");
    }

    /// POST /babamul/forgot-password
    #[actix_rt::test]
    async fn test_babamul_forgot_password() {
        load_dotenv();
        let config = AppConfig::from_test_config().unwrap();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let app = test::init_service(
            App::new().service(
                web::scope("/babamul")
                    .app_data(web::Data::new(config.clone()))
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .app_data(web::Data::new(EmailService::new()))
                    .service(routes::babamul::post_babamul_forgot_password)
                    .service(routes::babamul::post_babamul_reset_password)
                    .service(routes::babamul::post_babamul_auth),
            ),
        )
        .await;

        let col: mongodb::Collection<BabamulUser> = database.collection("babamul_users");

        // Case 1: activated user, the token is written to the database
        let id_activated = uuid::Uuid::new_v4().to_string();
        let email_activated = format!("test+{}@babamul.example.com", id_activated);
        col.insert_one(&BabamulUser {
            id: id_activated.clone(),
            username: "resettest".to_string(),
            email: email_activated.clone(),
            password_hash: bcrypt::hash("hunter22hunter22", 4).unwrap(),
            activation_code: None,
            is_activated: true,
            created_at: 0,
            kafka_credentials: vec![],
            tokens: vec![],
            password_reset_token_hash: None,
            password_reset_token_expires_at: None,
            password_last_changed_at: None,
            identities: vec![],
            orcid_id: None,
            name: None,
            is_admin: false,
            acls: vec![],
        })
        .await
        .unwrap();

        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/forgot-password")
                .set_json(serde_json::json!({ "email": email_activated }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK, "should always return 200");

        let updated = col
            .find_one(doc! { "_id": &id_activated })
            .await
            .unwrap()
            .unwrap();
        assert!(
            updated.password_reset_token_hash.is_some(),
            "reset token hash should be written to DB"
        );
        let expiry = updated.password_reset_token_expires_at.unwrap();
        let now = flare::Time::now().to_utc().timestamp();
        assert!(expiry > now, "token expiry should be in the future");
        assert!(
            expiry <= now + 3600 + 5,
            "token expiry should be ~1 hour from now"
        );

        // Case 2: unknown email, generic 200 response, no enumeration
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/forgot-password")
                .set_json(serde_json::json!({ "email": "nobody@nowhere.example.com" }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "unknown email must not cause a non-200 status"
        );
        let body = read_json_response(resp).await;
        assert!(
            body["message"].as_str().unwrap().contains("If an account"),
            "response must use the generic non-revealing message"
        );

        // Case 3: non-activated account, no token stored
        let id_inactive = uuid::Uuid::new_v4().to_string();
        let email_inactive = format!("test+{}@babamul.example.com", id_inactive);
        col.insert_one(&BabamulUser {
            id: id_inactive.clone(),
            username: "notactivated".to_string(),
            email: email_inactive.clone(),
            password_hash: "x".to_string(),
            activation_code: Some("code".to_string()),
            is_activated: false,
            created_at: 0,
            kafka_credentials: vec![],
            tokens: vec![],
            password_reset_token_hash: None,
            password_reset_token_expires_at: None,
            password_last_changed_at: None,
            identities: vec![],
            orcid_id: None,
            name: None,
            is_admin: false,
            acls: vec![],
        })
        .await
        .unwrap();

        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/forgot-password")
                .set_json(serde_json::json!({ "email": email_inactive }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        let inactive = col
            .find_one(doc! { "_id": &id_inactive })
            .await
            .unwrap()
            .unwrap();
        assert!(
            inactive.password_reset_token_hash.is_none(),
            "no reset token should be stored for a non-activated account"
        );

        // Case 4: password changed too recently, returns 429
        let now = flare::Time::now().to_utc().timestamp();
        let id_rl = uuid::Uuid::new_v4().to_string();
        let email_rl = format!("test+{}@babamul.example.com", id_rl);
        col.insert_one(&BabamulUser {
            id: id_rl.clone(),
            username: "ratelimitforgot".to_string(),
            email: email_rl.clone(),
            password_hash: bcrypt::hash("hunter22hunter22", 4).unwrap(),
            activation_code: None,
            is_activated: true,
            created_at: 0,
            kafka_credentials: vec![],
            tokens: vec![],
            password_reset_token_hash: None,
            password_reset_token_expires_at: None,
            // halfway through the cooldown window
            password_last_changed_at: Some(
                now - config.babamul.password_reset_cooldown_minutes as i64 * 30,
            ),
            identities: vec![],
            orcid_id: None,
            name: None,
            is_admin: false,
            acls: vec![],
        })
        .await
        .unwrap();

        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/forgot-password")
                .set_json(serde_json::json!({ "email": email_rl }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::TOO_MANY_REQUESTS,
            "forgot-password should return 429 when password was changed too recently"
        );
        let retry_after = resp
            .headers()
            .get("Retry-After")
            .expect("429 response must include a Retry-After header")
            .to_str()
            .unwrap()
            .parse::<i64>()
            .expect("Retry-After must be an integer number of seconds");
        let cooldown_secs = config.babamul.password_reset_cooldown_minutes as i64 * 60;
        assert!(
            retry_after > 0 && retry_after <= cooldown_secs,
            "Retry-After should be between 1 and {} seconds (configured cooldown), got {}",
            cooldown_secs,
            retry_after
        );
        // No reset token should have been written for this user
        let rl_user = col.find_one(doc! { "_id": &id_rl }).await.unwrap().unwrap();
        assert!(
            rl_user.password_reset_token_hash.is_none(),
            "no reset token should be stored when the cooldown is active"
        );

        col.delete_one(doc! { "_id": &id_activated }).await.unwrap();
        col.delete_one(doc! { "_id": &id_inactive }).await.unwrap();
        col.delete_one(doc! { "_id": &id_rl }).await.unwrap();
    }

    /// POST /babamul/reset-password
    #[actix_rt::test]
    async fn test_babamul_reset_password() {
        load_dotenv();
        let config = AppConfig::from_test_config().unwrap();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let app = test::init_service(
            App::new().service(
                web::scope("/babamul")
                    .app_data(web::Data::new(config.clone()))
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .app_data(web::Data::new(EmailService::new()))
                    .service(routes::babamul::post_babamul_forgot_password)
                    .service(routes::babamul::post_babamul_reset_password)
                    .service(routes::babamul::post_babamul_auth),
            ),
        )
        .await;

        let col: mongodb::Collection<BabamulUser> = database.collection("babamul_users");
        let now = flare::Time::now().to_utc().timestamp();

        let insert_user = |id: &str, email: &str, username: &str| BabamulUser {
            id: id.to_string(),
            username: username.to_string(),
            email: email.to_string(),
            password_hash: bcrypt::hash("pw12345678", 4).unwrap(),
            activation_code: None,
            is_activated: true,
            created_at: 0,
            kafka_credentials: vec![],
            tokens: vec![],
            password_reset_token_hash: None,
            password_reset_token_expires_at: None,
            password_last_changed_at: None,
            identities: vec![],
            orcid_id: None,
            name: None,
            is_admin: false,
            acls: vec![],
        };

        let mut ids_to_cleanup: Vec<String> = Vec::new();

        // Happy path
        let id = uuid::Uuid::new_v4().to_string();
        let email = format!("test+{}@babamul.example.com", id);
        let old_password = "oldpassword1234!";
        col.insert_one(&BabamulUser {
            password_hash: bcrypt::hash(old_password, 4).unwrap(),
            ..insert_user(&id, &email, "happypath")
        })
        .await
        .unwrap();
        ids_to_cleanup.push(id.clone());

        let raw_token = "happypathtokenXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX";
        set_reset_token(&database, &id, raw_token, now + 3600).await;

        let new_password = "NewPassword5678!";
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/reset-password")
                .set_json(serde_json::json!({
                    "email": email,
                    "token": raw_token,
                    "new_password": new_password
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "happy-path reset should succeed: {}",
            read_str_response(resp).await
        );
        let body = read_json_response(resp).await;
        assert!(body["message"]
            .as_str()
            .unwrap()
            .contains("reset successfully"));

        let updated = col.find_one(doc! { "_id": &id }).await.unwrap().unwrap();
        assert!(
            updated.password_reset_token_hash.is_none(),
            "token hash should be cleared"
        );
        assert!(
            updated.password_reset_token_expires_at.is_none(),
            "token expiry should be cleared"
        );
        assert!(
            !bcrypt::verify(old_password, &updated.password_hash).unwrap(),
            "old password should no longer work"
        );

        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/auth")
                .set_form(serde_json::json!({ "email": email, "password": new_password }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "login with new password should succeed"
        );
        assert!(read_json_response(resp).await["access_token"].is_string());

        // Invalid (wrong) token: 400
        let id2 = uuid::Uuid::new_v4().to_string();
        let email2 = format!("test+{}@babamul.example.com", id2);
        col.insert_one(insert_user(&id2, &email2, "invalidtok"))
            .await
            .unwrap();
        ids_to_cleanup.push(id2.clone());
        set_reset_token(
            &database,
            &id2,
            "correct_token_XXXXXXXXXXXXXXXXXXXXXXXXXXXXXX",
            now + 3600,
        )
        .await;

        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/reset-password")
                .set_json(serde_json::json!({
                    "email": email2,
                    "token": "this_is_the_wrong_token_XXXXXXXXXXXXXXXXXXXXXXXXX",
                    "new_password": "NewPassword5678!"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "wrong token must be rejected"
        );
        assert_eq!(
            read_json_response(resp).await["message"].as_str().unwrap(),
            "Invalid or expired password reset token",
            "wrong-token error must use the same generic message as wrong-email to prevent oracle attacks"
        );

        // Correct token but wrong email: 400
        let id3 = uuid::Uuid::new_v4().to_string();
        let email3 = format!("test+{}@babamul.example.com", id3);
        col.insert_one(insert_user(&id3, &email3, "wrongemail"))
            .await
            .unwrap();
        ids_to_cleanup.push(id3.clone());
        let token3 = "wrongemailtoken_XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX";
        set_reset_token(&database, &id3, token3, now + 3600).await;

        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/reset-password")
                .set_json(serde_json::json!({
                    "email": "someone_else@other.example.com",
                    "token": token3,
                    "new_password": "NewPassword5678!"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "correct token with wrong email must be rejected"
        );
        assert_eq!(
            read_json_response(resp).await["message"].as_str().unwrap(),
            "Invalid or expired password reset token",
            "wrong-email error must use the same generic message as wrong-token to prevent oracle attacks"
        );

        // Expired token: 400
        let id4 = uuid::Uuid::new_v4().to_string();
        let email4 = format!("test+{}@babamul.example.com", id4);
        col.insert_one(insert_user(&id4, &email4, "expiredtok"))
            .await
            .unwrap();
        ids_to_cleanup.push(id4.clone());
        let token4 = "expiredtoken_XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX";
        set_reset_token(&database, &id4, token4, now - 1).await; // already expired

        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/reset-password")
                .set_json(serde_json::json!({
                    "email": email4,
                    "token": token4,
                    "new_password": "NewPassword5678!"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "expired token must be rejected"
        );

        // Password changed too recently: 429
        let id_rl = uuid::Uuid::new_v4().to_string();
        let email_rl = format!("test+{}@babamul.example.com", id_rl);
        col.insert_one(&BabamulUser {
            password_last_changed_at: Some(
                now - config.babamul.password_reset_cooldown_minutes as i64 * 30,
            ), // halfway through the cooldown window
            ..insert_user(&id_rl, &email_rl, "ratelimit")
        })
        .await
        .unwrap();
        ids_to_cleanup.push(id_rl.clone());
        let token_rl = "ratelimittoken_XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX";
        set_reset_token(&database, &id_rl, token_rl, now + 3600).await;

        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/reset-password")
                .set_json(serde_json::json!({
                    "email": email_rl,
                    "token": token_rl,
                    "new_password": "NewPassword5678!"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::TOO_MANY_REQUESTS,
            "password changed too recently should return 429"
        );
        let retry_after = resp
            .headers()
            .get("Retry-After")
            .expect("429 response must include a Retry-After header")
            .to_str()
            .unwrap()
            .parse::<i64>()
            .expect("Retry-After must be an integer number of seconds");
        let cooldown_secs = config.babamul.password_reset_cooldown_minutes as i64 * 60;
        assert!(
            retry_after > 0 && retry_after <= cooldown_secs,
            "Retry-After should be between 1 and {} seconds (configured cooldown), got {}",
            cooldown_secs,
            retry_after
        );

        // Weak / non-complex passwords: 400
        let id5 = uuid::Uuid::new_v4().to_string();
        let email5 = format!("test+{}@babamul.example.com", id5);
        col.insert_one(insert_user(&id5, &email5, "weakpw"))
            .await
            .unwrap();
        ids_to_cleanup.push(id5.clone());
        let token5 = "tooshorttoken_XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX";
        set_reset_token(&database, &id5, token5, now + 3600).await;

        let weak_passwords = [
            ("", "empty"),
            ("short", "too short"),
            ("seven77", "too short"),
            ("alllowercase1!", "no uppercase"),
            ("ALLUPPERCASE1!", "no lowercase"),
            ("NoDigitsHere!", "no digit"),
            ("NoSpecialChar1", "no special character"),
            ("12345678", "no letters or special character"),
        ];
        for (pw, reason) in &weak_passwords {
            let resp = test::call_service(
                &app,
                test::TestRequest::post()
                    .uri("/babamul/reset-password")
                    .set_json(serde_json::json!({
                        "email": email5,
                        "token": token5,
                        "new_password": pw
                    }))
                    .to_request(),
            )
            .await;
            assert_eq!(
                resp.status(),
                StatusCode::BAD_REQUEST,
                "password '{}' should be rejected ({})",
                pw,
                reason
            );
        }

        // Token is single-use
        let id6 = uuid::Uuid::new_v4().to_string();
        let email6 = format!("test+{}@babamul.example.com", id6);
        col.insert_one(insert_user(&id6, &email6, "singleuse"))
            .await
            .unwrap();
        ids_to_cleanup.push(id6.clone());
        let token6 = "singleusetoken_XXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXXX";
        set_reset_token(&database, &id6, token6, now + 3600).await;

        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/reset-password")
                .set_json(serde_json::json!({
                    "email": email6,
                    "token": token6,
                    "new_password": "NewPw12345678!"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK, "first use should succeed");

        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/reset-password")
                .set_json(serde_json::json!({
                    "email": email6,
                    "token": token6,
                    "new_password": "AnotherNewPw5678!"
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "second use of consumed token must be rejected"
        );

        // Clean up all users created in this test
        for id in &ids_to_cleanup {
            col.delete_one(doc! { "_id": id }).await.unwrap();
        }
    }

    /// Google and ORCID configured, GitHub not: "configured" must differ from "known".
    fn oauth_test_config() -> AppConfig {
        let mut config = AppConfig::from_test_config().unwrap();
        config.babamul.webapp_url = Some("https://webapp.example.org".to_string());
        config.babamul.oauth.redirect_base_url = Some("https://api.example.org".to_string());
        config.babamul.oauth.google = boom::conf::OAuthProviderConfig {
            client_id: "google-client-id".to_string(),
            client_secret: "google-client-secret".to_string(),
        };
        config.babamul.oauth.orcid = boom::conf::OAuthProviderConfig {
            client_id: "orcid-client-id".to_string(),
            client_secret: "orcid-client-secret".to_string(),
        };
        // Cleared, not inherited: `from_test_config` overlays BOOM_ vars from a developer's .env.
        config.babamul.oauth.github = boom::conf::OAuthProviderConfig::default();
        // Pinned for the same reason: a locally closed deployment would fail every sign-up test.
        config.babamul.registration_enabled = true;
        config
    }

    /// A macro, not a function: `test::init_service` returns an opaque type.
    macro_rules! oauth_app {
        ($config:expr, $database:expr, $auth:expr) => {
            test::init_service(
                App::new().service(
                    web::scope("/babamul")
                        .app_data(web::Data::new($config))
                        .app_data(web::Data::new($database))
                        .app_data(web::Data::new($auth))
                        .app_data(web::Data::new(EmailService::new()))
                        .wrap(from_fn(babamul_auth_middleware))
                        .service(routes::babamul::oauth::get_oauth_providers)
                        .service(routes::babamul::oauth::get_oauth_start)
                        .service(routes::babamul::oauth::get_oauth_callback)
                        .service(routes::babamul::oauth::post_oauth_complete)
                        .service(routes::babamul::oauth::post_oauth_verify),
                ),
            )
            .await
        };
    }

    fn location_of<B>(resp: &actix_web::dev::ServiceResponse<B>) -> String {
        resp.headers()
            .get("Location")
            .expect("redirect response has no Location header")
            .to_str()
            .unwrap()
            .to_string()
    }

    /// Only fully configured providers are advertised: a rendered button must lead somewhere.
    #[actix_rt::test]
    async fn test_babamul_oauth_providers_lists_only_configured_providers() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        let app = oauth_app!(oauth_test_config(), database.clone(), auth_app_data.clone());
        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/babamul/oauth/providers")
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json_response(resp).await;
        let providers = body["data"].as_array().unwrap();
        let ids: Vec<&str> = providers
            .iter()
            .map(|p| p["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec!["google", "orcid"], "GitHub is not configured");
        assert_eq!(
            providers[0]["start_url"].as_str().unwrap(),
            "/babamul/oauth/google/start"
        );

        // No redirect base URL: nothing is advertised even though credentials are present.
        let mut config = oauth_test_config();
        config.babamul.oauth.redirect_base_url = None;
        let app = oauth_app!(config, database.clone(), auth_app_data);
        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/babamul/oauth/providers")
                .to_request(),
        )
        .await;
        let body = read_json_response(resp).await;
        assert!(body["data"].as_array().unwrap().is_empty());
    }

    /// Compose renders `${VAR:-}` as "", so `Some("")` is what an unset URL looks like here.
    #[actix_rt::test]
    async fn test_babamul_oauth_blank_urls_disable_the_feature() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();

        for (label, mutate) in [
            (
                "blank redirect_base_url",
                (|c: &mut AppConfig| c.babamul.oauth.redirect_base_url = Some("".to_string()))
                    as fn(&mut AppConfig),
            ),
            ("blank webapp_url", |c: &mut AppConfig| {
                c.babamul.webapp_url = Some("   ".to_string())
            }),
            ("missing webapp_url", |c: &mut AppConfig| {
                c.babamul.webapp_url = None
            }),
        ] {
            let mut config = oauth_test_config();
            mutate(&mut config);
            let app = oauth_app!(config, database.clone(), auth_app_data.clone());

            let resp = test::call_service(
                &app,
                test::TestRequest::get()
                    .uri("/babamul/oauth/providers")
                    .to_request(),
            )
            .await;
            let body = read_json_response(resp).await;
            assert!(
                body["data"].as_array().unwrap().is_empty(),
                "{}: no provider should be advertised",
                label
            );

            // And the button, if something rendered one anyway, leads nowhere.
            let resp = test::call_service(
                &app,
                test::TestRequest::get()
                    .uri("/babamul/oauth/google/start")
                    .to_request(),
            )
            .await;
            assert_eq!(
                resp.status(),
                StatusCode::NOT_FOUND,
                "{}: /start must refuse rather than mint state",
                label
            );
        }
    }

    /// Covers the redirect, the PKCE/state record, and unknown or disabled providers.
    #[actix_rt::test]
    async fn test_babamul_oauth_start_redirects_and_records_state() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let app = oauth_app!(oauth_test_config(), database.clone(), auth_app_data);

        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/babamul/oauth/google/start?redirect_to=/query")
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::FOUND);

        let location = url::Url::parse(&location_of(&resp)).unwrap();
        assert_eq!(location.host_str(), Some("accounts.google.com"));
        let params: HashMap<String, String> = location
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        assert_eq!(params["response_type"], "code");
        assert_eq!(params["client_id"], "google-client-id");
        assert_eq!(
            params["redirect_uri"],
            "https://api.example.org/babamul/oauth/google/callback"
        );
        assert_eq!(params["code_challenge_method"], "S256");
        assert!(!params["code_challenge"].is_empty());

        // The state must be persisted or the callback could never validate it.
        let states = database.collection::<mongodb::bson::Document>("babamul_oauth_states");
        let state = states
            .find_one(doc! { "_id": &params["state"] })
            .await
            .unwrap()
            .expect("start must persist the authorization state");
        assert_eq!(state.get_str("provider").unwrap(), "google");
        assert_eq!(state.get_str("redirect_to").unwrap(), "/query");
        assert!(!state.get_str("pkce_verifier").unwrap().is_empty());
        states
            .delete_one(doc! { "_id": &params["state"] })
            .await
            .unwrap();

        // An off-site redirect_to is dropped rather than honored.
        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/babamul/oauth/google/start?redirect_to=https://evil.example")
                .to_request(),
        )
        .await;
        let location = url::Url::parse(&location_of(&resp)).unwrap();
        let state_value = location
            .query_pairs()
            .find(|(k, _)| k == "state")
            .unwrap()
            .1
            .into_owned();
        let state = states
            .find_one(doc! { "_id": &state_value })
            .await
            .unwrap()
            .unwrap();
        assert!(
            state.get("redirect_to").is_none() || state.is_null("redirect_to"),
            "an absolute URL must not be stored as a post-login destination"
        );
        states
            .delete_one(doc! { "_id": &state_value })
            .await
            .unwrap();

        // Unknown and not-configured providers are both indistinguishable 404s.
        for provider in ["facebook", "github"] {
            let resp = test::call_service(
                &app,
                test::TestRequest::get()
                    .uri(&format!("/babamul/oauth/{}/start", provider))
                    .to_request(),
            )
            .await;
            assert_eq!(
                resp.status(),
                StatusCode::NOT_FOUND,
                "provider {} must not start a flow",
                provider
            );
        }
    }

    /// The callback is where CSRF and replay are stopped; the happy path needs a live provider.
    #[actix_rt::test]
    async fn test_babamul_oauth_callback_rejects_bad_state() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let app = oauth_app!(oauth_test_config(), database.clone(), auth_app_data);
        let states = database.collection::<mongodb::bson::Document>("babamul_oauth_states");

        // A state we never issued: the error comes back in the fragment, not a token.
        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/babamul/oauth/google/callback?code=abc&state=never-issued")
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::FOUND);
        let location = location_of(&resp);
        assert!(
            location.starts_with("https://webapp.example.org/oauth/callback#"),
            "unexpected redirect target: {}",
            location
        );
        assert!(location.contains("error="), "expected an error fragment");
        assert!(
            !location.contains("access_token="),
            "no token may be issued for an unknown state"
        );

        // Declining consent is reported, not treated as a failure to debug.
        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/babamul/oauth/google/callback?error=access_denied&state=x")
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::FOUND);
        assert!(location_of(&resp).contains("error="));

        // A state issued for one provider must not be redeemable at another's callback.
        let start = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/babamul/oauth/orcid/start")
                .to_request(),
        )
        .await;
        let state_value = url::Url::parse(&location_of(&start))
            .unwrap()
            .query_pairs()
            .find(|(k, _)| k == "state")
            .unwrap()
            .1
            .into_owned();
        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!(
                    "/babamul/oauth/google/callback?code=abc&state={}",
                    state_value
                ))
                .to_request(),
        )
        .await;
        assert!(location_of(&resp).contains("error="));
        // …and redeeming it consumed it, so a replay finds nothing.
        assert!(
            states
                .find_one(doc! { "_id": &state_value })
                .await
                .unwrap()
                .is_none(),
            "the state must be consumed even when the callback rejects it"
        );

        // An expired state is refused even though it exists.
        let start = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/babamul/oauth/google/start")
                .to_request(),
        )
        .await;
        let state_value = url::Url::parse(&location_of(&start))
            .unwrap()
            .query_pairs()
            .find(|(k, _)| k == "state")
            .unwrap()
            .1
            .into_owned();
        states
            .update_one(
                doc! { "_id": &state_value },
                doc! { "$set": { "expires_at": 1_i64 } },
            )
            .await
            .unwrap();
        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri(&format!(
                    "/babamul/oauth/google/callback?code=abc&state={}",
                    state_value
                ))
                .to_request(),
        )
        .await;
        assert!(location_of(&resp).contains("error="));
        states.delete_one(doc! { "_id": &state_value }).await.ok();
    }

    /// The OAuth routes are how a caller gets a token, so they must work without one.
    #[actix_rt::test]
    async fn test_babamul_oauth_routes_are_public() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let app = oauth_app!(oauth_test_config(), database.clone(), auth_app_data);

        // Delete only this state: the suite shares one database and runs concurrently.
        let mut minted_states: Vec<String> = Vec::new();

        for uri in [
            "/babamul/oauth/providers",
            "/babamul/oauth/google/start",
            "/babamul/oauth/google/callback?state=x&code=y",
        ] {
            let resp =
                test::call_service(&app, test::TestRequest::get().uri(uri).to_request()).await;
            assert_ne!(
                resp.status(),
                StatusCode::UNAUTHORIZED,
                "{} must not require authentication",
                uri
            );
            if uri.ends_with("/start") {
                let state = url::Url::parse(&location_of(&resp))
                    .unwrap()
                    .query_pairs()
                    .find(|(k, _)| k == "state")
                    .expect("/start redirect carries a state")
                    .1
                    .into_owned();
                minted_states.push(state);
            }
        }

        let states = database.collection::<mongodb::bson::Document>("babamul_oauth_states");
        for state in minted_states {
            states.delete_one(doc! { "_id": state }).await.ok();
        }
    }

    fn pending_identities(database: &Database) -> mongodb::Collection<mongodb::bson::Document> {
        database.collection("babamul_pending_identities")
    }

    /// With `code`, the ticket is past the email step: the real code is only ever mailed.
    async fn seed_pending_identity(
        database: &Database,
        subject: &str,
        email: Option<&str>,
        code: Option<&str>,
    ) -> String {
        let ticket = uuid::Uuid::new_v4().to_string();
        let now = flare::Time::now().to_utc().timestamp();
        let expires_at = now + 1800;
        let mut record = doc! {
            "_id": &ticket,
            "provider": "orcid",
            "subject": subject,
            "orcid_id": subject,
            "name": "A Researcher",
            "redirect_to": mongodb::bson::Bson::Null,
            "email": mongodb::bson::Bson::Null,
            "code_hash": mongodb::bson::Bson::Null,
            "code_expires_at": mongodb::bson::Bson::Null,
            "attempts": 0_i32,
            "created_at": now,
            "expires_at": expires_at,
            "expires_at_date": mongodb::bson::DateTime::from_millis(expires_at * 1000),
        };
        if let Some(email) = email {
            record.insert("email", email);
        }
        if let Some(code) = code {
            record.insert("code_hash", hash_token(code));
            record.insert("code_expires_at", expires_at);
        }
        pending_identities(database)
            .insert_one(record)
            .await
            .expect("Failed to seed pending identity");
        ticket
    }

    /// Covers ticket validation, email validation, and the code being stored only as a hash.
    #[actix_rt::test]
    async fn test_babamul_oauth_complete_records_a_hashed_code() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let app = oauth_app!(oauth_test_config(), database.clone(), auth_app_data);

        let orcid = "0000-0002-1825-0097";
        let ticket = seed_pending_identity(&database, orcid, None, None).await;
        let email = format!("test+{}@babamul.example.com", uuid::Uuid::new_v4());

        // Unknown ticket.
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/oauth/complete")
                .set_json(serde_json::json!({ "ticket": "nope", "email": email }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // Malformed email.
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/oauth/complete")
                .set_json(serde_json::json!({ "ticket": &ticket, "email": "not-an-email" }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // Happy path.
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/oauth/complete")
                .set_json(serde_json::json!({ "ticket": &ticket, "email": &email }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        let record = pending_identities(&database)
            .find_one(doc! { "_id": &ticket })
            .await
            .unwrap()
            .expect("ticket must survive until the code is confirmed");
        assert_eq!(record.get_str("email").unwrap(), email);
        assert!(
            !record.get_str("code_hash").unwrap().is_empty(),
            "the confirmation code must be stored hashed"
        );
        assert!(record.get_i64("code_expires_at").unwrap() > 0);

        // No account exists yet: an abandoned confirmation must leave nothing behind.
        let users: mongodb::Collection<BabamulUser> = database.collection("babamul_users");
        assert!(users
            .find_one(doc! { "email": &email })
            .await
            .unwrap()
            .is_none());

        pending_identities(&database)
            .delete_one(doc! { "_id": &ticket })
            .await
            .ok();
    }

    /// One sign-in must not become unlimited mail to whatever address the caller types.
    #[actix_rt::test]
    async fn test_babamul_oauth_complete_caps_code_sends() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let app = oauth_app!(oauth_test_config(), database.clone(), auth_app_data);

        let orcid = format!("0000-0002-{}", uuid::Uuid::new_v4().simple());
        let ticket = seed_pending_identity(&database, &orcid, None, None).await;

        let send = |email: String, ticket: String| {
            test::TestRequest::post()
                .uri("/babamul/oauth/complete")
                .set_json(serde_json::json!({ "ticket": ticket, "email": email }))
                .to_request()
        };
        let address = || format!("test+{}@babamul.example.com", uuid::Uuid::new_v4());

        // No `code_sends` field: a ticket minted before the cap existed must still work.
        for attempt in 1..=5 {
            let resp = test::call_service(&app, send(address(), ticket.clone())).await;
            assert_eq!(
                resp.status(),
                StatusCode::OK,
                "code send {} must be allowed",
                attempt
            );
        }

        let resp = test::call_service(&app, send(address(), ticket.clone())).await;
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);

        // The cap stops further mail; it does not invalidate a code already in hand.
        let record = pending_identities(&database)
            .find_one(doc! { "_id": &ticket })
            .await
            .unwrap()
            .expect("the cap must not burn the ticket");
        assert_eq!(record.get_i32("code_sends").unwrap(), 5);

        pending_identities(&database)
            .delete_one(doc! { "_id": &ticket })
            .await
            .ok();
    }

    /// POST /babamul/oauth/verify — new account
    #[actix_rt::test]
    async fn test_babamul_oauth_verify_creates_and_links_a_new_account() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let app = oauth_app!(oauth_test_config(), database.clone(), auth_app_data);

        let orcid = format!("0000-0002-{}", uuid::Uuid::new_v4().simple());
        let email = format!("test+{}@babamul.example.com", uuid::Uuid::new_v4());
        let code = "ABCD1234";
        let ticket = seed_pending_identity(&database, &orcid, Some(&email), Some(code)).await;

        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/oauth/verify")
                .set_json(serde_json::json!({ "ticket": &ticket, "code": code }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json_response(resp).await;
        assert!(
            body["access_token"].as_str().is_some_and(|t| !t.is_empty()),
            "confirming the code must sign the user in"
        );

        let users: mongodb::Collection<BabamulUser> = database.collection("babamul_users");
        let user = users
            .find_one(doc! { "email": &email })
            .await
            .unwrap()
            .expect("confirming the code must create the account");
        assert!(user.is_activated);
        assert_eq!(user.orcid_id.as_deref(), Some(orcid.as_str()));
        assert_eq!(user.identities.len(), 1);
        assert_eq!(user.identities[0].provider, "orcid");
        assert_eq!(user.identities[0].subject, orcid);
        assert!(
            !user.email.contains("@orcid.org"),
            "the account must use the real address the user confirmed"
        );

        // The ticket is single-use.
        assert!(pending_identities(&database)
            .find_one(doc! { "_id": &ticket })
            .await
            .unwrap()
            .is_none());
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/oauth/verify")
                .set_json(serde_json::json!({ "ticket": &ticket, "code": code }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        users.delete_one(doc! { "_id": &user.id }).await.ok();
    }

    /// Confirming the code proves mailbox control, so the identity may join an existing account.
    #[actix_rt::test]
    async fn test_babamul_oauth_verify_links_to_an_existing_account() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let app = oauth_app!(oauth_test_config(), database.clone(), auth_app_data);

        let users: mongodb::Collection<BabamulUser> = database.collection("babamul_users");
        let id = uuid::Uuid::new_v4().to_string();
        let email = format!("test+{}@babamul.example.com", id);
        users
            .insert_one(&BabamulUser {
                id: id.clone(),
                username: "existing".to_string(),
                email: email.clone(),
                password_hash: bcrypt::hash("hunter22hunter22", 4).unwrap(),
                activation_code: None,
                is_activated: true,
                created_at: 0,
                kafka_credentials: vec![],
                tokens: vec![],
                password_reset_token_hash: None,
                password_reset_token_expires_at: None,
                password_last_changed_at: None,
                identities: vec![],
                orcid_id: None,
                name: None,
                is_admin: false,
                acls: vec![],
            })
            .await
            .unwrap();

        let orcid = format!("0000-0003-{}", uuid::Uuid::new_v4().simple());
        let code = "WXYZ7890";
        let ticket = seed_pending_identity(&database, &orcid, Some(&email), Some(code)).await;

        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/oauth/verify")
                .set_json(serde_json::json!({ "ticket": &ticket, "code": code }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);

        // No second account: the identity attached to the one that was there.
        let matching = users
            .count_documents(doc! { "email": &email })
            .await
            .unwrap();
        assert_eq!(matching, 1, "linking must not create a duplicate account");

        let user = users.find_one(doc! { "_id": &id }).await.unwrap().unwrap();
        assert_eq!(user.identities.len(), 1);
        assert_eq!(user.identities[0].subject, orcid);
        assert_eq!(user.orcid_id.as_deref(), Some(orcid.as_str()));
        assert!(
            bcrypt::verify("hunter22hunter22", &user.password_hash).unwrap(),
            "linking must not disturb the existing password"
        );

        users.delete_one(doc! { "_id": &id }).await.ok();
    }

    /// Resolving by identity first is what stops one ORCID iD from linking to two users.
    #[actix_rt::test]
    async fn test_babamul_oauth_verify_keeps_one_identity_on_one_account() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let app = oauth_app!(oauth_test_config(), database.clone(), auth_app_data);

        let orcid = format!("0000-0005-{}", uuid::Uuid::new_v4().simple());
        let first_email = format!("test+{}@babamul.example.com", uuid::Uuid::new_v4());
        let second_email = format!("test+{}@babamul.example.com", uuid::Uuid::new_v4());
        let code = "SAME1234";

        let first = seed_pending_identity(&database, &orcid, Some(&first_email), Some(code)).await;
        let second =
            seed_pending_identity(&database, &orcid, Some(&second_email), Some(code)).await;

        for ticket in [&first, &second] {
            let resp = test::call_service(
                &app,
                test::TestRequest::post()
                    .uri("/babamul/oauth/verify")
                    .set_json(serde_json::json!({ "ticket": ticket, "code": code }))
                    .to_request(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK);
        }

        let users: mongodb::Collection<BabamulUser> = database.collection("babamul_users");
        let linked = users
            .count_documents(doc! {
                "identities": { "$elemMatch": { "provider": "orcid", "subject": &orcid } }
            })
            .await
            .unwrap();
        assert_eq!(
            linked, 1,
            "one ORCID iD must not end up attached to two accounts"
        );
        assert_eq!(
            users
                .count_documents(doc! { "email": &second_email })
                .await
                .unwrap(),
            0,
            "the second address must not mint a second account for the same identity"
        );

        users.delete_one(doc! { "email": &first_email }).await.ok();
    }

    /// Two accounts for the same person must not wear the same derived username.
    #[actix_rt::test]
    async fn test_babamul_oauth_verify_does_not_reuse_a_username() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let app = oauth_app!(oauth_test_config(), database.clone(), auth_app_data);

        // Both share a name, so they derive the same username. Only this test uses
        // it: the other OAuth tests' "A Researcher" accounts come and go mid-run.
        let name = format!("Researcher {}", uuid::Uuid::new_v4().simple());
        let emails: Vec<String> = (0..2)
            .map(|_| format!("test+{}@babamul.example.com", uuid::Uuid::new_v4()))
            .collect();
        for email in &emails {
            let subject = format!("0000-0006-{}", uuid::Uuid::new_v4().simple());
            let ticket =
                seed_pending_identity(&database, &subject, Some(email), Some("NAME1234")).await;
            pending_identities(&database)
                .update_one(doc! { "_id": &ticket }, doc! { "$set": { "name": &name } })
                .await
                .unwrap();
            let resp = test::call_service(
                &app,
                test::TestRequest::post()
                    .uri("/babamul/oauth/verify")
                    .set_json(serde_json::json!({ "ticket": &ticket, "code": "NAME1234" }))
                    .to_request(),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK);
        }

        let users: mongodb::Collection<BabamulUser> = database.collection("babamul_users");
        let mut usernames = Vec::new();
        for email in &emails {
            usernames.push(
                users
                    .find_one(doc! { "email": email })
                    .await
                    .unwrap()
                    .expect("account was created")
                    .username,
            );
        }
        assert_ne!(
            usernames[0], usernames[1],
            "the second account must not reuse the first account's username"
        );
        assert!(
            usernames[1].starts_with(&usernames[0]),
            "the numbered fallback should still be recognizable: {}",
            usernames[1]
        );

        for email in &emails {
            users.delete_one(doc! { "email": email }).await.ok();
        }
    }

    /// Closed to new registrations still lets existing accounts sign in and link a provider.
    #[actix_rt::test]
    async fn test_babamul_oauth_verify_honors_registration_enabled() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let mut config = oauth_test_config();
        config.babamul.registration_enabled = false;
        let app = oauth_app!(config, database.clone(), auth_app_data);

        let users: mongodb::Collection<BabamulUser> = database.collection("babamul_users");

        // Unknown address: nothing may be created.
        let stranger = format!("test+{}@babamul.example.com", uuid::Uuid::new_v4());
        let ticket = seed_pending_identity(
            &database,
            &format!("0000-0007-{}", uuid::Uuid::new_v4().simple()),
            Some(&stranger),
            Some("CLOSED12"),
        )
        .await;
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/oauth/verify")
                .set_json(serde_json::json!({ "ticket": &ticket, "code": "CLOSED12" }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            users
                .count_documents(doc! { "email": &stranger })
                .await
                .unwrap(),
            0,
            "a closed deployment must not create an account"
        );

        // An account that already exists still gets its identity linked.
        let id = uuid::Uuid::new_v4().to_string();
        let email = format!("test+{}@babamul.example.com", id);
        users
            .insert_one(&BabamulUser {
                id: id.clone(),
                username: format!("closed-{}", id),
                email: email.clone(),
                password_hash: bcrypt::hash("hunter22hunter22", 4).unwrap(),
                activation_code: None,
                is_activated: true,
                created_at: 0,
                kafka_credentials: vec![],
                tokens: vec![],
                password_reset_token_hash: None,
                password_reset_token_expires_at: None,
                password_last_changed_at: None,
                identities: vec![],
                orcid_id: None,
                name: None,
                is_admin: false,
                acls: vec![],
            })
            .await
            .unwrap();
        let subject = format!("0000-0008-{}", uuid::Uuid::new_v4().simple());
        let ticket =
            seed_pending_identity(&database, &subject, Some(&email), Some("CLOSED34")).await;
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/oauth/verify")
                .set_json(serde_json::json!({ "ticket": &ticket, "code": "CLOSED34" }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "an existing account must still be able to sign in"
        );
        let user = users.find_one(doc! { "_id": &id }).await.unwrap().unwrap();
        assert_eq!(user.identities.len(), 1);

        users.delete_one(doc! { "_id": &id }).await.ok();
    }

    /// POST /babamul/oauth/verify — brute-force guard
    #[actix_rt::test]
    async fn test_babamul_oauth_verify_caps_wrong_code_attempts() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let app = oauth_app!(oauth_test_config(), database.clone(), auth_app_data);

        let orcid = format!("0000-0004-{}", uuid::Uuid::new_v4().simple());
        let email = format!("test+{}@babamul.example.com", uuid::Uuid::new_v4());
        let ticket = seed_pending_identity(&database, &orcid, Some(&email), Some("RIGHT123")).await;

        for attempt in 1..=5 {
            let resp = test::call_service(
                &app,
                test::TestRequest::post()
                    .uri("/babamul/oauth/verify")
                    .set_json(serde_json::json!({ "ticket": &ticket, "code": "WRONG000" }))
                    .to_request(),
            )
            .await;
            assert_eq!(
                resp.status(),
                StatusCode::BAD_REQUEST,
                "attempt {} should be a plain rejection",
                attempt
            );
        }

        // The sixth try burns the ticket rather than letting it be ground down.
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/oauth/verify")
                .set_json(serde_json::json!({ "ticket": &ticket, "code": "WRONG000" }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(pending_identities(&database)
            .find_one(doc! { "_id": &ticket })
            .await
            .unwrap()
            .is_none());

        // Even the correct code is no good once the ticket is gone.
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/oauth/verify")
                .set_json(serde_json::json!({ "ticket": &ticket, "code": "RIGHT123" }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let users: mongodb::Collection<BabamulUser> = database.collection("babamul_users");
        assert!(
            users
                .find_one(doc! { "email": &email })
                .await
                .unwrap()
                .is_none(),
            "a failed confirmation must not leave an account behind"
        );
    }
    // ── MOC / skymap spatial search ─────────────────────────────────────────

    /// Read back `candidate.jd` for an alert already inserted into `<survey>_alerts`,
    /// so a MOC/skymap search's time window can be built around a real stored value
    /// instead of guessing the fixture's baked-in JD.
    async fn stored_candidate_jd(database: &Database, survey: &Survey, candid: i64) -> f64 {
        let collection: mongodb::Collection<mongodb::bson::Document> =
            database.collection(&format!("{}_alerts", survey));
        let doc = collection
            .find_one(doc! { "_id": candid })
            .await
            .unwrap()
            .expect("inserted alert should be present");
        doc.get_document("candidate")
            .unwrap()
            .get_f64("jd")
            .unwrap()
    }

    /// (ra_deg, dec_deg) of the highest-probability pixel with a valid distance fit
    /// in a BAYESTAR 3D skymap — a point squarely inside the map's high-credible-level
    /// volume. Mirrors the pixel-picking logic `boom::utils::moc`'s own unit tests use
    /// to validate `credible_volume_to_2d_moc`.
    fn peak_pixel_radec(skymap: &LIGO3dskymap) -> (f64, f64) {
        let best_row = skymap
            .prob
            .iter()
            .enumerate()
            .filter(|&(i, &p)| {
                p > 0.0
                    && skymap.distmu[i].is_finite()
                    && skymap.distsigma[i].is_finite()
                    && skymap.distsigma[i] > 0.0
                    && skymap.distnorm[i].is_finite()
                    && skymap.distnorm[i] > 0.0
            })
            .max_by(|a, b| a.1.partial_cmp(b.1).unwrap())
            .map(|(i, _)| i)
            .expect("no valid pixel found in BAYESTAR fixture");

        // Decode the UNIQ index: UNIQ = 4·4^order + ipix.
        let uniq = skymap.uniq[best_row];
        let order = ((63 - uniq.leading_zeros()) / 2 - 1) as u8;
        let ipix = uniq - (1u64 << (2 * order as u32 + 2));
        let (lon_rad, lat_rad) = cdshealpix::nested::center(order, ipix);
        (lon_rad.to_degrees(), lat_rad.to_degrees())
    }

    /// Test POST /babamul/surveys/{survey}/alerts/skymap-search — request validation.
    /// None of these cases require valid FITS bytes: every check they exercise
    /// (auth, time window, exactly-one-source, credible_level/limit bounds) runs
    /// before the endpoint ever decodes/parses the payload — including format
    /// auto-detection (2D vs. 3D BAYESTAR), which only happens once a
    /// `skymap_fits_base64` payload is actually parsed.
    #[actix_rt::test]
    async fn test_skymap_search_validation() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let test_user = TestUser::create(&database, &auth_app_data).await;

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .app_data(web::JsonConfig::default().limit(209_715_200))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::surveys::skymap_search_alerts),
            ),
        )
        .await;

        let auth_header = ("Authorization", format!("Bearer {}", test_user.token));

        // No auth header — babamul_auth_middleware returns Err (not an Ok(401
        // response)) for missing auth, so this must go through
        // try_call_service rather than call_service (which panics on Err).
        let resp = test::try_call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/surveys/ztf/alerts/skymap-search")
                .set_json(serde_json::json!({
                    "moc_fits_base64": "x",
                    "start_jd": 2460000.0,
                    "end_jd": 2460001.0,
                }))
                .to_request(),
        )
        .await;
        assert!(resp.is_err(), "should reject missing auth");
        assert_eq!(
            resp.err().unwrap().as_response_error().status_code(),
            StatusCode::UNAUTHORIZED
        );

        // end_jd <= start_jd
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/surveys/ztf/alerts/skymap-search")
                .insert_header(auth_header.clone())
                .set_json(serde_json::json!({
                    "moc_fits_base64": "x",
                    "start_jd": 2460001.0,
                    "end_jd": 2460000.0,
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "should reject end_jd <= start_jd"
        );

        // Time window > 7 days
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/surveys/ztf/alerts/skymap-search")
                .insert_header(auth_header.clone())
                .set_json(serde_json::json!({
                    "moc_fits_base64": "x",
                    "start_jd": 2460000.0,
                    "end_jd": 2460008.0,
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "should reject time window > 7 days"
        );

        // Neither moc_fits_base64 nor skymap_fits_base64
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/surveys/ztf/alerts/skymap-search")
                .insert_header(auth_header.clone())
                .set_json(serde_json::json!({
                    "start_jd": 2460000.0,
                    "end_jd": 2460001.0,
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "should reject request with no MOC/skymap source"
        );

        // Both moc_fits_base64 and skymap_fits_base64
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/surveys/ztf/alerts/skymap-search")
                .insert_header(auth_header.clone())
                .set_json(serde_json::json!({
                    "moc_fits_base64": "x",
                    "skymap_fits_base64": "y",
                    "start_jd": 2460000.0,
                    "end_jd": 2460001.0,
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "should reject both MOC and skymap sources provided together"
        );

        // credible_level only applies to skymap_fits_base64
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/surveys/ztf/alerts/skymap-search")
                .insert_header(auth_header.clone())
                .set_json(serde_json::json!({
                    "moc_fits_base64": "x",
                    "credible_level": 0.9,
                    "start_jd": 2460000.0,
                    "end_jd": 2460001.0,
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "should reject credible_level alongside a pre-built moc_fits_base64"
        );

        // limit = 0
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/surveys/ztf/alerts/skymap-search")
                .insert_header(auth_header.clone())
                .set_json(serde_json::json!({
                    "moc_fits_base64": "x",
                    "start_jd": 2460000.0,
                    "end_jd": 2460001.0,
                    "limit": 0,
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "should reject limit = 0"
        );

        // credible_level out of [0, 1], with a skymap_fits_base64 source
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/surveys/ztf/alerts/skymap-search")
                .insert_header(auth_header.clone())
                .set_json(serde_json::json!({
                    "skymap_fits_base64": "x",
                    "credible_level": 1.5,
                    "start_jd": 2460000.0,
                    "end_jd": 2460001.0,
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "should reject credible_level outside [0, 1]"
        );
    }

    /// Test POST /babamul/surveys/{survey}/alerts/skymap-search — a MOC covering too
    /// much sky (more covering cones than the endpoint's cap) is rejected rather
    /// than run as an enormous, expensive `$or` query.
    #[actix_rt::test]
    async fn test_skymap_search_rejects_oversized_moc() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let test_user = TestUser::create(&database, &auth_app_data).await;

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .app_data(web::JsonConfig::default().limit(209_715_200))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::surveys::skymap_search_alerts),
            ),
        )
        .await;

        // data/ls_footprint_moc.fits (Legacy Survey footprint) degrades to 596
        // covering cones — over the endpoint's 500-cone cap.
        let moc_bytes =
            std::fs::read("data/ls_footprint_moc.fits").expect("Failed to read footprint fixture");
        let moc_b64 = BASE64_STANDARD.encode(&moc_bytes);

        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/surveys/lsst/alerts/skymap-search")
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .set_json(serde_json::json!({
                    "moc_fits_base64": moc_b64,
                    "start_jd": 2460000.0,
                    "end_jd": 2460001.0,
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::BAD_REQUEST,
            "an oversized MOC should be rejected, got: {}",
            read_str_response(resp).await
        );
    }

    /// Test POST /babamul/surveys/{survey}/alerts/skymap-search with a plain 2D
    /// probability skymap (no DISTMU/DISTSIGMA/DISTNORM columns, so it must be
    /// auto-classified as 2D rather than 3D) — reproduces GRB 200524A /
    /// ZTF20abbiixp: the confirmed optical counterpart falls inside the Fermi GBM
    /// 90% credible region and outside the 5% region.
    #[actix_rt::test]
    async fn test_skymap_search_finds_counterpart_in_2d_skymap() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let test_user = TestUser::create(&database, &auth_app_data).await;

        boom::utils::db::initialize_survey_indexes(&Survey::Ztf, &database)
            .await
            .expect("Failed to initialize ZTF indexes");

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .app_data(web::JsonConfig::default().limit(209_715_200))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::surveys::skymap_search_alerts),
            ),
        )
        .await;

        // ZTF20abbiixp (AT2020kym) — the confirmed optical counterpart to GRB 200524A
        let counterpart_ra = 213.0430731_f64;
        let counterpart_dec = 60.9052795_f64;

        let mut alert_worker = ztf_alert_worker().await;
        let mut enrichment_worker = ZtfEnrichmentWorker::new(TEST_CONFIG_FILE, None)
            .await
            .unwrap();

        let (in_candid, in_object_id, _, _, in_bytes) =
            AlertRandomizer::new_randomized(Survey::Ztf)
                .ra(counterpart_ra)
                .dec(counterpart_dec)
                .get()
                .await;
        let status = alert_worker.process_alert(&in_bytes).await.unwrap();
        assert_eq!(status, ProcessAlertStatus::Added(in_candid));
        enrichment_worker
            .process_alerts(&[in_candid])
            .await
            .expect("Enrichment failed for counterpart alert");

        let jd = stored_candidate_jd(&database, &Survey::Ztf, in_candid).await;
        let skymap_bytes = std::fs::read("data/glg_healpix_all_bn200524211.fits")
            .expect("Failed to read GRB 200524A skymap fixture");
        let skymap_b64 = BASE64_STANDARD.encode(&skymap_bytes);

        // At 90% credible level: the counterpart should be found
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/surveys/ztf/alerts/skymap-search")
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .set_json(serde_json::json!({
                    "skymap_fits_base64": skymap_b64,
                    "credible_level": 0.9,
                    "start_jd": jd - 0.001,
                    "end_jd": jd + 0.001,
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "skymap-search should succeed (error: {})",
            read_str_response(resp).await
        );
        let body = read_json_response(resp).await;
        let results = body["data"].as_array().expect("data should be an array");
        let counterpart = results
            .iter()
            .find(|r| r["candid"].as_i64() == Some(in_candid));
        assert!(
            counterpart.is_some_and(|r| r["objectId"].as_str() == Some(in_object_id.as_str())),
            "ZTF20abbiixp should be found at 90% credible level"
        );
        assert!(
            counterpart.unwrap()["host_searched_prob_vol"].is_null(),
            "a plain 2D skymap (no DISTMU/DISTSIGMA/DISTNORM) should be auto-classified as 2D, \
             never populating host_searched_prob_vol"
        );

        // At 5% credible level: the counterpart should be excluded
        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/surveys/ztf/alerts/skymap-search")
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .set_json(serde_json::json!({
                    "skymap_fits_base64": skymap_b64,
                    "credible_level": 0.05,
                    "start_jd": jd - 0.001,
                    "end_jd": jd + 0.001,
                }))
                .to_request(),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json_response(resp).await;
        let results = body["data"].as_array().expect("data should be an array");
        assert!(
            !results
                .iter()
                .any(|r| r["candid"].as_i64() == Some(in_candid)),
            "ZTF20abbiixp should NOT be found at 5% credible level"
        );

        // Clean up
        drop_alert_from_collections(in_candid, &Survey::Ztf)
            .await
            .unwrap();
    }

    /// Test POST /babamul/surveys/{survey}/alerts/skymap-search with a real BAYESTAR
    /// skymap (carrying DISTMU/DISTSIGMA/DISTNORM, so it must be auto-classified as
    /// 3D) — finds an alert placed at its peak-density pixel (well inside the 90%
    /// credible volume) and excludes one at the antipodal sky position.
    #[actix_rt::test]
    async fn test_skymap_search_finds_alert_in_3d_credible_volume() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let test_user = TestUser::create(&database, &auth_app_data).await;

        boom::utils::db::initialize_survey_indexes(&Survey::Ztf, &database)
            .await
            .expect("Failed to initialize ZTF indexes");

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .app_data(web::JsonConfig::default().limit(209_715_200))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::surveys::skymap_search_alerts),
            ),
        )
        .await;

        let bayestar_path = "data/S240618ah_bayestar.fits";
        let bayestar_bytes = std::fs::read(bayestar_path).expect("Failed to read BAYESTAR fixture");
        let skymap = parse_3d_skymap(bayestar_path).expect("Failed to parse BAYESTAR fixture");
        let (in_ra, in_dec) = peak_pixel_radec(&skymap);

        let mut alert_worker = ztf_alert_worker().await;
        let mut enrichment_worker = ZtfEnrichmentWorker::new(TEST_CONFIG_FILE, None)
            .await
            .unwrap();

        let (in_candid, in_object_id, _, _, in_bytes) =
            AlertRandomizer::new_randomized(Survey::Ztf)
                .ra(in_ra)
                .dec(in_dec)
                .get()
                .await;
        let status = alert_worker.process_alert(&in_bytes).await.unwrap();
        assert_eq!(status, ProcessAlertStatus::Added(in_candid));
        enrichment_worker
            .process_alerts(&[in_candid])
            .await
            .expect("Enrichment failed for in-volume alert");

        // Antipodal sky position: well outside the map's credible region
        let (out_ra, out_dec) = ((in_ra + 180.0) % 360.0, -in_dec);
        let (out_candid, _, _, _, out_bytes) = AlertRandomizer::new_randomized(Survey::Ztf)
            .ra(out_ra)
            .dec(out_dec)
            .get()
            .await;
        let status = alert_worker.process_alert(&out_bytes).await.unwrap();
        assert_eq!(status, ProcessAlertStatus::Added(out_candid));
        enrichment_worker
            .process_alerts(&[out_candid])
            .await
            .expect("Enrichment failed for out-of-volume alert");

        let jd = stored_candidate_jd(&database, &Survey::Ztf, in_candid).await;
        let bayestar_b64 = BASE64_STANDARD.encode(&bayestar_bytes);

        let resp = test::call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/surveys/ztf/alerts/skymap-search")
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .set_json(serde_json::json!({
                    "skymap_fits_base64": bayestar_b64,
                    "credible_level": 0.9,
                    "start_jd": jd - 0.001,
                    "end_jd": jd + 0.001,
                }))
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "skymap-search should succeed (error: {})",
            read_str_response(resp).await
        );
        let body = read_json_response(resp).await;
        let results = body["data"].as_array().expect("data should be an array");

        let in_result = results
            .iter()
            .find(|r| r["candid"].as_i64() == Some(in_candid));
        assert!(
            in_result.is_some(),
            "peak-density alert should be inside the 90% credible volume"
        );
        let in_result = in_result.unwrap();
        assert_eq!(in_result["objectId"].as_str(), Some(in_object_id.as_str()));
        assert!(
            in_result["host_searched_prob_vol"].is_null(),
            "no NED cross-match was inserted, so host_searched_prob_vol should be null"
        );

        assert!(
            !results
                .iter()
                .any(|r| r["candid"].as_i64() == Some(out_candid)),
            "antipodal alert should NOT be inside the credible volume"
        );

        // Clean up
        drop_alert_from_collections(in_candid, &Survey::Ztf)
            .await
            .unwrap();
        drop_alert_from_collections(out_candid, &Survey::Ztf)
            .await
            .unwrap();
    }

    /// POST /babamul/stats/refresh — drops the cached stats for the range, then rate-limits.
    #[actix_rt::test]
    async fn test_babamul_stats_refresh_drops_the_cached_range() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let user = TestUser::create(&database, &auth_app_data).await;
        let app = test::init_service(
            App::new().service(
                web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::stats::post_stats_refresh),
            ),
        )
        .await;

        let stats: mongodb::Collection<mongodb::bson::Document> = database.collection("stats");
        stats
            .delete_one(doc! { "_id": "stats_refresh" })
            .await
            .unwrap();
        for (id, date) in [
            ("nightly_stats_ZTF_2024-06-10", "2024-06-10"),
            ("nightly_stats_ZTF_2024-07-20", "2024-07-20"),
        ] {
            stats
                .replace_one(doc! { "_id": id }, doc! { "_id": id, "date": date })
                .upsert(true)
                .await
                .unwrap();
        }
        for id in ["collection_stats", "babamul_kafka_topics"] {
            stats
                .replace_one(doc! { "_id": id }, doc! { "_id": id })
                .upsert(true)
                .await
                .unwrap();
        }

        let refresh = |start: &str| {
            test::TestRequest::post()
                .uri(&format!(
                    "/babamul/stats/refresh?start_date={}&end_date=2024-06-30",
                    start
                ))
                .insert_header(("Authorization", format!("Bearer {}", user.token)))
                .to_request()
        };

        // The stats are public to read, but only a signed-in account can pay for a
        // recount. The middleware rejects with an `Err`, hence `try_call_service`.
        let resp = test::try_call_service(
            &app,
            test::TestRequest::post()
                .uri("/babamul/stats/refresh?start_date=2024-06-01&end_date=2024-06-30")
                .to_request(),
        )
        .await;
        assert_eq!(
            resp.err().unwrap().as_response_error().status_code(),
            StatusCode::UNAUTHORIZED
        );

        // Too long a range would recount hundreds of nights, so it is refused
        // before the cooldown is claimed.
        let resp = test::call_service(&app, refresh("2023-06-30")).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let resp = test::call_service(&app, refresh("2024-06-01")).await;
        assert_eq!(resp.status(), StatusCode::OK);

        for id in [
            "nightly_stats_ZTF_2024-06-10",
            "collection_stats",
            "babamul_kafka_topics",
        ] {
            assert!(
                stats.find_one(doc! { "_id": id }).await.unwrap().is_none(),
                "{} should have been dropped",
                id
            );
        }
        assert!(
            stats
                .find_one(doc! { "_id": "nightly_stats_ZTF_2024-07-20" })
                .await
                .unwrap()
                .is_some(),
            "a night outside the range should keep its cached count"
        );

        // The recount is expensive, so a second refresh has to wait out the cooldown.
        let resp = test::call_service(&app, refresh("2024-06-01")).await;
        assert_eq!(resp.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(resp.headers().get("Retry-After").is_some());

        stats
            .delete_many(
                doc! { "_id": { "$in": ["nightly_stats_ZTF_2024-07-20", "stats_refresh"] } },
            )
            .await
            .unwrap();
    }

    /// The public collection stats endpoint lists only what it is meant to: no
    /// watchlist, even configured as a crossmatch catalog, and no survey
    /// collection outside the named alert ones.
    #[actix_rt::test]
    async fn test_babamul_collection_stats_lists_only_public_collections() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let mut config = AppConfig::from_test_config().unwrap();

        let suffix = uuid::Uuid::new_v4().simple().to_string();
        let watchlist_name = format!("watchlist_stats_{}", suffix);
        let catalog_name = format!("catalog_stats_{}", suffix);
        let scratch_name = format!("ZTF_scratch_{}", suffix);
        for name in [&watchlist_name, &catalog_name, &scratch_name] {
            database
                .collection::<mongodb::bson::Document>(name)
                .insert_one(doc! { "ra": 0.0, "dec": 0.0 })
                .await
                .unwrap();
        }
        let xmatch = |name: &str| boom::conf::CatalogXmatchConfig {
            catalog: name.to_string(),
            radius: boom::conf::arcsec_to_radians(2.0),
            projection: doc! { "_id": 1 },
            ..Default::default()
        };
        config.crossmatch.insert(
            Survey::Ztf,
            vec![xmatch(&watchlist_name), xmatch(&catalog_name)],
        );

        let app = test::init_service(
            App::new().service(
                web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(config))
                    .service(routes::babamul::stats::get_collection_stats),
            ),
        )
        .await;

        let req = test::TestRequest::get()
            .uri("/babamul/stats/collections")
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let resp = read_json_response(resp).await;
        let names = resp["data"]["collections"]
            .as_array()
            .unwrap()
            .iter()
            .map(|c| c["name"].as_str().unwrap().to_string())
            .collect::<Vec<_>>();
        assert!(names.contains(&catalog_name));
        assert!(!names.contains(&watchlist_name));
        assert!(!names.contains(&scratch_name));

        for name in [&watchlist_name, &catalog_name, &scratch_name] {
            database
                .collection::<mongodb::bson::Document>(name)
                .drop()
                .await
                .unwrap();
        }
    }

    #[actix_rt::test]
    async fn test_babamul_stats_show_winter_and_private_ztf_counts_to_everyone() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let config = AppConfig::from_test_config().unwrap();
        let plain = TestUser::create(&database, &auth_app_data).await;

        let night = chrono::NaiveDate::from_ymd_opt(2018, 1, 1).unwrap()
            + chrono::Duration::days((uuid::Uuid::new_v4().as_u128() % 2500) as i64);
        let mut alerts = Vec::new();
        for (survey, id) in [
            (
                Survey::Ztf,
                mongodb::bson::Bson::Int64((uuid::Uuid::new_v4().as_u128() as i64).abs()),
            ),
            (Survey::Winter, uuid::Uuid::new_v4().to_string().into()),
        ] {
            let (start_jd, _) = survey.night_jd_window(&night);
            database
                .collection::<mongodb::bson::Document>(&format!("{}_alerts", survey))
                .insert_one(
                    doc! { "_id": &id, "candidate": { "jd": start_jd + 0.25, "programid": 2 } },
                )
                .await
                .unwrap();
            alerts.push((survey, id));
        }

        let app = test::init_service(
            App::new().service(
                web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data))
                    .app_data(web::Data::new(config))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::stats::get_nightly_stats)
                    .service(routes::babamul::stats::get_collection_stats),
            ),
        )
        .await;

        let date = night.format("%Y-%m-%d");
        for token in [None, Some("invalid"), Some(plain.token.as_str())] {
            let get = |uri: String| {
                let req = test::TestRequest::get().uri(&uri);
                match token {
                    Some(token) => {
                        req.insert_header(("Authorization", format!("Bearer {}", token)))
                    }
                    None => req,
                }
                .to_request()
            };

            let resp = test::call_service(
                &app,
                get(format!(
                    "/babamul/stats/nightly?start_date={date}&end_date={date}"
                )),
            )
            .await;
            assert_eq!(resp.status(), StatusCode::OK);
            let body = read_json_response(resp).await;
            let stats = &body["data"][0];
            assert!(stats["ztf_private"].as_u64().unwrap() >= 1, "{token:?}");
            assert!(stats["winter"].as_u64().unwrap() >= 1, "{token:?}");
            assert_eq!(
                stats["windows"]["winter"]["start"],
                serde_json::json!(Survey::Winter.night_window(&night).0),
                "{token:?}"
            );

            let resp =
                test::call_service(&app, get("/babamul/stats/collections".to_string())).await;
            assert_eq!(resp.status(), StatusCode::OK);
            let body = read_json_response(resp).await;
            let names = body["data"]["collections"]
                .as_array()
                .unwrap()
                .iter()
                .map(|c| c["name"].as_str().unwrap())
                .collect::<Vec<_>>();
            assert!(names.contains(&"WINTER_alerts"), "{token:?}");
        }

        for (survey, id) in alerts {
            database
                .collection::<mongodb::bson::Document>(&format!("{}_alerts", survey))
                .delete_one(doc! { "_id": id })
                .await
                .unwrap();
        }
    }

    #[actix_rt::test]
    async fn test_get_track_keeps_only_public_detections() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let test_user = TestUser::create(&database, &auth_app_data).await;

        let base = (uuid::Uuid::new_v4().as_u128() as i64).abs() / 16;
        let mixed = [base, base + 1, base + 2, base + 3];
        let private = [base + 4, base + 5];
        let alerts = database.collection::<mongodb::bson::Document>("ZTF_alerts");
        for (candid, programid) in mixed
            .iter()
            .zip([1, 1, 2, 2])
            .chain(private.iter().zip([2, 2]))
        {
            alerts
                .insert_one(doc! { "_id": candid, "candidate": { "programid": programid } })
                .await
                .unwrap();
        }
        let mut ids = Vec::new();
        for members in [&mixed[..], &private[..]] {
            let jds: Vec<f64> = (0..members.len()).map(|k| 2460000.0 + k as f64).collect();
            let members: Vec<(Survey, i64)> = members.iter().map(|&id| (Survey::Ztf, id)).collect();
            let plan = plan_upsert(&database, &members, &jds, &[], None, None, None, None)
                .await
                .unwrap();
            ids.push(commit_upsert(&database, plan).await.unwrap().track.id);
        }

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::surveys::get_track),
            ),
        )
        .await;

        let req = test::TestRequest::get()
            .uri(&format!("/babamul/surveys/ztf/tracks/{}", ids[0]))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should retrieve the mixed track: {}",
            read_str_response(resp).await
        );
        let body = read_json_response(resp).await;
        let members: Vec<i64> = body["data"]["members"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m.as_i64().unwrap())
            .collect();
        assert_eq!(members, vec![mixed[0], mixed[1]]);
        assert_eq!(body["data"]["n_detections"].as_i64().unwrap(), 2);
        assert_eq!(body["data"]["n_nights"].as_i64().unwrap(), 2);
        assert_eq!(body["data"]["last_jd"].as_f64().unwrap(), 2460001.0);

        let req = test::TestRequest::get()
            .uri(&format!("/babamul/surveys/ztf/tracks/{}", ids[1]))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "A track with no public detection should not be served"
        );

        let all: Vec<i64> = mixed.iter().chain(private.iter()).copied().collect();
        alerts
            .delete_many(doc! { "_id": { "$in": &all } })
            .await
            .unwrap();
        database
            .collection::<mongodb::bson::Document>(TRACKS_COLLECTION)
            .delete_many(doc! { "_id": { "$in": &ids } })
            .await
            .unwrap();
    }

    #[actix_rt::test]
    async fn test_babamul_admin_manages_user_access() {
        let _demoting = DEMOTION_LOCK.lock().await;
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let admin = TestUser::create(&database, &auth_app_data).await;
        let user = TestUser::create(&database, &auth_app_data).await;
        let users: mongodb::Collection<BabamulUser> = database.collection("babamul_users");
        users
            .update_one(
                doc! { "_id": &admin.user.id },
                doc! { "$set": { "is_admin": true } },
            )
            .await
            .unwrap();

        let app = test::init_service(
            App::new().service(
                web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::get_babamul_profile)
                    .service(routes::babamul::admin::get_admin_users)
                    .service(routes::babamul::admin::patch_admin_user),
            ),
        )
        .await;

        let list = |token: &str| {
            test::TestRequest::get()
                .uri(&format!(
                    "/babamul/admin/users?search={}",
                    user.user.email.replace('+', "%2B")
                ))
                .insert_header(("Authorization", format!("Bearer {}", token)))
                .to_request()
        };
        let patch = |token: &str, id: &str, body: serde_json::Value| {
            test::TestRequest::patch()
                .uri(&format!("/babamul/admin/users/{}", id))
                .insert_header(("Authorization", format!("Bearer {}", token)))
                .set_json(body)
                .to_request()
        };

        let resp = test::call_service(&app, list(&user.token)).await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);
        let resp = test::call_service(
            &app,
            patch(
                &user.token,
                &user.user.id,
                serde_json::json!({ "is_admin": true }),
            ),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::FORBIDDEN);

        let resp = test::call_service(&app, list(&admin.token)).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json_response(resp).await;
        assert_eq!(body["data"]["total"], 1);
        assert_eq!(body["data"]["users"][0]["id"], user.user.id.as_str());
        assert_eq!(body["data"]["users"][0]["is_admin"], false);
        assert_eq!(
            body["data"]["available_acls"],
            serde_json::json!(["decam", "winter", "ztf_partnership", "ztf_caltech"])
        );

        let resp = test::call_service(
            &app,
            patch(
                &admin.token,
                &user.user.id,
                serde_json::json!({ "is_admin": true, "acls": ["ztf_caltech", "winter", "ztf_partnership", "winter"] }),
            ),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json_response(resp).await;
        assert_eq!(body["data"]["is_admin"], true);
        assert_eq!(
            body["data"]["acls"],
            serde_json::json!(["winter", "ztf_partnership", "ztf_caltech"])
        );

        let resp = test::call_service(
            &app,
            test::TestRequest::get()
                .uri("/babamul/profile")
                .insert_header(("Authorization", format!("Bearer {}", user.token)))
                .to_request(),
        )
        .await;
        let body = read_json_response(resp).await;
        assert_eq!(body["data"]["is_admin"], true);
        assert_eq!(
            body["data"]["acls"],
            serde_json::json!(["winter", "ztf_partnership", "ztf_caltech"])
        );

        let resp = test::call_service(
            &app,
            patch(
                &admin.token,
                &admin.user.id,
                serde_json::json!({ "is_admin": false }),
            ),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let resp = test::call_service(
            &app,
            patch(
                &admin.token,
                &user.user.id,
                serde_json::json!({ "acls": ["nope"] }),
            ),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let resp = test::call_service(
            &app,
            patch(
                &admin.token,
                &user.user.id,
                serde_json::json!({ "acls": ["ztf_caltech"] }),
            ),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let resp = test::call_service(
            &app,
            patch(&admin.token, "missing", serde_json::json!({ "acls": [] })),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        let stored = users
            .find_one(doc! { "_id": &user.user.id })
            .await
            .unwrap()
            .unwrap();
        assert!(stored.is_admin);
        assert_eq!(
            stored.acls,
            vec![
                routes::babamul::BabamulAcl::Winter,
                routes::babamul::BabamulAcl::ZtfPartnership,
                routes::babamul::BabamulAcl::ZtfCaltech
            ]
        );
    }

    /// An ACL edit applies as a delta, so a second admin editing the same user
    /// does not revert the first one's change.
    ///
    /// The whole-list form is still accepted and is still last-write-wins; what
    /// this covers is that the delta form keeps what it was not asked about.
    #[actix_rt::test]
    async fn test_babamul_admin_acl_edits_apply_as_a_delta() {
        let _demoting = DEMOTION_LOCK.lock().await;
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let admin = TestUser::create(&database, &auth_app_data).await;
        let user = TestUser::create(&database, &auth_app_data).await;
        let users: mongodb::Collection<BabamulUser> = database.collection("babamul_users");
        users
            .update_one(
                doc! { "_id": &admin.user.id },
                doc! { "$set": { "is_admin": true } },
            )
            .await
            .unwrap();

        let app = test::init_service(
            App::new().service(
                web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::admin::patch_admin_user),
            ),
        )
        .await;

        let patch = |id: &str, body: serde_json::Value| {
            test::TestRequest::patch()
                .uri(&format!("/babamul/admin/users/{}", id))
                .insert_header(("Authorization", format!("Bearer {}", admin.token)))
                .set_json(body)
                .to_request()
        };
        let acls_of = |resp_body: &serde_json::Value| resp_body["data"]["acls"].clone();

        // Somebody else grants partnership access while this admin's page still
        // shows an empty row.
        users
            .update_one(
                doc! { "_id": &user.user.id },
                doc! { "$set": { "acls": ["ztf_partnership"] } },
            )
            .await
            .unwrap();

        let resp = test::call_service(
            &app,
            patch(
                &user.user.id,
                serde_json::json!({ "grant_acls": ["winter"] }),
            ),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json_response(resp).await;
        assert_eq!(
            acls_of(&body),
            serde_json::json!(["winter", "ztf_partnership"]),
            "granting WINTER must not revert the partnership grant it never saw"
        );

        // Granting Caltech access brings the partnership access it requires.
        let resp = test::call_service(
            &app,
            patch(
                &user.user.id,
                serde_json::json!({ "grant_acls": ["ztf_caltech"] }),
            ),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            acls_of(&read_json_response(resp).await),
            serde_json::json!(["winter", "ztf_partnership", "ztf_caltech"])
        );

        // Revoking it takes the Caltech access that depends on it, rather than
        // refusing over a combination the caller did not ask for.
        let resp = test::call_service(
            &app,
            patch(
                &user.user.id,
                serde_json::json!({ "revoke_acls": ["ztf_partnership"] }),
            ),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(
            acls_of(&read_json_response(resp).await),
            serde_json::json!(["winter"])
        );

        // Replacing the list and editing it mean different things when two
        // admins edit at once, so one request may not ask for both.
        let resp = test::call_service(
            &app,
            patch(
                &user.user.id,
                serde_json::json!({ "acls": [], "grant_acls": ["winter"] }),
            ),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let resp = test::call_service(
            &app,
            patch(
                &user.user.id,
                serde_json::json!({ "grant_acls": ["winter"], "revoke_acls": ["winter"] }),
            ),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        let resp = test::call_service(
            &app,
            patch("missing", serde_json::json!({ "grant_acls": ["winter"] })),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        // Demoting one of several admins is an ordinary edit; only the last one
        // is refused, and the count is deployment-wide so this suite -- which
        // shares a database -- cannot assert that case.
        users
            .update_one(
                doc! { "_id": &user.user.id },
                doc! { "$set": { "is_admin": true } },
            )
            .await
            .unwrap();
        let resp = test::call_service(
            &app,
            patch(&user.user.id, serde_json::json!({ "is_admin": false })),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(read_json_response(resp).await["data"]["is_admin"], false);

        let stored = users
            .find_one(doc! { "_id": &user.user.id })
            .await
            .unwrap()
            .unwrap();
        assert!(!stored.is_admin);
        assert_eq!(stored.acls, vec![routes::babamul::BabamulAcl::Winter]);
    }

    /// The two protections that are only protections if they actually bite.
    ///
    /// Each of these fails if the guard it covers is removed, which the
    /// delta-semantics test above does not: that one interleaves its competing
    /// write before the request, so the handler's first read already sees it.
    #[actix_rt::test]
    async fn test_babamul_admin_guards_bite() {
        let _demoting = DEMOTION_LOCK.lock().await;
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let admin = TestUser::create(&database, &auth_app_data).await;
        let user = TestUser::create(&database, &auth_app_data).await;
        let users: mongodb::Collection<BabamulUser> = database.collection("babamul_users");
        users
            .update_one(
                doc! { "_id": &admin.user.id },
                doc! { "$set": { "is_admin": true } },
            )
            .await
            .unwrap();

        let app = test::init_service(
            App::new().service(
                web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::admin::patch_admin_user),
            ),
        )
        .await;

        let patch = |id: &str, body: serde_json::Value| {
            test::TestRequest::patch()
                .uri(&format!("/babamul/admin/users/{}", id))
                .insert_header(("Authorization", format!("Bearer {}", admin.token)))
                .set_json(body)
                .to_request()
        };

        // An account from before the acls field existed has no acls at all,
        // and MongoDB does not consider a missing field equal to []. Matching
        // only [] in the compare-and-swap would make every delta against one
        // of these exhaust its retries and return a conflict nothing could
        // resolve.
        users
            .update_one(
                doc! { "_id": &user.user.id },
                doc! { "$unset": { "acls": "" } },
            )
            .await
            .unwrap();
        let resp = test::call_service(
            &app,
            patch(
                &user.user.id,
                serde_json::json!({ "grant_acls": ["winter"] }),
            ),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "a delta has to reach an account whose acls field was never written"
        );
        assert_eq!(
            read_json_response(resp).await["data"]["acls"],
            serde_json::json!(["winter"])
        );

        // Granting Caltech access while revoking the partnership access it
        // requires asks for a state that cannot exist. It passed the overlap
        // check and the interlock then removed the Caltech access the request
        // had just asked to grant, reporting success.
        let resp = test::call_service(
            &app,
            patch(
                &user.user.id,
                serde_json::json!({
                    "grant_acls": ["ztf_caltech"],
                    "revoke_acls": ["ztf_partnership"],
                }),
            ),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // Demotions are serialized by a lock, because "at least one admin
        // remains" spans documents: counting and then writing without one
        // lets two admins demote each other down to zero. Held here by hand,
        // which is what another API instance mid-demotion looks like.
        let locks = database.collection::<mongodb::bson::Document>("locks");
        let held_until = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs_f64()
            + 30.0;
        users
            .update_one(
                doc! { "_id": &user.user.id },
                doc! { "$set": { "is_admin": true } },
            )
            .await
            .unwrap();
        locks
            .update_one(
                doc! { "_id": "babamul_admin_demotion" },
                doc! { "$set": { "expires_at": held_until, "token": mongodb::bson::oid::ObjectId::new() } },
            )
            .upsert(true)
            .await
            .unwrap();

        let resp = test::call_service(
            &app,
            patch(&user.user.id, serde_json::json!({ "is_admin": false })),
        )
        .await;
        assert_eq!(
            resp.status(),
            StatusCode::CONFLICT,
            "a demotion must not proceed while another one holds the lock"
        );
        assert!(
            users
                .find_one(doc! { "_id": &user.user.id })
                .await
                .unwrap()
                .unwrap()
                .is_admin
        );

        // Released, and the same demotion goes through -- so the 409 above was
        // the lock and not something else refusing.
        locks
            .update_one(
                doc! { "_id": "babamul_admin_demotion" },
                doc! { "$set": { "expires_at": 0.0 } },
            )
            .await
            .unwrap();
        let resp = test::call_service(
            &app,
            patch(&user.user.id, serde_json::json!({ "is_admin": false })),
        )
        .await;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(read_json_response(resp).await["data"]["is_admin"], false);
    }

    /// Test GET /babamul/surveys/ztf/villar-fit
    #[actix_rt::test]
    async fn test_get_villar_fit() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let test_user = TestUser::create(&database, &auth_app_data).await;

        let mut alert_worker = ztf_alert_worker().await;
        let (candid, object_id, _, _, bytes_content) =
            AlertRandomizer::new_randomized(Survey::Ztf).get().await;
        let status = alert_worker.process_alert(&bytes_content).await.unwrap();
        assert_eq!(status, ProcessAlertStatus::Added(candid));
        let mut enrichment_worker = ZtfEnrichmentWorker::new(TEST_CONFIG_FILE, None)
            .await
            .unwrap();
        let result = enrichment_worker.process_alerts(&[candid]).await;
        assert!(result.is_ok(), "Enrichment failed: {:?}", result.err());

        // Simulate what the GPU-enabled enrichment worker writes, since the
        // `gpu` feature isn't necessarily enabled for this test run.
        let alert_collection: mongodb::Collection<mongodb::bson::Document> =
            database.collection("ZTF_alerts");
        alert_collection
            .update_one(
                doc! { "_id": candid },
                doc! { "$set": {
                    "villar_fit.reduced_chi2": 1.23,
                    "villar_fit.peak_mag": 16.58,
                    "villar_fit.t_peak": 2460512.75,
                    "villar_fit.A_ZTF_g": 4.56,
                    "villar_fit.A_ZTF_r": f64::NAN,
                }},
            )
            .await
            .expect("Failed to set villar_fit");

        let app = test::init_service(
            App::new().service(
                actix_web::web::scope("/babamul")
                    .app_data(web::Data::new(database.clone()))
                    .app_data(web::Data::new(auth_app_data.clone()))
                    .wrap(from_fn(babamul_auth_middleware))
                    .service(routes::babamul::surveys::get_villar_fit),
            ),
        )
        .await;

        // Lookup by candid
        let req = test::TestRequest::get()
            .uri(&format!(
                "/babamul/surveys/ztf/villar-fit?candid={}",
                candid
            ))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should successfully retrieve villar fit by candid (error: {})",
            read_str_response(resp).await
        );
        let body = read_json_response(resp).await;
        assert_eq!(body["data"]["candid"].as_i64().unwrap(), candid);
        assert_eq!(body["data"]["reduced_chi2"].as_f64().unwrap(), 1.23);
        assert_eq!(body["data"]["peak_mag"].as_f64().unwrap(), 16.58);
        assert!(
            body["data"]["params"].get("peak_mag").is_none(),
            "peak_mag is not a model parameter"
        );
        assert_eq!(body["data"]["t_peak"].as_f64().unwrap(), 2460512.75);
        assert!(
            body["data"]["params"].get("t_peak").is_none(),
            "t_peak is not a model parameter"
        );
        assert_eq!(body["data"]["params"]["A_ZTF_g"].as_f64().unwrap(), 4.56);
        assert!(
            body["data"]["params"]["A_ZTF_r"].is_null(),
            "NaN values should serialize to null"
        );

        // Lookup by objectId
        let req = test::TestRequest::get()
            .uri(&format!(
                "/babamul/surveys/ztf/villar-fit?objectId={}&which=last",
                object_id
            ))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::OK,
            "Should successfully retrieve villar fit by objectId (error: {})",
            read_str_response(resp).await
        );
        let body = read_json_response(resp).await;
        assert_eq!(body["data"]["candid"].as_i64().unwrap(), candid);

        // A newer alert for the same object that hasn't been fitted yet must not
        // hide the fit of the older one.
        let unfitted_candid = candid + 1;
        alert_collection
            .insert_one(doc! {
                "_id": unfitted_candid,
                "objectId": &object_id,
                "candidate": { "jd": 9_999_999.0, "programid": 1, "magpsf": 15.0 },
            })
            .await
            .expect("Failed to insert unfitted alert");
        let req = test::TestRequest::get()
            .uri(&format!(
                "/babamul/surveys/ztf/villar-fit?objectId={}&which=last",
                object_id
            ))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json_response(resp).await;
        assert_eq!(
            body["data"]["candid"].as_i64().unwrap(),
            candid,
            "objectId lookup should skip alerts without a villar_fit"
        );
        alert_collection
            .delete_one(doc! { "_id": unfitted_candid })
            .await
            .expect("Failed to delete unfitted alert");

        // Unsupported survey
        let req = test::TestRequest::get()
            .uri(&format!(
                "/babamul/surveys/lsst/villar-fit?candid={}",
                candid
            ))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);

        // Non-existent candid
        let req = test::TestRequest::get()
            .uri("/babamul/surveys/ztf/villar-fit?candid=999999999999")
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);

        // Private-program alerts (programid != 1) must not be exposed via Babamul,
        // same as every other Babamul survey endpoint.
        alert_collection
            .update_one(
                doc! { "_id": candid },
                doc! { "$set": { "candidate.programid": 2 } },
            )
            .await
            .expect("Failed to set programid");

        let req = test::TestRequest::get()
            .uri(&format!(
                "/babamul/surveys/ztf/villar-fit?candid={}",
                candid
            ))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "private-program alert must not be retrievable by candid via Babamul"
        );

        let req = test::TestRequest::get()
            .uri(&format!(
                "/babamul/surveys/ztf/villar-fit?objectId={}",
                object_id
            ))
            .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
            .to_request();
        let resp = test::call_service(&app, req).await;
        assert_eq!(
            resp.status(),
            StatusCode::NOT_FOUND,
            "private-program alert must not be retrievable by objectId via Babamul"
        );

        // Clean up
        drop_alert_from_collections(candid, &Survey::Ztf)
            .await
            .unwrap();
    }

    /// Test GET /babamul/surveys/{survey}/classification-models
    #[actix_rt::test]
    async fn test_get_classification_models() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let test_user = TestUser::create(&database, &auth_app_data).await;

        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(database.clone()))
                .app_data(web::Data::new(auth_app_data))
                .service(
                    web::scope("/babamul")
                        .wrap(from_fn(babamul_auth_middleware))
                        .service(routes::babamul::surveys::get_classification_models),
                ),
        )
        .await;

        let list = |survey: &str| {
            test::TestRequest::get()
                .uri(&format!(
                    "/babamul/surveys/{}/classification-models",
                    survey
                ))
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .to_request()
        };

        let resp = test::call_service(&app, list("ztf")).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json_response(resp).await;
        let ids: Vec<&str> = body["data"]
            .as_array()
            .expect("data should be an array")
            .iter()
            .map(|model| model["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, vec!["tempo_evidential"]);

        let resp = test::call_service(&app, list("lsst")).await;
        assert_eq!(resp.status(), StatusCode::OK);
        let body = read_json_response(resp).await;
        assert_eq!(body["data"], serde_json::json!([]));

        let req = test::TestRequest::get()
            .uri("/babamul/surveys/ztf/classification-models")
            .to_request();
        let resp = test::try_call_service(&app, req).await;
        assert_eq!(
            resp.err().unwrap().as_response_error().status_code(),
            StatusCode::UNAUTHORIZED
        );
    }

    /// Test POST /babamul/surveys/{survey}/objects/{object_id}/classify, up to the
    /// call to the inference service, which is pointed at a closed port.
    #[actix_rt::test]
    async fn test_classify_object() {
        load_dotenv();
        let database: Database = get_test_db_api().await;
        let auth_app_data = get_test_auth(&database).await.unwrap();
        let test_user = TestUser::create(&database, &auth_app_data).await;

        let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        std::env::set_var(
            "TEMPO_SERVICE_URL",
            format!("http://{}", closed.local_addr().unwrap()),
        );
        drop(closed);

        let object_id = "ZTF26hyraxcls";
        let aux_collection = database.collection::<boom::alert::ZtfObject>("ZTF_alerts_aux");
        aux_collection
            .delete_one(doc! { "_id": object_id })
            .await
            .unwrap();
        aux_collection
            .insert_one(boom::alert::ZtfObject {
                object_id: object_id.to_string(),
                coordinates: boom::utils::spatial::Coordinates::new(124.5, -12.3),
                prv_candidates: vec![],
                prv_nondetections: vec![],
                fp_hists: vec![],
                aliases: None,
                host_galaxy: None,
                created_at: 0.0,
                updated_at: 0.0,
                cross_matches: None,
            })
            .await
            .unwrap();

        let app = test::init_service(
            App::new()
                .app_data(web::Data::new(database.clone()))
                .app_data(web::Data::new(auth_app_data))
                .service(
                    web::scope("/babamul")
                        .wrap(from_fn(babamul_auth_middleware))
                        .service(routes::babamul::surveys::classify_object),
                ),
        )
        .await;

        let classify = |survey: &str, object_id: &str, model: &str| {
            test::TestRequest::post()
                .uri(&format!(
                    "/babamul/surveys/{}/objects/{}/classify",
                    survey, object_id
                ))
                .insert_header(("Authorization", format!("Bearer {}", test_user.token)))
                .set_json(serde_json::json!({ "model": model }))
                .to_request()
        };

        let cases = [
            (
                "ztf",
                object_id,
                "not_a_real_model",
                StatusCode::BAD_REQUEST,
            ),
            (
                "lsst",
                object_id,
                "tempo_evidential",
                StatusCode::BAD_REQUEST,
            ),
            (
                "ztf",
                "ZTF26nosuchobj",
                "tempo_evidential",
                StatusCode::NOT_FOUND,
            ),
            (
                "ztf",
                object_id,
                "tempo_evidential",
                StatusCode::SERVICE_UNAVAILABLE,
            ),
        ];
        for (survey, object, model, expected) in cases {
            let resp = test::call_service(&app, classify(survey, object, model)).await;
            assert_eq!(resp.status(), expected, "{} {} {}", survey, object, model);
        }

        let req = test::TestRequest::post()
            .uri(&format!(
                "/babamul/surveys/ztf/objects/{}/classify",
                object_id
            ))
            .set_json(serde_json::json!({ "model": "tempo_evidential" }))
            .to_request();
        let resp = test::try_call_service(&app, req).await;
        assert_eq!(
            resp.err().unwrap().as_response_error().status_code(),
            StatusCode::UNAUTHORIZED
        );

        aux_collection
            .delete_one(doc! { "_id": object_id })
            .await
            .unwrap();
    }
}
