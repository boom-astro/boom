//! Spectroscopic surveys: each event is one spectrum of one object.
//!
//! FRITZ, DESI, SDSS, LAMOST and FOURMOST share this implementation; a marker type per
//! survey selects the collections, queues and permissions. The object document
//! holds one entry per (exposure, pipeline), and a higher `revision` replaces the
//! earlier entry, so a reprocessed release updates spectra in place.
use std::collections::HashMap;
use std::marker::PhantomData;

use crate::{
    alert::{
        base::{AlertError, AlertWorker, AlertWorkerError, ProcessAlertStatus, SchemaCache},
        lsst, ztf, TimeSeries,
    },
    conf::{self, AppConfig},
    utils::{
        db::mongify,
        enums::Survey,
        o11y::logging::as_error,
        spatial::{xmatch, Coordinates},
    },
};
use flare::Time;
use mongodb::bson::{doc, Document};
use serde::{Deserialize, Serialize};
use serde_with::skip_serializing_none;
use tracing::instrument;

/// Fibre and slit positions are good to about this, in arcsec.
pub const SPECTRA_POSITION_UNCERTAINTY: f64 = 1.5;
pub const SPECTRA_ZTF_XMATCH_RADIUS: f64 =
    (SPECTRA_POSITION_UNCERTAINTY.max(ztf::ZTF_POSITION_UNCERTAINTY) / 3600.0_f64).to_radians();
pub const SPECTRA_LSST_XMATCH_RADIUS: f64 =
    (SPECTRA_POSITION_UNCERTAINTY.max(lsst::LSST_POSITION_UNCERTAINTY) / 3600.0_f64).to_radians();
pub const SPECTRA_SCHEMA_VERSION: &str = "0.1";

/// Selects one spectroscopic survey for the generic workers.
pub trait SpectralSurvey: Send + Sync + 'static {
    const SURVEY: Survey;
}

pub struct FritzSpectra;
pub struct DesiSpectra;
pub struct SdssSpectra;
pub struct LamostSpectra;
pub struct FourmostSpectra;

impl SpectralSurvey for FritzSpectra {
    const SURVEY: Survey = Survey::Fritz;
}
impl SpectralSurvey for DesiSpectra {
    const SURVEY: Survey = Survey::Desi;
}
impl SpectralSurvey for SdssSpectra {
    const SURVEY: Survey = Survey::Sdss;
}
impl SpectralSurvey for LamostSpectra {
    const SURVEY: Survey = Survey::Lamost;
}
impl SpectralSurvey for FourmostSpectra {
    const SURVEY: Survey = Survey::Fourmost;
}

/// Metadata and derived values of one spectrum (`schemas/spectra/0.1`).
#[apache_avro_macros::serdavro]
#[skip_serializing_none]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize)]
pub struct SpectrumCandidate {
    pub exposure_id: String,
    pub release: Option<String>,
    pub revision: i64,
    pub pipeline: String,
    pub instrument: Option<String>,
    pub jd: f64,
    pub ra: f64,
    pub dec: f64,
    pub coadd: bool,
    pub snr: Option<f32>,
    /// km/s on the pipeline's own zero point.
    pub rv: Option<f32>,
    pub rv_err: Option<f32>,
    pub z: Option<f64>,
    pub z_err: Option<f64>,
    pub class: Option<String>,
    pub subclass: Option<String>,
    pub good: bool,
    pub flags: Option<i64>,
    pub gaia_dr3_id: Option<String>,
    pub fits_url: Option<String>,
    pub fits_md5: Option<String>,
    /// Fritz group IDs that can see the spectrum; empty for public spectra.
    #[serde(default)]
    pub groups: Vec<i32>,
}

impl TimeSeries for SpectrumCandidate {
    fn time(&self) -> f64 {
        self.jd
    }
}

#[apache_avro_macros::serdavro]
#[skip_serializing_none]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize)]
pub struct SpectrumPixels {
    pub wavelength: Vec<f32>,
    pub flux: Vec<f32>,
    pub flux_err: Option<Vec<f32>>,
    pub flux_unit: Option<String>,
}

#[derive(Debug, PartialEq, Clone, Deserialize, Serialize)]
pub struct SpectrumRawAvroAlert {
    pub schemavsn: String,
    pub publisher: String,
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: SpectrumCandidate,
    #[serde(default)]
    pub spectrum: Option<SpectrumPixels>,
}

#[apache_avro_macros::serdavro]
#[derive(Debug, Default, Clone, Deserialize, Serialize)]
pub struct SpectraAliases {
    #[serde(rename = "ZTF")]
    pub ztf: Vec<String>,
    #[serde(rename = "LSST")]
    pub lsst: Vec<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct SpectrumObject {
    #[serde(rename = "_id")]
    pub object_id: String,
    pub spectra: Vec<SpectrumCandidate>,
    pub cross_matches: Option<HashMap<String, Vec<Document>>>,
    pub aliases: Option<SpectraAliases>,
    pub coordinates: Coordinates,
    pub created_at: f64,
    pub updated_at: f64,
}

#[skip_serializing_none]
#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct SpectrumAlert {
    #[serde(rename = "_id")]
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: SpectrumCandidate,
    pub spectrum: Option<SpectrumPixels>,
    pub coordinates: Coordinates,
    pub created_at: f64,
    pub updated_at: f64,
}

#[derive(Deserialize)]
struct ExposureRevision {
    exposure_id: String,
    pipeline: String,
    revision: i64,
}

#[derive(Deserialize)]
struct SpectraForUpdate {
    #[serde(default)]
    spectra: Vec<ExposureRevision>,
}

/// What the object document already says about an incoming exposure.
#[derive(Debug, PartialEq)]
enum AuxOutcome {
    /// The object now holds this revision of the exposure.
    Current,
    /// The object holds a later revision, so the event is a stale replay.
    Superseded,
}

pub struct SpectraAlertWorker<S: SpectralSurvey> {
    xmatch_configs: Vec<conf::CatalogXmatchConfig>,
    db: mongodb::Database,
    alert_collection: mongodb::Collection<SpectrumAlert>,
    alert_aux_collection: mongodb::Collection<SpectrumObject>,
    alert_aux_collection_update: mongodb::Collection<SpectraForUpdate>,
    ztf_alert_aux_collection: mongodb::Collection<Document>,
    lsst_alert_aux_collection: mongodb::Collection<Document>,
    schema_cache: SchemaCache,
    _survey: PhantomData<S>,
}

impl<S: SpectralSurvey> SpectraAlertWorker<S> {
    #[instrument(skip(self), err)]
    async fn get_survey_matches(&self, ra: f64, dec: f64) -> Result<SpectraAliases, AlertError> {
        let ztf = self
            .get_matches(
                ra,
                dec,
                ztf::ZTF_DEC_RANGE,
                SPECTRA_ZTF_XMATCH_RADIUS,
                &self.ztf_alert_aux_collection,
            )
            .await?;
        let lsst = self
            .get_matches(
                ra,
                dec,
                lsst::LSST_DEC_RANGE,
                SPECTRA_LSST_XMATCH_RADIUS,
                &self.lsst_alert_aux_collection,
            )
            .await?;
        Ok(SpectraAliases { ztf, lsst })
    }

    async fn refresh_exposure(
        &self,
        object_id: &str,
        candidate: &SpectrumCandidate,
    ) -> Result<(), AlertError> {
        self.alert_aux_collection_update
            .update_one(
                doc! { "_id": object_id },
                doc! { "$push": { "spectra": { "$each": [], "$sort": { "jd": 1 } } } },
            )
            .await
            .inspect_err(as_error!())?;
        self.alert_collection
            .update_many(
                doc! {
                    "objectId": object_id,
                    "candidate.exposure_id": &candidate.exposure_id,
                    "candidate.pipeline": &candidate.pipeline,
                },
                doc! { "$set": { "candidate.groups": candidate.groups.clone() } },
            )
            .await
            .inspect_err(as_error!())?;
        Ok(())
    }

    /// Adds the (exposure, pipeline) entry to the object, or replaces an earlier revision of it.
    #[instrument(skip(self, candidate, aliases), err)]
    async fn update_aux(
        &self,
        object_id: &str,
        candidate: &SpectrumCandidate,
        aliases: &SpectraAliases,
        now: f64,
    ) -> Result<AuxOutcome, AlertError> {
        let exposure_id = &candidate.exposure_id;
        let pipeline = &candidate.pipeline;
        let entry = doc! { "exposure_id": exposure_id, "pipeline": pipeline };
        let spectrum = mongify(candidate);
        let aliases_doc = mongify(aliases);
        // A concurrent writer on the same object can move the document between the
        // read and the guarded write; the guard then matches nothing and we re-read.
        for _ in 0..3 {
            let existing = self
                .alert_aux_collection_update
                .find_one(doc! { "_id": object_id })
                .projection(doc! {
                    "spectra.exposure_id": 1,
                    "spectra.pipeline": 1,
                    "spectra.revision": 1,
                })
                .await
                .inspect_err(as_error!())?;
            let Some(existing) = existing else {
                let cross_matches = xmatch(
                    candidate.ra,
                    candidate.dec,
                    object_id,
                    &S::SURVEY,
                    &self.xmatch_configs,
                    &self.db,
                )
                .await?;
                let obj = SpectrumObject {
                    object_id: object_id.to_string(),
                    spectra: vec![candidate.clone()],
                    cross_matches: Some(cross_matches),
                    aliases: Some(aliases.clone()),
                    coordinates: Coordinates::new(candidate.ra, candidate.dec),
                    created_at: now,
                    updated_at: now,
                };
                match self.insert_aux(&obj, &self.alert_aux_collection).await {
                    Ok(()) => return Ok(AuxOutcome::Current),
                    Err(AlertError::AlertAuxExists) => continue,
                    Err(e) => return Err(e),
                }
            };
            let held = existing
                .spectra
                .iter()
                .find(|s| &s.exposure_id == exposure_id && &s.pipeline == pipeline)
                .map(|s| s.revision);
            let result = match held {
                Some(revision) if revision > candidate.revision => {
                    return Ok(AuxOutcome::Superseded)
                }
                // Already written by an earlier attempt that stopped before the alert insert.
                Some(revision) if revision == candidate.revision => {
                    self.refresh_exposure(object_id, candidate).await?;
                    return Ok(AuxOutcome::Current);
                }
                Some(_) => {
                    self.alert_aux_collection_update
                        .update_one(
                            doc! {
                                "_id": object_id,
                                "spectra": { "$elemMatch": {
                                    "exposure_id": exposure_id,
                                    "pipeline": pipeline,
                                    "revision": { "$lt": candidate.revision },
                                }},
                            },
                            doc! { "$set": {
                                "spectra.$": &spectrum,
                                "aliases": &aliases_doc,
                                "updated_at": now,
                            }},
                        )
                        .await
                }
                None => {
                    self.alert_aux_collection_update
                        .update_one(
                            doc! {
                                "_id": object_id,
                                "spectra": { "$not": { "$elemMatch": &entry } },
                            },
                            doc! {
                                "$push": { "spectra": {
                                    "$each": [&spectrum],
                                    "$sort": { "jd": 1 },
                                }},
                                "$set": { "aliases": &aliases_doc, "updated_at": now },
                            },
                        )
                        .await
                }
            }
            .inspect_err(as_error!())?;
            if result.matched_count > 0 {
                if held.is_some() {
                    self.refresh_exposure(object_id, candidate).await?;
                }
                return Ok(AuxOutcome::Current);
            }
        }
        Err(AlertError::ConcurrentAuxUpdate(object_id.to_string()))
    }
}

#[async_trait::async_trait]
impl<S: SpectralSurvey> AlertWorker for SpectraAlertWorker<S> {
    async fn new(config_path: &str) -> Result<Self, AlertWorkerError> {
        let config = AppConfig::from_path(config_path)?;
        let xmatch_configs = config
            .crossmatch
            .get(&S::SURVEY)
            .cloned()
            .unwrap_or_default();
        let db: mongodb::Database = config
            .build_db()
            .await
            .inspect_err(as_error!("failed to create mongo client"))?;
        crate::catalogs::warn_on_empty_crossmatch_catalogs(&db, &xmatch_configs).await;

        let alert_aux_collection_name = format!("{}_alerts_aux", S::SURVEY);
        Ok(SpectraAlertWorker {
            xmatch_configs,
            alert_collection: db.collection(&format!("{}_alerts", S::SURVEY)),
            alert_aux_collection: db.collection(&alert_aux_collection_name),
            alert_aux_collection_update: db.collection(&alert_aux_collection_name),
            ztf_alert_aux_collection: db.collection(ztf::ALERT_AUX_COLLECTION),
            lsst_alert_aux_collection: db.collection(lsst::ALERT_AUX_COLLECTION),
            db,
            schema_cache: SchemaCache::default(),
            _survey: PhantomData,
        })
    }

    fn survey() -> Survey {
        S::SURVEY
    }

    fn output_queue_name(&self) -> String {
        S::SURVEY.enrichment_input_queue()
    }

    async fn process_alert(&mut self, avro_bytes: &[u8]) -> Result<ProcessAlertStatus, AlertError> {
        let now = Time::now().to_jd();
        let avro_alert: SpectrumRawAvroAlert = self
            .schema_cache
            .alert_from_avro_bytes(avro_bytes)
            .inspect_err(as_error!())?;
        let candid = avro_alert.candid;

        if self
            .check_alert_exists(candid, &self.alert_collection)
            .await
            .inspect_err(as_error!())?
        {
            return Ok(ProcessAlertStatus::Exists(candid));
        }

        let candidate = avro_alert.candidate;
        let (ra, dec) = (candidate.ra, candidate.dec);
        let aliases = self.get_survey_matches(ra, dec).await?;
        let outcome = self
            .update_aux(&avro_alert.object_id, &candidate, &aliases, now)
            .await?;
        if outcome == AuxOutcome::Superseded {
            return Ok(ProcessAlertStatus::Exists(candid));
        }

        let alert = SpectrumAlert {
            candid,
            object_id: avro_alert.object_id,
            candidate,
            spectrum: avro_alert.spectrum,
            coordinates: Coordinates::new(ra, dec),
            created_at: now,
            updated_at: now,
        };
        self.format_and_insert_alert(candid, &alert, &self.alert_collection)
            .await
            .inspect_err(as_error!())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::{
        enums::Survey,
        testing::{spectra_alert_worker, AlertRandomizer},
    };
    use rand::RngExt;

    #[tokio::test]
    async fn test_spectrum_alert_from_avro_bytes() {
        let mut schema_cache = SchemaCache::default();
        let (candid, object_id, ra, dec, bytes) =
            AlertRandomizer::new_randomized(Survey::Desi).get().await;
        let alert: SpectrumRawAvroAlert = schema_cache.alert_from_avro_bytes(&bytes).unwrap();
        assert_eq!(alert.schemavsn, SPECTRA_SCHEMA_VERSION);
        assert_eq!(alert.candid, candid);
        assert_eq!(alert.object_id, object_id);
        assert_eq!(alert.candidate.ra, ra);
        assert_eq!(alert.candidate.dec, dec);
        assert!(alert.spectrum.is_some());
    }

    #[tokio::test]
    async fn test_a_higher_revision_replaces_the_exposure() {
        let mut worker = spectra_alert_worker::<DesiSpectra>().await;
        let randomizer = AlertRandomizer::new_randomized(Survey::Desi);
        let (_, object_id, _, _, first) = randomizer.clone().get().await;
        assert!(matches!(
            worker.process_alert(&first).await.unwrap(),
            ProcessAlertStatus::Added(_)
        ));

        // Same exposure at revision 2 replaces it; replaying revision 1 then does nothing.
        let (_, _, _, _, revised) = randomizer
            .clone()
            .candid(rand::rng().random_range(0..i64::MAX))
            .candidate_field("revision", apache_avro::types::Value::Long(2))
            .get()
            .await;
        assert!(matches!(
            worker.process_alert(&revised).await.unwrap(),
            ProcessAlertStatus::Added(_)
        ));
        let (_, _, _, _, replay) = randomizer
            .candid(rand::rng().random_range(0..i64::MAX))
            .get()
            .await;
        assert!(matches!(
            worker.process_alert(&replay).await.unwrap(),
            ProcessAlertStatus::Exists(_)
        ));

        let obj = worker
            .alert_aux_collection
            .find_one(doc! { "_id": &object_id })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(obj.spectra.len(), 1);
        assert_eq!(obj.spectra[0].revision, 2);
    }
}
