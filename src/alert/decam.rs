use std::collections::HashMap;

use crate::{
    alert::{
        askap,
        base::{
            find_survey_matches, mean_position, AlertError, AlertWorker, AlertWorkerError,
            LightcurveJdOnly, ProcessAlertStatus, SchemaCache,
        },
        lsst,
        roman::{self, decode_roman_alert, LightCurve, RomanRawAvroAlert, RomanStack},
        winter, ztf, TimeSeries,
    },
    conf::{self, AppConfig},
    utils::{
        cutouts::CutoutStorage,
        db::{mongify_vec, update_timeseries_op},
        enums::Survey,
        host::{self, HostGalaxyAssociation, HostGalaxyConfig},
        lightcurves::{flux2mag, fluxerr2diffmaglim, Band, ROMAN_ZP_AB_NJY},
        o11y::logging::as_error,
        spatial::{xmatch, Coordinates},
    },
};
use constcat::concat;
use flare::Time;
use flate2::{write::GzEncoder, Compression};
use mongodb::bson::{doc, Bson, Document};
use serde::{Deserialize, Deserializer, Serialize};
use serde_with::{serde_as, skip_serializing_none};
use std::io::Write;
use tracing::{debug, error, instrument, warn};

pub const STREAM_NAME: &str = "DECAM";
pub const DECAM_DEC_RANGE: (f64, f64) = (-90.0, 33.5);
pub const ALERT_COLLECTION: &str = concat!(STREAM_NAME, "_alerts");
pub const ALERT_AUX_COLLECTION: &str = concat!(STREAM_NAME, "_alerts_aux");

#[serde_as]
#[skip_serializing_none]
#[apache_avro_macros::serdavro]
#[derive(Debug, PartialEq, Clone, serde::Deserialize, serde::Serialize)]
pub struct FpHist {
    pub mjd: f64,
    pub forcediffimflux: f64,
    pub forcediffimfluxunc: f64,
    // Stored/serialized as `magap`; `alias` also accepts the Avro packet's
    // `forcediffimmag` on input so the same struct round-trips Avro -> Mongo ->
    // struct. (A deserialize-only rename would break the Mongo read-back.)
    #[serde(alias = "forcediffimmag")]
    pub magap: f64,
    #[serde(alias = "forcediffimmagunc")]
    pub sigmagap: f64,
    pub band: Band,
    pub diffmaglim: f64,
}

#[serde_as]
#[skip_serializing_none]
#[apache_avro_macros::serdavro]
#[derive(Debug, PartialEq, Clone, serde::Deserialize, serde::Serialize)]
pub struct Candidate {
    pub mjd: f64,
    pub forcediffimflux: f64,
    pub forcediffimfluxunc: f64,
    // See FpHist: `alias` keeps the struct round-trippable Avro -> Mongo -> struct.
    #[serde(alias = "forcediffimmag")]
    pub magap: f64,
    #[serde(alias = "forcediffimmagunc")]
    pub sigmagap: f64,
    pub band: Band,
    #[serde(deserialize_with = "deserialize_diffmaglim")]
    pub diffmaglim: f64,
    pub ra: f64,
    pub dec: f64,
    // Real-bogus score (CNN cnn_prob); Rubin-style "reliability". Nullable in
    // the Avro schema, so absent packets deserialize to None.
    pub reliability: Option<f64>,
}

#[serde_as]
#[skip_serializing_none]
#[apache_avro_macros::serdavro]
#[derive(Debug, PartialEq, Clone, serde::Deserialize, serde::Serialize)]
pub struct DecamCandidate {
    #[serde(flatten)]
    pub candidate: Candidate,
    pub jd: f64,
    // Computed detection SNR (DECam packets carry flux, not snr); enables the
    // same snr-based filtering as ZTF/LSST. None when the uncertainty is zero.
    pub snr: Option<f64>,
    /// Length of the stack, if the detection is not in a single image [s].
    pub cadence: Option<i32>,
    /// Only set on the triggering detection.
    pub stack: Option<RomanStack>,
}

impl TryFrom<Candidate> for DecamCandidate {
    type Error = AlertError;

    fn try_from(candidate: Candidate) -> Result<Self, Self::Error> {
        let snr = if candidate.forcediffimfluxunc > 0.0 {
            Some(candidate.forcediffimflux / candidate.forcediffimfluxunc)
        } else {
            None
        };
        Ok(DecamCandidate {
            jd: candidate.mjd + 2400000.5,
            snr,
            cadence: None,
            stack: None,
            candidate,
        })
    }
}

impl TimeSeries for DecamCandidate {
    fn time(&self) -> f64 {
        self.jd
    }
}

// NaN in the candidate, null in prvCandidates.
fn deserialize_diffmaglim<'de, D>(deserializer: D) -> Result<f64, D::Error>
where
    D: Deserializer<'de>,
{
    let value = <serde_json::Value as Deserialize>::deserialize(deserializer)?;
    Ok(value.as_f64().unwrap_or(f64::NAN))
}

fn deserialize_candidate<'de, D>(deserializer: D) -> Result<DecamCandidate, D::Error>
where
    D: Deserializer<'de>,
{
    let candidate = <Candidate as Deserialize>::deserialize(deserializer)?;
    DecamCandidate::try_from(candidate).map_err(serde::de::Error::custom)
}

fn deserialize_prv_candidates<'de, D>(deserializer: D) -> Result<Vec<DecamCandidate>, D::Error>
where
    D: Deserializer<'de>,
{
    let prv_candidates = <Option<Vec<Candidate>> as Deserialize>::deserialize(deserializer)?;
    prv_candidates
        .unwrap_or_default()
        .into_iter()
        .map(DecamCandidate::try_from)
        .collect::<Result<Vec<DecamCandidate>, _>>()
        .map_err(serde::de::Error::custom)
}

fn deserialize_fp_hists<'de, D>(deserializer: D) -> Result<Vec<DecamForcedPhot>, D::Error>
where
    D: Deserializer<'de>,
{
    let fp_hists = <Option<Vec<FpHist>> as Deserialize>::deserialize(deserializer)?;
    fp_hists
        .unwrap_or_default()
        .into_iter()
        .map(DecamForcedPhot::try_from)
        .collect::<Result<Vec<DecamForcedPhot>, _>>()
        .map_err(serde::de::Error::custom)
}

#[serde_as]
#[skip_serializing_none]
#[apache_avro_macros::serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize)]
pub struct DecamForcedPhot {
    #[serde(flatten)]
    pub fp_hist: FpHist,
    pub jd: f64,
    // Computed detection SNR (see DecamCandidate::snr); used by the enrichment
    // pipeline's fp_hists snr>=3 detection cut.
    pub snr: Option<f64>,
    /// Length of the stack, if the flux is not from a single image [s].
    pub cadence: Option<i32>,
}

impl TryFrom<FpHist> for DecamForcedPhot {
    type Error = AlertError;

    fn try_from(fp_hist: FpHist) -> Result<Self, Self::Error> {
        let snr = if fp_hist.forcediffimfluxunc > 0.0 {
            Some(fp_hist.forcediffimflux / fp_hist.forcediffimfluxunc)
        } else {
            None
        };
        Ok(DecamForcedPhot {
            jd: fp_hist.mjd + 2400000.5,
            snr,
            cadence: None,
            fp_hist,
        })
    }
}

impl TimeSeries for DecamForcedPhot {
    fn time(&self) -> f64 {
        self.jd
    }
}

#[derive(Debug, PartialEq, Clone, serde::Deserialize, serde::Serialize)]
pub struct DecamRawAvroAlert {
    pub publisher: String,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candid: i64,
    #[serde(deserialize_with = "deserialize_candidate")]
    pub candidate: DecamCandidate,
    #[serde(
        rename = "prvCandidates",
        default,
        deserialize_with = "deserialize_prv_candidates"
    )]
    pub prv_candidates: Vec<DecamCandidate>,
    #[serde(default, deserialize_with = "deserialize_fp_hists")]
    pub fp_hists: Vec<DecamForcedPhot>,
    #[serde(rename = "cutoutScience")]
    #[serde(with = "apache_avro::serde_avro_bytes")]
    pub cutout_science: Vec<u8>,
    #[serde(rename = "cutoutTemplate")]
    #[serde(with = "apache_avro::serde_avro_bytes")]
    pub cutout_template: Vec<u8>,
    #[serde(rename = "cutoutDifference")]
    #[serde(with = "apache_avro::serde_avro_bytes")]
    pub cutout_difference: Vec<u8>,
}

/// One flux of an alert that follows RAPID's schema, which has them in nJy.
fn from_rapid(
    mjd: f64,
    flux: Option<f32>,
    flux_err: Option<f32>,
    band: Option<Band>,
) -> Result<FpHist, AlertError> {
    let flux = flux.ok_or(AlertError::MissingFluxPSF)?;
    let flux_err = flux_err.ok_or(AlertError::MissingFluxPSFError)?;
    let (mag, mag_err) = flux2mag(flux.abs(), flux_err, ROMAN_ZP_AB_NJY);
    Ok(FpHist {
        mjd,
        forcediffimflux: flux as f64 / 1000.0,
        forcediffimfluxunc: flux_err as f64 / 1000.0,
        magap: mag as f64,
        sigmagap: mag_err as f64,
        band: band.ok_or_else(|| AlertError::DecodeError("missing band".to_string()))?,
        diffmaglim: fluxerr2diffmaglim(flux_err, ROMAN_ZP_AB_NJY) as f64,
    })
}

impl TryFrom<roman::RomanDiaSource> for DecamCandidate {
    type Error = AlertError;

    fn try_from(source: roman::RomanDiaSource) -> Result<Self, Self::Error> {
        let sign = if source.is_negative { -1.0 } else { 1.0 };
        let flux = source.psf_flux.map(|flux| sign * flux.abs());
        let point = from_rapid(source.midpoint_mjd, flux, source.psf_flux_err, source.band)?;
        DecamCandidate::try_from(Candidate {
            mjd: point.mjd,
            forcediffimflux: point.forcediffimflux,
            forcediffimfluxunc: point.forcediffimfluxunc,
            magap: point.magap,
            sigmagap: point.sigmagap,
            band: point.band,
            diffmaglim: source.diffimglimmag.map_or(point.diffmaglim, f64::from),
            ra: source.ra,
            dec: source.dec,
            reliability: source.reliability.map(f64::from),
        })
    }
}

/// Alerts of skydiff, whose objects are named `DECAM-` + diaObjectId.
impl TryFrom<RomanRawAvroAlert> for DecamRawAvroAlert {
    type Error = AlertError;

    fn try_from(alert: RomanRawAvroAlert) -> Result<Self, Self::Error> {
        let object = alert
            .dia_source
            .dia_object_id
            .ok_or(AlertError::MissingObjectId)?;
        let mut fp_hists = alert
            .fp_hists
            .unwrap_or_default()
            .into_iter()
            .map(|point| point.dia_forced_source)
            .filter(|point| point.psf_flux.is_some())
            .map(|p| from_rapid(p.midpoint_mjd, p.psf_flux, p.psf_flux_err, p.band)?.try_into())
            .collect::<Result<Vec<DecamForcedPhot>, AlertError>>()?;
        let mut candidate = DecamCandidate::try_from(alert.dia_source)?;
        let mut prv_candidates = alert
            .prv_dia_sources
            .unwrap_or_default()
            .into_iter()
            .map(DecamCandidate::try_from)
            .collect::<Result<Vec<_>, _>>()?;
        if let Some(stack) = &alert.stack {
            for point in prv_candidates.iter_mut().chain([&mut candidate]) {
                point.cadence = Some(stack.alert_cadence);
                point.jd += stack.later();
            }
            for point in &mut fp_hists {
                point.cadence = Some(stack.alert_cadence);
                point.jd += stack.later();
            }
        }
        candidate.stack = alert.stack;
        Ok(DecamRawAvroAlert {
            publisher: "skydiff".to_string(),
            object_id: format!("{STREAM_NAME}-{object}"),
            candid: alert.candid,
            candidate,
            prv_candidates,
            fp_hists,
            cutout_science: gzip(&alert.cutout_science)?,
            cutout_template: gzip(&alert.cutout_reference)?,
            cutout_difference: gzip(&alert.cutout_difference)?,
        })
    }
}

/// DECam's cutouts are gzipped in the packets and in storage. Those that a stack lacks stay empty.
fn gzip(cutout: &[u8]) -> Result<Vec<u8>, AlertError> {
    if cutout.is_empty() {
        return Ok(Vec::new());
    }
    let mut encoder = GzEncoder::new(Vec::new(), Compression::default());
    encoder
        .write_all(cutout)
        .and_then(|()| encoder.finish())
        .map_err(|e| AlertError::DecodeError(e.to_string()))
}

/// Two pipelines send alerts of DECam: DESIRT Avro files, and skydiff packets that start with a
/// zero and the number of their schema.
fn decode_decam_alert(
    schema_cache: &mut SchemaCache,
    avro_bytes: &[u8],
) -> Result<DecamRawAvroAlert, AlertError> {
    match avro_bytes {
        [0, ..] => decode_roman_alert(schema_cache, avro_bytes)?.try_into(),
        _ => schema_cache.alert_from_avro_bytes(avro_bytes),
    }
}

#[apache_avro_macros::serdavro]
#[derive(Debug, Deserialize, Serialize, Default)]
pub struct DecamAliases {
    #[serde(rename = "ZTF", default)]
    pub ztf: Vec<String>,
    #[serde(rename = "LSST", default)]
    pub lsst: Vec<String>,
    #[serde(rename = "WINTER", default)]
    pub winter: Vec<String>,
    #[serde(rename = "ASKAP", default)]
    pub askap: Vec<String>,
    #[serde(rename = "ROMAN", default)]
    pub roman: Vec<String>,
    #[serde(rename = "JWST", default)]
    pub jwst: Vec<String>,
}

#[derive(Debug, Deserialize, Serialize)]
pub struct DecamObject {
    #[serde(rename = "_id")]
    pub object_id: String,
    pub prv_candidates: Vec<DecamCandidate>,
    pub fp_hists: Vec<DecamForcedPhot>,
    /// The same of stacked images, of every length together.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stack_candidates: Vec<DecamCandidate>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub stack_fp_hists: Vec<DecamForcedPhot>,
    pub cross_matches: Option<HashMap<String, Vec<Document>>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host_galaxy: Option<HostGalaxyAssociation>,
    pub aliases: Option<DecamAliases>,
    pub coordinates: Coordinates,
    pub created_at: f64,
    pub updated_at: f64,
}

#[derive(Debug, Deserialize, Serialize, Clone, PartialEq)]
pub struct DecamAlert {
    #[serde(rename = "_id")]
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: DecamCandidate,
    pub coordinates: Coordinates,
    pub created_at: f64,
    pub updated_at: f64,
}

#[derive(Deserialize, Serialize)]
struct AlertAuxForUpdate {
    #[serde(default)]
    pub prv_candidates: Vec<LightcurveJdOnly>,
    #[serde(default)]
    pub fp_hists: Vec<LightcurveJdOnly>,
    #[serde(default)]
    pub stack_candidates: Vec<LightcurveJdOnly>,
    #[serde(default)]
    pub stack_fp_hists: Vec<LightcurveJdOnly>,
    #[serde(default)]
    pub aliases: Option<Bson>,
    pub version: Option<i32>,
}

type DecamLightCurve = LightCurve<DecamCandidate, DecamForcedPhot>;

pub struct DecamAlertWorker {
    xmatch_configs: Vec<conf::CatalogXmatchConfig>,
    host_galaxy_config: HostGalaxyConfig,
    db: mongodb::Database,
    alert_collection: mongodb::Collection<DecamAlert>,
    alert_aux_collection: mongodb::Collection<DecamObject>,
    alert_cutout_storage: CutoutStorage,
    alert_aux_collection_update: mongodb::Collection<AlertAuxForUpdate>,
    ztf_alert_aux_collection: mongodb::Collection<Document>,
    lsst_alert_aux_collection: mongodb::Collection<Document>,
    winter_alert_aux_collection: mongodb::Collection<Document>,
    askap_alert_aux_collection: mongodb::Collection<Document>,
    roman_alert_aux_collection: mongodb::Collection<Document>,
    jwst_alert_aux_collection: mongodb::Collection<Document>,
    schema_cache: SchemaCache,
}

impl DecamAlertWorker {
    async fn get_survey_matches(&self, ra: f64, dec: f64, known: Option<&Bson>) -> DecamAliases {
        let [ztf, lsst, winter, askap, roman, jwst] = find_survey_matches(
            &Survey::Decam,
            ra,
            dec,
            known,
            [
                (Survey::Ztf, &self.ztf_alert_aux_collection),
                (Survey::Lsst, &self.lsst_alert_aux_collection),
                (Survey::Winter, &self.winter_alert_aux_collection),
                (Survey::Askap, &self.askap_alert_aux_collection),
                (Survey::Roman, &self.roman_alert_aux_collection),
                (Survey::Jwst, &self.jwst_alert_aux_collection),
            ],
        )
        .await;
        DecamAliases {
            ztf,
            lsst,
            winter,
            askap,
            roman,
            jwst,
        }
    }

    async fn link_decam_counterparts(
        &self,
        object_id: &str,
        aliases: &DecamAliases,
    ) -> Result<(), AlertError> {
        self.link_counterparts(
            object_id,
            &Survey::Decam,
            [
                (
                    aliases.ztf.as_slice(),
                    &self.ztf_alert_aux_collection,
                    Survey::Ztf,
                ),
                (
                    aliases.lsst.as_slice(),
                    &self.lsst_alert_aux_collection,
                    Survey::Lsst,
                ),
                (
                    aliases.winter.as_slice(),
                    &self.winter_alert_aux_collection,
                    Survey::Winter,
                ),
                (
                    aliases.askap.as_slice(),
                    &self.askap_alert_aux_collection,
                    Survey::Askap,
                ),
                (
                    aliases.roman.as_slice(),
                    &self.roman_alert_aux_collection,
                    Survey::Roman,
                ),
                (
                    aliases.jwst.as_slice(),
                    &self.jwst_alert_aux_collection,
                    Survey::Jwst,
                ),
            ],
        )
        .await
    }

    async fn get_existing_aux(
        &self,
        object_id: &str,
    ) -> Result<Option<AlertAuxForUpdate>, AlertError> {
        let result = self
            .alert_aux_collection_update
            .find_one(doc! { "_id": object_id })
            .projection(doc! {
                "prv_candidates.jd": 1,
                "fp_hists.jd": 1,
                "stack_candidates.jd": 1,
                "stack_fp_hists.jd": 1,
                "version": 1,
                "aliases": 1,
            })
            .await
            .inspect_err(as_error!())?;
        Ok(result)
    }

    #[instrument(skip(self, light_curve, survey_matches), err)]
    async fn update_aux_fallback(
        &mut self,
        object_id: &str,
        light_curve: &DecamLightCurve,
        survey_matches: &Option<DecamAliases>,
        now: f64,
    ) -> Result<(), AlertError> {
        let [candidates, forced] = light_curve.fields();
        Self::db_only_aux_update(
            object_id,
            doc! {
                candidates: update_timeseries_op(candidates, "jd", &mongify_vec(&light_curve.prv_candidates)),
                forced: update_timeseries_op(forced, "jd", &mongify_vec(&light_curve.fp_hists)),
            },
            survey_matches,
            now,
            &self.alert_aux_collection,
        )
        .await
    }

    #[instrument(skip(self, light_curve, survey_matches, existing_alert_aux))]
    async fn update_aux_inner(
        &mut self,
        object_id: &str,
        light_curve: &DecamLightCurve,
        survey_matches: &Option<DecamAliases>,
        now: f64,
        existing_alert_aux: &AlertAuxForUpdate,
    ) -> Result<(), AlertError> {
        let current_version = existing_alert_aux.version;

        let (existing_candidates, existing_forced) = if light_curve.stacked {
            (
                &existing_alert_aux.stack_candidates,
                &existing_alert_aux.stack_fp_hists,
            )
        } else {
            (
                &existing_alert_aux.prv_candidates,
                &existing_alert_aux.fp_hists,
            )
        };
        let [candidates, forced] = light_curve.fields();

        let prepared_candidates = DecamCandidate::prepare_timeseries_update(
            &light_curve.prv_candidates,
            existing_candidates,
            candidates,
        )?;

        let prepared_forced = DecamForcedPhot::prepare_timeseries_update(
            &light_curve.fp_hists,
            existing_forced,
            forced,
        )?;

        let mut push_updates = Document::new();
        Self::add_to_push_aux_update(&mut push_updates, candidates, prepared_candidates);
        Self::add_to_push_aux_update(&mut push_updates, forced, prepared_forced);

        Self::finalize_aux_update(
            object_id,
            push_updates,
            survey_matches,
            current_version,
            now,
            &self.alert_aux_collection,
            Document::new(),
        )
        .await
    }

    async fn update_aux(
        &mut self,
        object_id: &str,
        light_curve: &DecamLightCurve,
        survey_matches: &Option<DecamAliases>,
        now: f64,
        existing_alert_aux: &AlertAuxForUpdate,
    ) -> Result<(), AlertError> {
        match self
            .update_aux_inner(
                object_id,
                light_curve,
                survey_matches,
                now,
                existing_alert_aux,
            )
            .await
        {
            Ok(_) => Ok(()),
            Err(e) => {
                // if we get a concurrent modification error or an error preparing the lightcurves update,
                // we fallback to a full in-DB update, safe against concurrency and "self-healing", but less efficient
                match &e {
                    AlertError::ConcurrentAuxUpdate(_) => debug!(error = %e),
                    AlertError::InvalidTimeseriesInput(_) => warn!(error = %e),
                    _ => error!(error = %e),
                }
                self.update_aux_fallback(object_id, light_curve, survey_matches, now)
                    .await
            }
        }
    }
}

#[async_trait::async_trait]
impl AlertWorker for DecamAlertWorker {
    async fn new(config_path: &str) -> Result<DecamAlertWorker, AlertWorkerError> {
        let config = AppConfig::from_path(config_path)?;

        let xmatch_configs = config
            .crossmatch
            .get(&Survey::Decam)
            .cloned()
            .unwrap_or_default();

        let db: mongodb::Database = config
            .build_db()
            .await
            .inspect_err(as_error!("failed to create mongo client"))?;

        // Warns rather than fails: a crossmatch catalog that is configured but
        // empty produces zero matches on every alert, which is
        // indistinguishable from a genuine non-match.
        crate::catalogs::warn_on_empty_crossmatch_catalogs(&db, &xmatch_configs).await;

        let alert_collection = db.collection(&ALERT_COLLECTION);
        let alert_aux_collection = db.collection(&ALERT_AUX_COLLECTION);
        let alert_cutout_storage = config
            .build_cutout_storage(&Survey::Decam)
            .await
            .inspect_err(as_error!("failed to create cutout storage"))?;
        let alert_aux_collection_update = db.collection(&ALERT_AUX_COLLECTION);

        let ztf_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&ztf::ALERT_AUX_COLLECTION);

        let lsst_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&lsst::ALERT_AUX_COLLECTION);

        let winter_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&winter::ALERT_AUX_COLLECTION);

        let askap_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&askap::ALERT_AUX_COLLECTION);

        let roman_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(&roman::ALERT_AUX_COLLECTION);

        let jwst_alert_aux_collection: mongodb::Collection<Document> =
            db.collection(roman::JWST_ALERT_AUX_COLLECTION);

        let worker = DecamAlertWorker {
            xmatch_configs,
            host_galaxy_config: config.host_galaxy.for_survey(&Survey::Decam),
            db,
            alert_collection,
            alert_aux_collection,
            alert_cutout_storage,
            alert_aux_collection_update,
            ztf_alert_aux_collection,
            lsst_alert_aux_collection,
            winter_alert_aux_collection,
            askap_alert_aux_collection,
            roman_alert_aux_collection,
            jwst_alert_aux_collection,
            schema_cache: SchemaCache::default(),
        };
        Ok(worker)
    }

    fn survey() -> Survey {
        Survey::Decam
    }

    fn output_queue_name(&self) -> String {
        format!("{}_alerts_enrichment_queue", DecamAlertWorker::survey())
    }

    async fn process_alert(&mut self, avro_bytes: &[u8]) -> Result<ProcessAlertStatus, AlertError> {
        let now = Time::now().to_jd();
        let avro_alert =
            decode_decam_alert(&mut self.schema_cache, avro_bytes).inspect_err(as_error!())?;

        let candid = avro_alert.candid;
        let object_id = avro_alert.object_id;
        let ra = avro_alert.candidate.candidate.ra;
        let dec = avro_alert.candidate.candidate.dec;

        let mut prv_candidates = avro_alert.prv_candidates;
        prv_candidates.push(DecamCandidate {
            stack: None,
            ..avro_alert.candidate.clone()
        });
        let mut fp_hists = avro_alert.fp_hists;

        // Sort and deduplicate time series data by jd
        DecamCandidate::sanitize_timeseries(&mut prv_candidates);
        DecamForcedPhot::sanitize_timeseries(&mut fp_hists);
        let light_curve = LightCurve {
            prv_candidates,
            fp_hists,
            stacked: avro_alert.candidate.stack.is_some(),
        };

        let alert = DecamAlert {
            candid,
            object_id: object_id.clone(),
            candidate: avro_alert.candidate,
            coordinates: Coordinates::new(ra, dec),
            created_at: now,
            updated_at: now,
        };

        if self
            .check_alert_exists(candid, &self.alert_collection)
            .await
            .inspect_err(as_error!())?
        {
            return Ok(ProcessAlertStatus::Exists(candid));
        }

        let existing_alert_aux = self.get_existing_aux(&object_id).await?;

        let (match_ra, match_dec) = mean_position(
            light_curve
                .prv_candidates
                .iter()
                .map(|p| (p.candidate.ra, p.candidate.dec)),
        )
        .unwrap_or((ra, dec));
        let survey_matches = Some(
            self.get_survey_matches(
                match_ra,
                match_dec,
                existing_alert_aux
                    .as_ref()
                    .and_then(|aux| aux.aliases.as_ref()),
            )
            .await,
        );
        if let Some(aliases) = &survey_matches {
            self.link_decam_counterparts(&object_id, aliases)
                .await
                .inspect_err(as_error!())?;
        }

        if let Some(existing) = existing_alert_aux {
            self.update_aux(&object_id, &light_curve, &survey_matches, now, &existing)
                .await
                .inspect_err(as_error!())?;
        } else {
            let xmatches = xmatch(
                ra,
                dec,
                &object_id,
                &Survey::Decam,
                &self.xmatch_configs,
                &self.db,
            )
            .await?;
            let host_galaxy = host::associate_with_photometry(
                ra,
                dec,
                &xmatches,
                &self.host_galaxy_config,
                &self.xmatch_configs,
                &Survey::Decam,
                &object_id,
                &self.db,
            )
            .await;
            let mut obj = DecamObject {
                object_id: object_id.clone(),
                prv_candidates: Vec::new(),
                fp_hists: Vec::new(),
                stack_candidates: Vec::new(),
                stack_fp_hists: Vec::new(),
                cross_matches: Some(xmatches),
                host_galaxy,
                aliases: survey_matches,
                coordinates: Coordinates::new(ra, dec),
                created_at: now,
                updated_at: now,
            };
            let points = (
                light_curve.prv_candidates.clone(),
                light_curve.fp_hists.clone(),
            );
            if light_curve.stacked {
                (obj.stack_candidates, obj.stack_fp_hists) = points;
            } else {
                (obj.prv_candidates, obj.fp_hists) = points;
            }
            let result = self.insert_aux(&obj, &self.alert_aux_collection).await;
            if let Err(AlertError::AlertAuxExists) = result {
                debug!(
                    "Alert aux document for object_id {} already exists. Using fallback update.",
                    object_id
                );
                self.update_aux_fallback(&object_id, &light_curve, &obj.aliases, now)
                    .await
                    .inspect_err(as_error!())?;
            } else {
                result.inspect_err(as_error!())?;
            }
        }

        self.format_and_insert_cutouts(
            candid,
            &object_id,
            avro_alert.cutout_science,
            avro_alert.cutout_template,
            avro_alert.cutout_difference,
            &self.alert_cutout_storage,
        )
        .await
        .inspect_err(as_error!())?;

        // Inserted last: an alert in the database implies its aux and cutouts are there too.
        let status = self
            .format_and_insert_alert(candid, &alert, &self.alert_collection)
            .await
            .inspect_err(as_error!())?;

        Ok(status)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::{
        enums::Survey,
        fits::buffer_to_image,
        testing::{
            assert_update_aux_branches_and_fallback, decam_alert_worker,
            drop_alert_from_collections, AlertRandomizer, AuxBranchSnapshot,
            AuxUpdateBranchTestAdapter,
        },
    };

    struct DecamPrvLightcurveGen {
        template: DecamCandidate,
    }

    impl DecamPrvLightcurveGen {
        fn new(template: DecamCandidate) -> Self {
            Self { template }
        }

        fn at_jd(&self, jd: f64) -> DecamCandidate {
            let mut candidate = self.template.clone();
            candidate.jd = jd;
            candidate.candidate.mjd = jd - 2400000.5;
            candidate
        }
    }

    struct DecamFpLightcurveGen {
        template: DecamForcedPhot,
    }

    impl DecamFpLightcurveGen {
        fn new(template: DecamForcedPhot) -> Self {
            Self { template }
        }

        fn at_jd(&self, jd: f64) -> DecamForcedPhot {
            let mut fp = self.template.clone();
            fp.jd = jd;
            fp.fp_hist.mjd = jd - 2400000.5;
            fp
        }
    }

    async fn seed_decam_alert(worker: &mut DecamAlertWorker) -> (i64, String, Vec<u8>) {
        let (candid, object_id, _ra, _dec, bytes_content) =
            AlertRandomizer::new_randomized(Survey::Decam).get().await;
        let status = worker.process_alert(&bytes_content).await.unwrap();
        assert_eq!(status, ProcessAlertStatus::Added(candid));
        (candid, object_id, bytes_content)
    }

    async fn load_aux(worker: &DecamAlertWorker, object_id: &str) -> AlertAuxForUpdate {
        worker.get_existing_aux(object_id).await.unwrap().unwrap()
    }

    async fn set_aux_fields(worker: &DecamAlertWorker, object_id: &str, set_doc: Document) {
        worker
            .alert_aux_collection
            .update_one(doc! { "_id": object_id }, doc! { "$set": set_doc })
            .await
            .unwrap();
    }

    async fn apply_update(
        worker: &mut DecamAlertWorker,
        object_id: &str,
        light_curve: DecamLightCurve,
        survey_matches: &Option<DecamAliases>,
        existing_aux: &AlertAuxForUpdate,
    ) {
        worker
            .update_aux(
                object_id,
                &light_curve,
                survey_matches,
                Time::now().to_jd(),
                existing_aux,
            )
            .await
            .unwrap();
    }

    struct DecamAuxBranchAdapter {
        prv_gen: DecamPrvLightcurveGen,
        fp_gen: DecamFpLightcurveGen,
    }

    #[async_trait::async_trait]
    impl AuxUpdateBranchTestAdapter for DecamAuxBranchAdapter {
        type Worker = DecamAlertWorker;
        type ExistingAux = AlertAuxForUpdate;
        type SurveyMatches = Option<DecamAliases>;
        type Updates = DecamLightCurve;

        async fn load_existing(&self, worker: &Self::Worker, object_id: &str) -> Self::ExistingAux {
            load_aux(worker, object_id).await
        }

        fn snapshot(&self, existing_aux: &Self::ExistingAux) -> AuxBranchSnapshot {
            AuxBranchSnapshot {
                series: vec![
                    existing_aux.prv_candidates.clone(),
                    existing_aux.fp_hists.clone(),
                ],
                version: existing_aux.version,
            }
        }

        fn survey_matches(&self) -> Self::SurveyMatches {
            Some(DecamAliases::default())
        }

        fn empty_updates(&self) -> Self::Updates {
            LightCurve {
                prv_candidates: vec![],
                fp_hists: vec![],
                stacked: false,
            }
        }

        fn updates_at_jds(&mut self, jds: &[f64]) -> Self::Updates {
            assert_eq!(jds.len(), 2);
            LightCurve {
                prv_candidates: vec![self.prv_gen.at_jd(jds[0])],
                fp_hists: vec![self.fp_gen.at_jd(jds[1])],
                stacked: false,
            }
        }

        async fn inject_corrupted_existing(&self, worker: &Self::Worker, object_id: &str) {
            set_aux_fields(
                worker,
                object_id,
                doc! {
                    "prv_candidates": vec![
                        doc! { "jd": 2.0 },
                        doc! { "jd": 1.0 },
                        doc! { "jd": 1.0 },
                    ],
                    "fp_hists": vec![
                        doc! { "jd": 3.0 },
                        doc! { "jd": 2.0 },
                        doc! { "jd": 2.0 },
                    ],
                },
            )
            .await;
        }

        fn expected_repaired_jds(&self) -> Vec<Vec<f64>> {
            vec![vec![1.0, 2.0], vec![2.0, 3.0]]
        }

        async fn inject_non_finite_existing(&self, worker: &Self::Worker, object_id: &str) {
            set_aux_fields(
                worker,
                object_id,
                doc! {
                    "prv_candidates": vec![
                        doc! { "jd": f64::NAN },
                        doc! { "jd": 1.0 },
                    ],
                },
            )
            .await;
        }

        fn expected_non_finite_repaired_jds(&self) -> Vec<Vec<f64>> {
            vec![vec![1.0], vec![2.0, 3.0]]
        }

        async fn apply_update(
            &self,
            worker: &mut Self::Worker,
            object_id: &str,
            updates: Self::Updates,
            survey_matches: &Self::SurveyMatches,
            existing_aux: &Self::ExistingAux,
        ) {
            apply_update(worker, object_id, updates, survey_matches, existing_aux).await;
        }
    }

    #[tokio::test]
    async fn test_decam_alert_from_avro_bytes() {
        let mut alert_worker = decam_alert_worker().await;

        let (candid, object_id, ra, dec, bytes_content) =
            AlertRandomizer::new_randomized(Survey::Decam).get().await;
        let alert = alert_worker
            .schema_cache
            .alert_from_avro_bytes(&bytes_content);
        assert!(alert.is_ok());

        // validate the alert
        let alert: DecamRawAvroAlert = alert.unwrap();
        assert_eq!(alert.publisher, "DESIRT");
        assert_eq!(alert.object_id, object_id);
        assert_eq!(alert.candid, candid);
        assert_eq!(alert.candidate.candidate.ra, ra);
        assert_eq!(alert.candidate.candidate.dec, dec);

        // real-bogus reliability (CNN score) is carried on the candidate
        let reliability = alert.candidate.candidate.reliability.unwrap();
        assert!((reliability - 0.41026598).abs() < 1e-6);

        let prv_candidates = &alert.prv_candidates;
        assert_eq!(prv_candidates.len(), 4);
        let first = &prv_candidates[0];
        assert!((first.candidate.magap - 20.47659).abs() < 1e-6);
        assert!((first.candidate.sigmagap - 0.02946235).abs() < 1e-6);
        assert!((first.jd - 2461284.59611032).abs() < 1e-6);
        assert_eq!(first.candidate.band, Band::I);
        assert_eq!(prv_candidates[1].candidate.band, Band::R);

        assert!(alert.fp_hists.is_empty());

        // validate the cutouts
        assert_eq!(alert.cutout_science.clone().len(), 15021);
        assert_eq!(alert.cutout_template.clone().len(), 15080);
        assert_eq!(alert.cutout_difference.clone().len(), 14959);
    }

    #[test]
    fn test_decam_alert_from_skydiff_packet() {
        let mut schema_cache = SchemaCache::default();
        let mut packet = std::fs::read("tests/data/alerts/decam/skydiff.avro").unwrap();
        let alert = decode_decam_alert(&mut schema_cache, &packet).unwrap();
        assert_eq!(alert.publisher, "skydiff");
        assert_eq!(alert.object_id, "DECAM-8000001000000889");
        assert_eq!(alert.candid, 8000001000003406);

        // a star that got fainter: 5216 +- 491 nJy below the reference
        let candidate = &alert.candidate.candidate;
        assert_eq!(candidate.band, Band::G);
        assert!((candidate.forcediffimflux + 5.216239).abs() < 1e-6);
        assert!((candidate.forcediffimfluxunc - 0.491189).abs() < 1e-6);
        assert!((candidate.magap - 22.1067).abs() < 1e-3);
        assert!((candidate.sigmagap - 0.1022).abs() < 1e-3);
        assert!((candidate.diffmaglim - 23.827).abs() < 1e-3);
        assert!((candidate.reliability.unwrap() - 0.996209).abs() < 1e-6);
        assert!((alert.candidate.snr.unwrap() + 10.6196).abs() < 1e-3);
        assert!((alert.candidate.jd - 2461406.60045037).abs() < 1e-6);

        let bands: Vec<_> = alert
            .prv_candidates
            .iter()
            .map(|p| (&p.candidate.band, p.snr.unwrap() < 0.0))
            .collect();
        assert_eq!(bands, [(&Band::R, true), (&Band::G, true)]);

        assert_eq!(alert.fp_hists.len(), 7);
        let undetected = &alert.fp_hists[2];
        assert!((undetected.snr.unwrap() - 0.2).abs() < 1e-3);
        assert!((undetected.fp_hist.diffmaglim - 19.612).abs() < 1e-3);

        for cutout in [
            &alert.cutout_science,
            &alert.cutout_template,
            &alert.cutout_difference,
        ] {
            assert_eq!(buffer_to_image(cutout).unwrap().len(), 63 * 63);
        }

        // a schema that is not known
        packet[1..5].copy_from_slice(&11u32.to_be_bytes());
        assert!(decode_decam_alert(&mut schema_cache, &packet).is_err());
    }

    #[test]
    fn test_decam_alert_of_a_stack() {
        let packet = std::fs::read("tests/data/alerts/decam/stack.avro").unwrap();
        let alert = decode_decam_alert(&mut SchemaCache::default(), &packet).unwrap();
        assert_eq!(alert.object_id, "DECAM-8000001000000745");

        let stack = alert.candidate.stack.as_ref().unwrap();
        assert_eq!(stack.n_images, 3);
        assert!(stack.is_long());
        let week = Some(604_800);
        assert_eq!(alert.candidate.cadence, week);
        assert!(!alert.fp_hists.is_empty());
        assert!(alert.fp_hists.iter().all(|p| p.cadence == week));
        assert!(alert.prv_candidates.iter().all(|p| p.cadence == week));

        assert!(alert.cutout_science.is_empty() && alert.cutout_template.is_empty());
        let difference = buffer_to_image(&alert.cutout_difference).unwrap();
        assert_eq!(difference.len(), 63 * 63);
    }

    #[tokio::test]
    async fn test_update_aux_branches_and_fallback() {
        let mut worker = decam_alert_worker().await;

        let (candid, object_id, bytes_content) = seed_decam_alert(&mut worker).await;

        let parsed_alert: DecamRawAvroAlert = worker
            .schema_cache
            .alert_from_avro_bytes(&bytes_content)
            .unwrap();
        let candidate = parsed_alert.candidate.candidate.clone();
        let fp_template = DecamForcedPhot::try_from(FpHist {
            mjd: candidate.mjd,
            forcediffimflux: candidate.forcediffimflux,
            forcediffimfluxunc: candidate.forcediffimfluxunc,
            magap: candidate.magap,
            sigmagap: candidate.sigmagap,
            band: candidate.band,
            diffmaglim: candidate.diffmaglim,
        })
        .unwrap();
        let mut adapter = DecamAuxBranchAdapter {
            prv_gen: DecamPrvLightcurveGen::new(parsed_alert.candidate),
            fp_gen: DecamFpLightcurveGen::new(fp_template),
        };

        assert_update_aux_branches_and_fallback(&mut worker, &object_id, &mut adapter).await;

        drop_alert_from_collections(candid, &Survey::Decam)
            .await
            .unwrap();
    }
}
