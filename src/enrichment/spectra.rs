use std::marker::PhantomData;

use crate::alert::{SpectralSurvey, SpectrumCandidate};
use crate::conf::AppConfig;
use crate::enrichment::{fetch_alerts, EnrichmentWorker, EnrichmentWorkerError};
use crate::utils::db::mongify;
use crate::utils::enums::Survey;
use apache_avro_derive::AvroSchema;
use mongodb::bson::{doc, Document};
use mongodb::options::{UpdateOneModel, WriteModel};
use tracing::{instrument, warn};

/// Spectra closer together than this, in days, belong to one epoch; matches the
/// 12-hour minimum baseline of the archival repeat-RV search.
pub const EPOCH_SEPARATION_DAYS: f64 = 0.5;

pub fn create_spectra_alert_pipeline(survey: &Survey) -> Vec<Document> {
    vec![
        doc! { "$match": { "_id": { "$in": [] } } },
        doc! { "$project": { "objectId": 1, "candidate": 1 } },
        doc! {
            "$lookup": {
                "from": format!("{}_alerts_aux", survey),
                "localField": "objectId",
                "foreignField": "_id",
                "as": "aux"
            }
        },
        doc! {
            "$project": {
                "objectId": 1,
                "candidate": 1,
                "spectra": { "$ifNull": [{ "$arrayElemAt": ["$aux.spectra", 0] }, []] },
            }
        },
    ]
}

#[derive(Debug, serde::Deserialize, serde::Serialize)]
pub struct SpectrumAlertForEnrichment {
    #[serde(rename = "_id")]
    pub candid: i64,
    #[serde(rename = "objectId")]
    pub object_id: String,
    pub candidate: SpectrumCandidate,
    #[serde(default)]
    pub spectra: Vec<SpectrumCandidate>,
}

/// What a spectrum adds to its object, within one survey.
#[derive(Debug, Clone, Default, PartialEq, serde::Deserialize, serde::Serialize, AvroSchema)]
pub struct SpectraAlertProperties {
    /// Distinct exposures the object holds, this one included.
    pub n_spectra: i32,
    /// Groups of non-coadd spectra separated by more than `EPOCH_SEPARATION_DAYS`.
    pub n_epochs: i32,
    pub first_spectrum: bool,
    /// A non-coadd spectrum more than `EPOCH_SEPARATION_DAYS` from every other one.
    pub new_epoch: bool,
    /// km/s, this spectrum minus the other epoch of the most significant pair
    /// measured by the same pipeline; native zero points cancel within a pipeline.
    pub rv_delta: Option<f64>,
    pub rv_delta_sig: Option<f64>,
}

fn count_epochs<'a>(spectra: impl Iterator<Item = &'a SpectrumCandidate>) -> i32 {
    let mut jds: Vec<f64> = spectra.filter(|s| !s.coadd).map(|s| s.jd).collect();
    jds.sort_by(f64::total_cmp);
    let gaps = jds
        .windows(2)
        .filter(|pair| pair[1] - pair[0] > EPOCH_SEPARATION_DAYS)
        .count();
    if jds.is_empty() {
        0
    } else {
        gaps as i32 + 1
    }
}

fn usable_rv(spectrum: &SpectrumCandidate) -> Option<(f64, f64)> {
    match (spectrum.good, spectrum.rv, spectrum.rv_err) {
        (true, Some(rv), Some(err)) if err > 0.0 && rv.is_finite() => Some((rv as f64, err as f64)),
        _ => None,
    }
}

/// `spectra` is the object's history and includes `current`.
///
/// Only spectra shared with every group that can see `current` take part, so a
/// FRITZ property never reveals a spectrum to a group outside its own.
pub fn spectra_properties(
    current: &SpectrumCandidate,
    spectra: &[SpectrumCandidate],
) -> SpectraAlertProperties {
    let others: Vec<&SpectrumCandidate> = spectra
        .iter()
        .filter(|s| s.exposure_id != current.exposure_id)
        .filter(|s| current.groups.iter().all(|g| s.groups.contains(g)))
        .collect();
    let separate =
        |other: &SpectrumCandidate| (other.jd - current.jd).abs() > EPOCH_SEPARATION_DAYS;

    let new_epoch = !current.coadd && others.iter().filter(|o| !o.coadd).all(|o| separate(o));

    let mut best: Option<(f64, f64)> = None;
    if let (false, Some((rv, err))) = (current.coadd, usable_rv(current)) {
        for other in others
            .iter()
            .filter(|o| !o.coadd && o.pipeline == current.pipeline && separate(o))
        {
            if let Some((other_rv, other_err)) = usable_rv(other) {
                let delta = rv - other_rv;
                let sig = delta.abs() / err.hypot(other_err);
                if best.is_none_or(|(_, best_sig)| sig > best_sig) {
                    best = Some((delta, sig));
                }
            }
        }
    }

    let exposures: std::collections::HashSet<&str> =
        others.iter().map(|o| o.exposure_id.as_str()).collect();
    SpectraAlertProperties {
        n_spectra: exposures.len() as i32 + 1,
        n_epochs: count_epochs(others.iter().copied().chain(std::iter::once(current))),
        first_spectrum: !others
            .iter()
            .any(|o| (o.jd, o.exposure_id.as_str()) < (current.jd, current.exposure_id.as_str())),
        new_epoch,
        rv_delta: best.map(|(delta, _)| delta),
        rv_delta_sig: best.map(|(_, sig)| sig),
    }
}

pub struct SpectraEnrichmentWorker<S: SpectralSurvey> {
    input_queue: String,
    output_queue: String,
    client: mongodb::Client,
    alert_collection: mongodb::Collection<Document>,
    alert_pipeline: Vec<Document>,
    _survey: PhantomData<S>,
}

#[async_trait::async_trait]
impl<S: SpectralSurvey> EnrichmentWorker for SpectraEnrichmentWorker<S> {
    #[instrument(err)]
    async fn new(
        config_path: &str,
        _shared_models: Option<std::sync::Arc<crate::enrichment::models::SharedModels>>,
    ) -> Result<Self, EnrichmentWorkerError> {
        let config = AppConfig::from_path(config_path)?;
        let db: mongodb::Database = config.build_db().await?;
        Ok(SpectraEnrichmentWorker {
            input_queue: S::SURVEY.enrichment_input_queue(),
            output_queue: S::SURVEY.filter_input_queue(),
            client: db.client().clone(),
            alert_collection: db.collection(&format!("{}_alerts", S::SURVEY)),
            alert_pipeline: create_spectra_alert_pipeline(&S::SURVEY),
            _survey: PhantomData,
        })
    }

    fn survey() -> Survey {
        S::SURVEY
    }

    fn disable_babamul(&mut self) {}

    fn input_queue_name(&self) -> String {
        self.input_queue.clone()
    }

    fn output_queue_name(&self) -> String {
        self.output_queue.clone()
    }

    #[instrument(skip_all, err)]
    async fn process_alerts(
        &mut self,
        candids: &[i64],
    ) -> Result<Vec<String>, EnrichmentWorkerError> {
        let alerts: Vec<SpectrumAlertForEnrichment> =
            fetch_alerts(candids, &self.alert_pipeline, &self.alert_collection).await?;
        if alerts.len() != candids.len() {
            warn!(
                "only {} alerts fetched from {} candids",
                alerts.len(),
                candids.len()
            );
        }
        if alerts.is_empty() {
            return Ok(vec![]);
        }

        let now = flare::Time::now().to_jd();
        let mut updates = Vec::with_capacity(alerts.len());
        let mut processed = Vec::with_capacity(alerts.len());
        for alert in alerts {
            let properties = spectra_properties(&alert.candidate, &alert.spectra);
            updates.push(WriteModel::UpdateOne(
                UpdateOneModel::builder()
                    .namespace(self.alert_collection.namespace())
                    .filter(doc! { "_id": alert.candid })
                    .update(doc! { "$set": {
                        "properties": mongify(&properties),
                        "updated_at": now,
                    }})
                    .build(),
            ));
            processed.push(alert.candid.to_string());
        }
        self.client.bulk_write(updates).await?;
        Ok(processed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spectrum(exposure_id: &str, jd: f64, rv: Option<f32>) -> SpectrumCandidate {
        SpectrumCandidate {
            exposure_id: exposure_id.to_string(),
            release: None,
            revision: 1,
            pipeline: "rvspecfit".to_string(),
            instrument: None,
            jd,
            ra: 10.0,
            dec: 20.0,
            coadd: false,
            snr: Some(20.0),
            rv,
            rv_err: rv.map(|_| 3.0),
            z: None,
            z_err: None,
            class: None,
            subclass: None,
            good: true,
            flags: None,
            gaia_dr3_id: None,
            fits_url: None,
            fits_md5: None,
            groups: vec![],
        }
    }

    #[test]
    fn a_lone_spectrum_is_first_and_a_new_epoch() {
        let current = spectrum("a", 2460000.0, Some(10.0));
        let props = spectra_properties(&current, std::slice::from_ref(&current));
        assert_eq!(props.n_spectra, 1);
        assert_eq!(props.n_epochs, 1);
        assert!(props.first_spectrum);
        assert!(props.new_epoch);
        assert_eq!(props.rv_delta, None);
    }

    #[test]
    fn same_night_spectra_share_an_epoch() {
        let earlier = spectrum("a", 2460000.0, Some(10.0));
        let current = spectrum("b", 2460000.2, Some(80.0));
        let props = spectra_properties(&current, &[earlier, current.clone()]);
        assert_eq!(props.n_epochs, 1);
        assert!(!props.new_epoch);
        assert_eq!(props.rv_delta, None, "same-night pairs give no RV baseline");
    }

    #[test]
    fn rv_delta_takes_the_most_significant_same_pipeline_pair() {
        let a = spectrum("a", 2460000.0, Some(10.0));
        let b = spectrum("b", 2460010.0, Some(40.0));
        let mut other_pipeline = spectrum("c", 2460020.0, Some(-200.0));
        other_pipeline.pipeline = "redrock".to_string();
        let mut coadd = spectrum("d", 2460030.0, Some(500.0));
        coadd.coadd = true;
        let current = spectrum("e", 2460040.0, Some(70.0));
        let props = spectra_properties(&current, &[a, b, other_pipeline, coadd, current.clone()]);
        assert_eq!(props.n_spectra, 5);
        assert_eq!(props.n_epochs, 4);
        assert!(props.new_epoch);
        assert_eq!(props.rv_delta, Some(60.0));
        let sig = props.rv_delta_sig.unwrap();
        assert!((sig - 60.0 / 18.0_f64.sqrt()).abs() < 1e-9);
    }

    #[test]
    fn fritz_properties_ignore_spectra_outside_the_groups() {
        let mut private = spectrum("a", 2460000.0, Some(10.0));
        private.groups = vec![2];
        let mut shared = spectrum("b", 2460005.0, Some(30.0));
        shared.groups = vec![1, 2];
        let mut current = spectrum("c", 2460010.0, Some(90.0));
        current.groups = vec![1];
        let props = spectra_properties(&current, &[private, shared, current.clone()]);
        assert_eq!(props.n_spectra, 2);
        assert_eq!(props.rv_delta, Some(60.0));
    }

    #[test]
    fn a_bad_spectrum_contributes_no_rv() {
        let a = spectrum("a", 2460000.0, Some(10.0));
        let mut current = spectrum("b", 2460010.0, Some(90.0));
        current.good = false;
        let props = spectra_properties(&current, &[a, current.clone()]);
        assert_eq!(props.rv_delta, None);
        assert!(props.new_epoch);
    }
}
