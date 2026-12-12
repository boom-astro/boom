use super::{
    applecider_postprocess, AcaiModel, AlertWork, AppleCiderFusion, AppleCiderOutputs, BtsBotModel,
    Model, ModelError, ZtfEnrichmentWorker, ZtfPhotometry, APPLECIDER_MODALITIES,
};
use crate::enrichment::remote_inference::{RemoteModel, MAX_BATCH};
use ndarray::Axis;
use std::collections::HashMap;
use tracing::warn;

pub(super) type CiderResult = (AppleCiderFusion, AppleCiderOutputs, Vec<f32>);

#[derive(Default)]
pub(super) struct RemoteResults {
    pub(super) cider: HashMap<usize, CiderResult>,
    pub(super) btsbot: HashMap<usize, f32>,
}

fn append_floats(body: &mut Vec<u8>, values: impl IntoIterator<Item = f32>) {
    body.extend(values.into_iter().flat_map(f32::to_le_bytes));
}

pub(super) fn history_is_public<'a>(
    programid: i32,
    through_jd: f64,
    history: impl Iterator<Item = &'a ZtfPhotometry>,
) -> bool {
    const PUBLIC: i32 = 1;
    programid == PUBLIC
        && history
            .into_iter()
            .all(|p| p.jd > through_jd || p.programid == PUBLIC)
}

fn can_send(item: &AlertWork) -> bool {
    let alert = &item.alert;
    history_is_public(
        item.programid,
        alert.candidate.candidate.jd,
        alert
            .prv_candidates
            .iter()
            .chain(&alert.prv_nondetections)
            .chain(&alert.fp_hists),
    )
}

impl ZtfEnrichmentWorker {
    pub(super) async fn classify_remotely(&self, items: &[AlertWork]) -> RemoteResults {
        if self.remote_inference.is_none() {
            return RemoteResults::default();
        }
        let (cider, btsbot) = tokio::join!(self.remote_cider(items), self.remote_btsbot(items));
        RemoteResults { cider, btsbot }
    }

    async fn remote_cider(&self, items: &[AlertWork]) -> HashMap<usize, CiderResult> {
        let Some(remote) = &self.remote_inference else {
            return HashMap::new();
        };
        if !remote.can_route(RemoteModel::AppleCider) {
            return HashMap::new();
        }
        let indices: Vec<_> = items
            .iter()
            .enumerate()
            .filter_map(|(i, item)| (can_send(item) && item.cider_eligible()).then_some(i))
            .collect();
        let mut result = HashMap::new();
        let deadline = remote.deadline();
        for chunk in indices.chunks(MAX_BATCH) {
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            let (body, detections) = match self.prepare_remote_cider(items, chunk) {
                Ok(batch) => batch,
                Err(error) => {
                    warn!(%error, model = "applecider", "remote batch preparation failed; using local inference");
                    continue;
                }
            };
            let candids: Vec<_> = chunk.iter().map(|&i| items[i].candid).collect();
            let Ok(prediction) = tokio::time::timeout_at(
                deadline,
                remote.predict(RemoteModel::AppleCider, &candids, body),
            )
            .await
            else {
                warn!(
                    model = "applecider",
                    "remote inference deadline exceeded; using local inference"
                );
                break;
            };
            match prediction {
                Ok(outputs) => {
                    let [probs, alpha, embedding]: [Vec<f32>; 3] = match outputs.try_into() {
                        Ok(outputs) => outputs,
                        Err(_) => continue,
                    };
                    if probs.iter().any(|p| !(0.0..=1.0).contains(p))
                        || alpha.iter().any(|a| *a <= 0.0)
                    {
                        warn!(
                            model = "applecider",
                            "remote batch output out of range; using local inference"
                        );
                        continue;
                    }
                    if let Some(rows) = applecider_postprocess::derive_batch(
                        &alpha,
                        &detections,
                        APPLECIDER_MODALITIES,
                    ) {
                        result.extend(chunk.iter().copied().zip(
                            rows.into_iter().zip(embedding.chunks_exact(384)).map(
                                |((fusion, info), embedding)| (fusion, info, embedding.to_vec()),
                            ),
                        ));
                    }
                }
                Err(error) => {
                    warn!(%error, model = "applecider", "remote batch failed; using local inference")
                }
            }
        }
        result
    }

    fn prepare_remote_cider(
        &self,
        items: &[AlertWork],
        chunk: &[usize],
    ) -> Result<(Vec<u8>, Vec<usize>), ModelError> {
        let alerts: Vec<_> = chunk.iter().map(|&i| &items[i].alert).collect();
        let cutouts: Vec<_> = chunk.iter().map(|&i| &items[i].cutouts).collect();
        let props: Vec<_> = chunk
            .iter()
            .map(|&i| &items[i].all_bands_properties)
            .collect();
        let cider = self.models.cider.lock().unwrap();
        let metadata = cider.get_metadata(&alerts, &props)?;
        let images = cider.get_triplet(&cutouts)?;
        let phot = chunk
            .iter()
            .map(|&i| cider.photometry_inputs(items[i].ztf_lightcurve.clone()))
            .collect::<Result<Vec<_>, _>>()?;
        let mut body = Vec::with_capacity(58_696 * chunk.len());
        append_floats(
            &mut body,
            phot.iter().flat_map(|(x, _, _, _)| x.iter().copied()),
        );
        body.extend(
            phot.iter()
                .flat_map(|(_, mask, _, _)| mask.iter().copied().map(u8::from)),
        );
        append_floats(
            &mut body,
            phot.iter().flat_map(|(_, _, x, _)| x.iter().copied()),
        );
        append_floats(&mut body, metadata.iter().copied());
        append_floats(&mut body, images.iter().copied());
        let detections = phot.iter().map(|(_, _, _, n)| *n).collect();
        Ok((body, detections))
    }

    async fn remote_btsbot(&self, items: &[AlertWork]) -> HashMap<usize, f32> {
        let Some(remote) = &self.remote_inference else {
            return HashMap::new();
        };
        if !remote.can_route(RemoteModel::BtsBot) {
            return HashMap::new();
        }
        let indices: Vec<_> = items
            .iter()
            .enumerate()
            .filter_map(|(i, item)| can_send(item).then_some(i))
            .collect();
        let mut result = HashMap::new();
        let deadline = remote.deadline();
        for chunk in indices.chunks(MAX_BATCH) {
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            let alerts: Vec<_> = chunk.iter().map(|&i| &items[i].alert).collect();
            let cutouts: Vec<_> = chunk.iter().map(|&i| &items[i].cutouts).collect();
            let (Ok((image_rows, images)), Ok((meta_rows, metadata))) = (
                AcaiModel::get_triplet_indexed(&cutouts),
                BtsBotModel::get_metadata_indexed(&alerts),
            ) else {
                continue;
            };
            let image_positions: HashMap<_, _> = image_rows
                .into_iter()
                .enumerate()
                .map(|(pos, i)| (i, pos))
                .collect();
            let selected: Vec<_> = meta_rows
                .into_iter()
                .enumerate()
                .filter_map(|(m, i)| image_positions.get(&i).map(|&p| (chunk[i], m, p)))
                .collect();
            if selected.is_empty() {
                continue;
            }
            let mut body = Vec::with_capacity(selected.len() * 47_728);
            for &(_, index, _) in &selected {
                append_floats(&mut body, metadata.row(index).iter().copied());
            }
            let channels_first = images.permuted_axes([0, 3, 1, 2]);
            for &(_, _, index) in &selected {
                append_floats(
                    &mut body,
                    channels_first.index_axis(Axis(0), index).iter().copied(),
                );
            }
            let candids: Vec<_> = selected.iter().map(|&(i, _, _)| items[i].candid).collect();
            let Ok(prediction) = tokio::time::timeout_at(
                deadline,
                remote.predict(RemoteModel::BtsBot, &candids, body),
            )
            .await
            else {
                warn!(
                    model = "btsbot",
                    "remote inference deadline exceeded; using local inference"
                );
                break;
            };
            match prediction {
                Ok(mut outputs) => {
                    if let Some(logits) = outputs.pop() {
                        result.extend(
                            selected
                                .into_iter()
                                .zip(logits)
                                .map(|((i, _, _), x)| (i, 1.0 / (1.0 + (-x).exp()))),
                        );
                    }
                }
                Err(error) => {
                    warn!(%error, model = "btsbot", "remote batch failed; using local inference")
                }
            }
        }
        result
    }
}
