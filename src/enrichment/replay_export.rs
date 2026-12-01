// Included as a child module of boom::enrichment::ztf.
use super::*;
use crate::alert::{SchemaCache, TimeSeries, ZtfForcedPhot, ZtfPrvCandidate, ZtfRawAvroAlert};
use crate::enrichment::models::CiderFusionModel;
use crate::utils::cutouts::AlertCutout;
use std::error::Error;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};

type ReplayRow = (
    ZtfAlertForEnrichment,
    AllBandsProperties,
    AlertCutout,
    Vec<PhotometryMag>,
);

fn public_row(mut raw: ZtfRawAvroAlert) -> Result<Option<ReplayRow>, Box<dyn Error>> {
    if raw.candidate.candidate.programid != 1 {
        return Ok(None);
    }
    let (mut detections, mut nondetections): (Vec<_>, Vec<_>) = raw
        .prv_candidates
        .take()
        .unwrap_or_default()
        .into_iter()
        .partition(|p| p.prv_candidate.magpsf.is_some());
    let mut forced = raw.fp_hists.take().unwrap_or_default();
    if !detections
        .iter()
        .any(|point| point.prv_candidate.jd == raw.candidate.candidate.jd)
    {
        detections.push(ZtfPrvCandidate::try_from(&raw.candidate)?);
    }
    ZtfPrvCandidate::sanitize_timeseries(&mut detections);
    ZtfPrvCandidate::sanitize_timeseries(&mut nondetections);
    ZtfForcedPhot::sanitize_timeseries(&mut forced);
    // Use the same BSON representation and deserializers as the enrichment worker.
    let alert: ZtfAlertForEnrichment = mongodb::bson::from_document(doc! {
        "_id": raw.candid,
        "objectId": raw.object_id,
        "candidate": mongodb::bson::to_bson(&raw.candidate)?,
        "prv_candidates": mongodb::bson::to_bson(&detections)?,
        "prv_nondetections": mongodb::bson::to_bson(&nondetections)?,
        "fp_hists": mongodb::bson::to_bson(&forced)?,
    })?;
    let (properties, features, _, _, photometry) = ZtfEnrichmentWorker::alert_properties(
        &alert,
        &HashMap::new(),
        &SsoHistory::default(),
        &HashMap::new(),
    )?;
    if properties.rock
        || photometry.len() < CIDER_MIN_PHOTOMETRY_POINTS
        || photometry.last().unwrap().time - photometry[0].time > CIDER_MAX_LC_SPAN_DAYS
    {
        return Ok(None);
    }
    let cutouts = AlertCutout {
        candid: raw.candid,
        cutout_science: raw.cutout_science,
        cutout_template: raw.cutout_template,
        cutout_difference: raw.cutout_difference,
    };
    Ok(Some((alert, features, cutouts, photometry)))
}

fn write_f32(file: &mut impl Write, values: impl Iterator<Item = f32>) -> std::io::Result<()> {
    for value in values {
        file.write_all(&value.to_le_bytes())?;
    }
    Ok(())
}

fn write_batch(
    model: &CiderFusionModel,
    rows: &[ReplayRow],
    path: &Path,
) -> Result<(), Box<dyn Error>> {
    let alerts: Vec<_> = rows.iter().map(|row| &row.0).collect();
    let features: Vec<_> = rows.iter().map(|row| &row.1).collect();
    let cutouts: Vec<_> = rows.iter().map(|row| &row.2).collect();
    let meta = model.get_metadata(&alerts, &features)?;
    let images = model.get_triplet(&cutouts)?;
    let photometry = rows
        .iter()
        .map(|row| model.photometry_inputs(row.3.clone()))
        .collect::<Result<Vec<_>, _>>()?;
    let ids: Vec<_> = alerts.iter().map(|alert| alert.candid).collect();
    let detections: Vec<_> = photometry.iter().map(|(_, _, _, count)| *count).collect();
    let header = serde_json::to_vec(&serde_json::json!({
        "version": 1, "candids": ids, "detections": detections,
    }))?;
    let mut file = BufWriter::new(std::fs::File::create(path)?);
    file.write_all(&(header.len() as u32).to_le_bytes())?;
    file.write_all(&header)?;
    for (values, _, _, _) in &photometry {
        write_f32(&mut file, values.iter().copied())?;
    }
    for (_, mask, _, _) in &photometry {
        for value in mask {
            file.write_all(&[u8::from(*value)])?;
        }
    }
    for (_, _, values, _) in &photometry {
        write_f32(&mut file, values.iter().copied())?;
    }
    write_f32(&mut file, meta.iter().copied())?;
    write_f32(&mut file, images.iter().copied())?;
    file.flush()?;
    Ok(())
}

#[derive(Deserialize)]
struct CalibrationRow {
    detections: usize,
    local_alpha: Vec<f32>,
    remote_alpha: Vec<f32>,
}

fn probabilities(p: AppleCiderClassProbs) -> [f32; 8] {
    [
        p.agn_like,
        p.accreting_wd_var,
        p.other_stellar_var,
        p.tde,
        p.ia_like_sn,
        p.stripped_envelope_sn,
        p.h_rich_ccsn,
        p.superluminous_sn,
    ]
}

pub fn compare_calibrated(input: &Path) -> Result<(), Box<dyn Error>> {
    let rows: Vec<CalibrationRow> = serde_json::from_reader(std::fs::File::open(input)?)?;
    let mut max_probability_delta = 0.0_f32;
    let mut decisions_agree = 0;
    for row in &rows {
        let (local, _) =
            applecider_postprocess::derive(&row.local_alpha, row.detections, APPLECIDER_MODALITIES)
                .ok_or("Invalid local calibration input")?;
        let (remote, _) = applecider_postprocess::derive(
            &row.remote_alpha,
            row.detections,
            APPLECIDER_MODALITIES,
        )
        .ok_or("Invalid remote calibration input")?;
        decisions_agree += usize::from(
            local.decision_label == remote.decision_label
                && local.decision_level == remote.decision_level
                && local.abstain_completely == remote.abstain_completely,
        );
        for (a, b) in probabilities(local.class_probabilities)
            .into_iter()
            .zip(probabilities(remote.class_probabilities))
        {
            max_probability_delta = max_probability_delta.max((a - b).abs());
        }
    }
    println!(
        "{}",
        serde_json::to_string_pretty(&serde_json::json!({
            "alerts": rows.len(), "decision_agreement": decisions_agree,
            "max_calibrated_probability_delta": max_probability_delta,
        }))?
    );
    if rows.is_empty() || decisions_agree != rows.len() || max_probability_delta > 1e-5 {
        return Err("Calibrated replay outputs differ".into());
    }
    Ok(())
}

pub fn export(
    model: &str,
    input: &Path,
    output: &Path,
    batch_size: usize,
    limit: usize,
) -> Result<(), Box<dyn Error>> {
    if !(1..=64).contains(&batch_size) || limit == 0 {
        return Err("expected batch size 1–64 and a positive alert limit".into());
    }
    std::fs::create_dir(output)?;
    let model = CiderFusionModel::new(model)?;
    let mut files: Vec<PathBuf> = std::fs::read_dir(input)?
        .map(|entry| entry.map(|entry| entry.path()))
        .collect::<std::io::Result<_>>()?;
    files.retain(|path| path.extension().is_some_and(|ext| ext == "avro"));
    files.sort();
    let mut schema_cache = SchemaCache::default();
    let mut rows = Vec::with_capacity(batch_size);
    let mut seen = std::collections::HashSet::new();
    let (mut eligible, mut batches, mut invalid) = (0, 0, 0);
    for path in files {
        let bytes = std::fs::read(path)?;
        let row = match schema_cache
            .alert_from_avro_bytes(&bytes)
            .map_err(|error| Box::new(error) as Box<dyn Error>)
            .and_then(public_row)
        {
            Ok(Some(row)) if !seen.contains(&row.0.candid) => row,
            Ok(_) => continue,
            Err(_) => {
                invalid += 1;
                continue;
            }
        };
        if model.get_triplet(&[&row.2]).is_err() || model.photometry_inputs(row.3.clone()).is_err()
        {
            invalid += 1;
            continue;
        }
        seen.insert(row.0.candid);
        rows.push(row);
        eligible += 1;
        if rows.len() == batch_size || eligible == limit {
            write_batch(
                &model,
                &rows,
                &output.join(format!("batch-{batches:03}.bin")),
            )?;
            batches += 1;
            rows.clear();
        }
        if eligible == limit {
            break;
        }
    }
    if !rows.is_empty() {
        write_batch(
            &model,
            &rows,
            &output.join(format!("batch-{batches:03}.bin")),
        )?;
        batches += 1;
    }
    if eligible == 0 {
        return Err("no eligible public ZTF alerts".into());
    }
    eprintln!("Exported {eligible} alerts in {batches} batches ({invalid} unusable packets)");
    Ok(())
}
