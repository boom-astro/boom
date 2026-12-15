use super::context::TaskContext;
use super::ledger::{MutationTarget, Operation};
use super::TaskError;
use crate::utils::discovery::{
    fails_two_night_rule, held_to_precision, hold_to_precision, load_positions, with_mag_spread,
    with_ztf_images,
};
use crate::utils::enums::Survey;
use crate::utils::heliolinc::{night_magnitude_spread, LinkConfig, State};
use crate::utils::identify::{predict_radec_from, KnownRule};
use crate::utils::linking::{angular_separation_deg, Detection, TrackletConfig};
use crate::utils::mpcorb::{elements_from_document, ORBITS_COLLECTION};
use crate::utils::nbody::{load_planets, propagate_all};
use crate::utils::sso_geometry::{OrbitalElements, ZTF};
use crate::utils::tracks::{
    acquire_lock, alerts_by_survey, bridged, commit_upsert, delete_track, detection_id, observed,
    release_lock, renew_lock, stamp_members, summarise, within_reach, Member, StoredTrack,
    TracksLock, UpsertPlan, COUNTERS_COLLECTION, LOCK_RENEW_EVERY, TRACKS_COLLECTION,
};
use futures::TryStreamExt;
use mongodb::bson::{doc, Document};
use mongodb::Database;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::time::{Duration, Instant};
use utoipa::ToSchema;

pub const TASK_TYPE: &str = "hold_tracks_to_precision";

const MAX_BATCH_SIZE: usize = 1_000;
const LOCK_RETRY: Duration = Duration::from_secs(30);
const ON_KNOWN_ORBIT_ARCSEC: f64 = 5.0;
const MIN_BRIDGED_GAP_DAYS: f64 = 7.0;

fn default_batch_size() -> usize {
    100
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct HoldTracksToPrecisionParams {
    #[serde(default)]
    pub dry_run: bool,
    /// Start after this track id, e.g. the one a canceled run stopped at.
    #[serde(default)]
    pub after: Option<String>,
    /// Tracks checked per hold of the tracks lock.
    #[serde(default = "default_batch_size")]
    pub batch_size: usize,
}

impl HoldTracksToPrecisionParams {
    pub fn validate(&self) -> Result<(), String> {
        if self.batch_size == 0 || self.batch_size > MAX_BATCH_SIZE {
            return Err(format!("batch_size must be between 1 and {MAX_BATCH_SIZE}"));
        }
        Ok(())
    }
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct Counts {
    unchanged: u64,
    not_checked: u64,
    cleaned: u64,
    #[serde(default)]
    cleaned_on_known_orbit: u64,
    deleted: u64,
    detections_dropped: u64,
    #[serde(default)]
    known_objects_dropped: u64,
    #[serde(default)]
    renamed: u64,
    #[serde(default)]
    cleaned_beyond_arc: u64,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct Pass {
    last_id: Option<String>,
    tracks: u64,
    by_survey: BTreeMap<String, Counts>,
    missing_alerts: u64,
    unreadable: u64,
    failed: u64,
}

impl Pass {
    fn total(&self, field: fn(&Counts) -> u64) -> u64 {
        self.by_survey.values().map(field).sum()
    }

    fn summary(&self) -> String {
        format!(
            "{} cleaned, {} deleted, {} known-object detections dropped",
            self.total(|c| c.cleaned),
            self.total(|c| c.deleted),
            self.total(|c| c.known_objects_dropped)
        )
    }
}

enum Outcome {
    MissingAlerts,
    NotChecked,
    Unchanged,
    Cleaned(UpsertPlan, Against),
    Deleted(&'static str),
}

#[derive(Clone, Copy)]
enum Against {
    Fit,
    KnownOrbit,
    KnownObjects,
    BeyondArc,
}

fn failed(e: impl std::fmt::Display) -> TaskError {
    TaskError::Failed(e.to_string())
}

fn after(last_id: &Option<String>) -> Document {
    match last_id {
        Some(id) => doc! { "_id": { "$gt": id } },
        None => doc! {},
    }
}

pub(super) fn surveys_of(members: &[Member]) -> String {
    let mut surveys: Vec<&str> = members.iter().map(|(survey, _)| survey.as_str()).collect();
    surveys.sort_unstable();
    surveys.dedup();
    surveys.join("+")
}

async fn known_objects(
    db: &Database,
    members: &[Member],
) -> Result<HashMap<i64, String>, mongodb::error::Error> {
    let mut known = HashMap::new();
    let Some(ids) = alerts_by_survey(members).remove(&Survey::Decam) else {
        return Ok(known);
    };
    for chunk in ids.chunks(10_000) {
        let mut cursor = db
            .collection::<Document>(&format!("{}_alerts", Survey::Decam))
            .find(doc! { "_id": { "$in": chunk }, "properties.sso.is_sso": true })
            .projection(doc! { "properties.sso.designation": 1 })
            .await?;
        while let Some(doc) = cursor.try_next().await? {
            let designation = doc
                .get_document("properties")
                .and_then(|p| p.get_document("sso"))
                .and_then(|s| s.get_str("designation"));
            if let (Ok(id), Ok(designation)) = (doc.get_i64("_id"), designation) {
                known.insert(detection_id(&Survey::Decam, id), designation.to_string());
            }
        }
    }
    Ok(known)
}

struct Identity<'a> {
    renamed: Option<&'a str>,
    others: Vec<(Member, &'a str)>,
}

fn known_identity<'a>(
    track: &StoredTrack,
    known: &'a HashMap<i64, String>,
    positions: &HashMap<i64, Detection>,
) -> Identity<'a> {
    let matched: Vec<(Member, &'a str)> = track
        .member_keys()
        .into_iter()
        .filter_map(|member| {
            let designation = known.get(&detection_id(&member.0, member.1))?;
            Some((member, designation.as_str()))
        })
        .collect();
    let mut by_object: HashMap<&'a str, (usize, HashSet<i64>)> = HashMap::new();
    for ((survey, id), designation) in &matched {
        let (count, nights) = by_object.entry(*designation).or_default();
        *count += 1;
        if let Some(d) = positions.get(&detection_id(survey, *id)) {
            nights.insert(d.night());
        }
    }
    let rule = KnownRule::default();
    let majority = by_object
        .into_iter()
        .find(|(_, (count, nights))| {
            *count as f64 >= rule.min_fraction * track.members.len() as f64
                && nights.len() >= rule.min_nights
        })
        .map(|(designation, _)| designation);
    let own = majority.or(track.designation.as_deref());
    Identity {
        renamed: majority.filter(|d| track.designation.as_deref() != Some(*d)),
        others: matched
            .into_iter()
            .filter(|(_, d)| Some(*d) != own)
            .collect(),
    }
}

fn beyond_arc(track: &StoredTrack, positions: &HashMap<i64, Detection>) -> Vec<Member> {
    let Some(orbit) = track.orbit else {
        return Vec::new();
    };
    let found: Vec<(Member, &Detection)> = track
        .member_keys()
        .into_iter()
        .filter_map(|m| {
            let d = positions.get(&detection_id(&m.0, m.1))?;
            Some((m, d))
        })
        .collect();
    let all: Vec<&Detection> = found.iter().map(|(_, d)| *d).collect();
    let nights: BTreeSet<i64> = all.iter().map(|d| d.night()).collect();
    if nights.len() < 3 {
        return Vec::new();
    }
    let state = State {
        pos: orbit.pos,
        vel: orbit.vel,
    };
    let spread = night_magnitude_spread(&state, orbit.epoch_jd, &all);
    let mut gone = Vec::new();
    for night in [nights.first(), nights.last()].into_iter().flatten() {
        let (lone, rest): (Vec<&(Member, &Detection)>, Vec<_>) =
            found.iter().partition(|(_, d)| d.night() == *night);
        let own: Vec<f64> = rest.iter().map(|(_, d)| d.jd).collect();
        let (first, last) = own
            .iter()
            .fold((f64::MAX, f64::MIN), |(lo, hi), &j| (lo.min(j), hi.max(j)));
        let gap = |jd: f64| (first - jd).max(jd - last);
        let Some(jd) = lone
            .iter()
            .map(|(_, d)| d.jd)
            .min_by(|a, b| gap(*a).total_cmp(&gap(*b)))
        else {
            continue;
        };
        if gap(jd) >= MIN_BRIDGED_GAP_DAYS && !within_reach(&own, jd) && !bridged(&own, jd, spread)
        {
            gone.extend(lone.into_iter().map(|(m, _)| m.clone()));
        }
    }
    gone
}

fn without(plan: UpsertPlan, gone: &[Member]) -> UpsertPlan {
    let (mut members, mut epochs, mut dropped) = (Vec::new(), Vec::new(), plan.dropped.clone());
    for (member, epoch) in plan.members.iter().zip(&plan.epochs) {
        if gone.contains(member) {
            dropped.push(member.clone());
        } else {
            members.push(member.clone());
            epochs.push(*epoch);
        }
    }
    let (n_detections, n_nights, arc_days, first_jd, last_jd) =
        summarise(&observed(&members, &epochs, &plan.itf));
    UpsertPlan {
        members,
        epochs,
        n_detections,
        n_nights,
        arc_days,
        first_jd,
        last_jd,
        dropped,
        ..plan
    }
}

async fn settle(
    db: &Database,
    plan: UpsertPlan,
    positions: &HashMap<i64, Detection>,
    against: Against,
) -> Result<Outcome, mongodb::error::Error> {
    let plan = with_mag_spread(db, plan, &HashMap::new(), positions).await?;
    let plan = with_ztf_images(db, plan, &HashMap::new(), positions).await?;
    if !plan.meets(
        TrackletConfig::default().min_detections,
        LinkConfig::default().min_nights,
    ) {
        return Ok(Outcome::Deleted("too few detections or nights left"));
    }
    if fails_two_night_rule(&plan, plan.kind.as_deref()) {
        return Ok(Outcome::Deleted(
            "unidentified over two nights and failing the two-night rule",
        ));
    }
    Ok(Outcome::Cleaned(plan, against))
}

async fn vet(
    db: &Database,
    track: &StoredTrack,
    positions: &HashMap<i64, Detection>,
    identity: &Identity<'_>,
) -> Result<Outcome, mongodb::error::Error> {
    let mut plan = UpsertPlan::from(track.clone());
    let Some(epochs) = plan
        .members
        .iter()
        .map(|(survey, id)| positions.get(&detection_id(survey, *id)).map(|d| d.jd))
        .collect::<Option<Vec<f64>>>()
    else {
        return Ok(Outcome::MissingAlerts);
    };
    if plan.epochs.len() != plan.members.len() {
        plan.epochs = epochs;
    }
    if let Some(designation) = identity.renamed {
        plan.designation = Some(designation.to_string());
    }
    let mut far = beyond_arc(track, positions);
    if let (false, Some(designation)) = (far.is_empty(), plan.designation.as_deref()) {
        if let Some(elements) = known_orbit(db, designation).await? {
            if let Some(on) = on_known_orbit(&elements, &plan.members, positions) {
                if 2 * on.iter().filter(|&&on| on).count() > on.len() {
                    far.retain(|m| !plan.members.iter().zip(&on).any(|(k, &on)| on && k == m));
                }
            }
        }
    }
    let gone: Vec<Member> = identity
        .others
        .iter()
        .map(|(m, _)| m.clone())
        .chain(far.iter().cloned())
        .collect();
    if !gone.is_empty() {
        plan = without(plan, &gone);
        if !plan.meets(
            TrackletConfig::default().min_detections,
            LinkConfig::default().min_nights,
        ) {
            return Ok(Outcome::Deleted("too few detections or nights left"));
        }
    }
    let against = if far.is_empty() {
        Against::KnownObjects
    } else {
        Against::BeyondArc
    };
    let changed = identity.renamed.is_some() || !gone.is_empty();
    Ok(
        match check(db, plan.clone(), positions, gone.len(), against).await? {
            Outcome::Unchanged | Outcome::NotChecked if changed => {
                settle(db, plan, positions, against).await?
            }
            outcome => outcome,
        },
    )
}

async fn check(
    db: &Database,
    plan: UpsertPlan,
    positions: &HashMap<i64, Detection>,
    already: usize,
    against_already: Against,
) -> Result<Outcome, mongodb::error::Error> {
    if !held_to_precision(&plan) {
        return Ok(Outcome::NotChecked);
    }
    let run = HashMap::new();
    if let Some(designation) = plan.designation.as_deref() {
        if let Some(elements) = known_orbit(db, designation).await? {
            if let Some(on) = on_known_orbit(&elements, &plan.members, positions) {
                if let Some(outcome) = keep_on_known_orbit(db, &plan, &on, &run, positions).await? {
                    return Ok(outcome);
                }
            }
        }
    }
    let Some(plan) = hold_to_precision(db, plan, &run, positions).await? else {
        return Ok(Outcome::Deleted(
            "too many detections beyond their astrometric precision",
        ));
    };
    if plan.dropped.is_empty() {
        return Ok(Outcome::Unchanged);
    }
    let against = if plan.dropped.len() == already {
        against_already
    } else {
        Against::Fit
    };
    settle(db, plan, positions, against).await
}

async fn known_orbit(
    db: &Database,
    designation: &str,
) -> Result<Option<OrbitalElements>, mongodb::error::Error> {
    Ok(db
        .collection::<Document>(ORBITS_COLLECTION)
        .find_one(doc! { "_id": designation })
        .await?
        .as_ref()
        .and_then(elements_from_document))
}

fn on_known_orbit(
    elements: &OrbitalElements,
    members: &[Member],
    positions: &HashMap<i64, Detection>,
) -> Option<Vec<bool>> {
    let detections: Vec<&Detection> = members
        .iter()
        .map(|(survey, id)| positions.get(&detection_id(survey, *id)))
        .collect::<Option<_>>()?;
    let mut epochs: Vec<f64> = detections.iter().map(|d| d.jd).collect();
    epochs.sort_by(f64::total_cmp);
    epochs.dedup();
    let propagated = propagate_all(std::slice::from_ref(elements), &epochs, 0)
        .ok()?
        .pop()?;
    detections
        .iter()
        .map(|d| {
            let at = propagated
                .get(epochs.partition_point(|&jd| jd < d.jd))
                .copied()
                .flatten()?;
            let (ra, dec) = predict_radec_from(&at, d.jd, &d.site.unwrap_or(ZTF));
            Some(angular_separation_deg(ra, dec, d.ra, d.dec) * 3600.0 <= ON_KNOWN_ORBIT_ARCSEC)
        })
        .collect()
}

async fn keep_on_known_orbit(
    db: &Database,
    plan: &UpsertPlan,
    on: &[bool],
    run: &HashMap<i64, &Detection>,
    positions: &HashMap<i64, Detection>,
) -> Result<Option<Outcome>, mongodb::error::Error> {
    let kept = on.iter().filter(|&&on| on).count();
    if kept == on.len() {
        return Ok(Some(Outcome::Unchanged));
    }
    if 2 * kept <= on.len() {
        return Ok(None);
    }
    let gone: Vec<Member> = plan
        .members
        .iter()
        .zip(on)
        .filter(|&(_, &on)| !on)
        .map(|(member, _)| member.clone())
        .collect();
    let plan = with_mag_spread(db, without(plan.clone(), &gone), run, positions).await?;
    let plan = with_ztf_images(db, plan, run, positions).await?;
    if !plan.meets(
        TrackletConfig::default().min_detections,
        LinkConfig::default().min_nights,
    ) {
        return Ok(None);
    }
    Ok(Some(Outcome::Cleaned(plan, Against::KnownOrbit)))
}

pub(super) async fn take_lock(ctx: &TaskContext, db: &Database) -> Result<TracksLock, TaskError> {
    loop {
        if let Some(lock) = acquire_lock(db).await.map_err(failed)? {
            return Ok(lock);
        }
        if ctx.is_canceled() {
            return Err(TaskError::Canceled);
        }
        tokio::time::sleep(LOCK_RETRY).await;
    }
}

async fn apply(
    ctx: &TaskContext,
    db: &Database,
    track: &StoredTrack,
    outcome: Outcome,
    identity: &Identity<'_>,
    dry_run: bool,
    pass: &mut Pass,
) {
    let name = track.designation.as_deref().unwrap_or("unidentified");
    let mut known_note = identity
        .renamed
        .map(|d| format!(", renamed {d}"))
        .unwrap_or_default();
    if !identity.others.is_empty() {
        let mut designations: Vec<&str> = identity.others.iter().map(|(_, d)| *d).collect();
        designations.sort_unstable();
        designations.dedup();
        known_note.push_str(&format!(
            ", {} matched to known {}",
            identity.others.len(),
            designations.join(", ")
        ));
    }
    let counts = pass
        .by_survey
        .entry(surveys_of(&track.member_keys()))
        .or_default();
    match outcome {
        Outcome::MissingAlerts => {
            counts.not_checked += 1;
            pass.missing_alerts += 1;
        }
        Outcome::NotChecked => counts.not_checked += 1,
        Outcome::Unchanged => counts.unchanged += 1,
        Outcome::Cleaned(plan, against) => {
            let dropped = plan.dropped.len() as u64;
            let detail = match against {
                Against::Fit => format!(
                    "off its orbit, residual {:.2}\" to {:.2}\"",
                    track.bound_fit_residual_arcsec.unwrap_or(f64::NAN),
                    plan.bound_fit_residual_arcsec.unwrap_or(f64::NAN),
                ),
                Against::KnownOrbit => "off its catalog orbit".to_string(),
                Against::KnownObjects => "dropped".to_string(),
                Against::BeyondArc => "on a night beyond its arc".to_string(),
            };
            ctx.info(format!(
                "{} {} ({name}): {dropped} of {} detections {detail}{known_note}",
                if dry_run { "would clean" } else { "cleaned" },
                track.id,
                track.n_detections,
            ));
            if !dry_run {
                let written = match commit_upsert(db, plan).await {
                    Ok(up) => stamp_members(db, &up.track).await.map(|_| ()),
                    Err(e) => Err(e),
                };
                if let Err(e) = written {
                    ctx.error(format!("could not clean {}: {e}", track.id));
                    pass.failed += 1;
                    return;
                }
            }
            counts.cleaned += 1;
            if matches!(against, Against::KnownOrbit) {
                counts.cleaned_on_known_orbit += 1;
            }
            if matches!(against, Against::BeyondArc) {
                counts.cleaned_beyond_arc += 1;
            }
            counts.detections_dropped += dropped;
            counts.known_objects_dropped += identity.others.len() as u64;
            counts.renamed += u64::from(identity.renamed.is_some());
        }
        Outcome::Deleted(reason) => {
            ctx.info(format!(
                "{} {} ({name}): {} detections over {} nights, {reason}{known_note}",
                if dry_run { "would delete" } else { "deleted" },
                track.id,
                track.n_detections,
                track.n_nights,
            ));
            if !dry_run {
                if let Err(e) = delete_track(db, track).await {
                    ctx.error(format!("could not delete {}: {e}", track.id));
                    pass.failed += 1;
                    return;
                }
            }
            counts.deleted += 1;
            counts.known_objects_dropped += identity.others.len() as u64;
        }
    }
}

async fn check_batch(
    ctx: &TaskContext,
    db: &Database,
    params: &HoldTracksToPrecisionParams,
    lock: Option<&TracksLock>,
    pass: &mut Pass,
) -> Result<usize, TaskError> {
    let docs: Vec<Document> = db
        .collection::<Document>(TRACKS_COLLECTION)
        .find(after(&pass.last_id))
        .sort(doc! { "_id": 1 })
        .limit(params.batch_size as i64)
        .await
        .map_err(failed)?
        .try_collect()
        .await
        .map_err(failed)?;
    let mut tracks = Vec::with_capacity(docs.len());
    for doc in &docs {
        match mongodb::bson::from_document::<StoredTrack>(doc.clone()) {
            Ok(track) => tracks.push(track),
            Err(e) => {
                ctx.warn(format!("could not read track {:?}: {e}", doc.get("_id")));
                pass.unreadable += 1;
            }
        }
    }
    let members: Vec<Member> = tracks.iter().flat_map(|t| t.member_keys()).collect();
    let positions = load_positions(db, &members).await.map_err(failed)?;
    let known_by_id = known_objects(db, &members).await.map_err(failed)?;
    let mut renewed = Instant::now();
    for doc in &docs {
        if ctx.is_canceled() {
            return Err(TaskError::Canceled);
        }
        if let Some(lock) = lock {
            if renewed.elapsed() >= LOCK_RENEW_EVERY {
                if !renew_lock(db, lock).await.map_err(failed)? {
                    return Err(failed("lost the tracks lock"));
                }
                renewed = Instant::now();
            }
        }
        let id = doc.get_str("_id").map_err(failed)?.to_string();
        if let Some(track) = tracks.iter().find(|t| t.id == id) {
            let identity = known_identity(track, &known_by_id, &positions);
            match vet(db, track, &positions, &identity).await {
                Ok(outcome) => {
                    apply(ctx, db, track, outcome, &identity, params.dry_run, pass).await
                }
                Err(e) => {
                    ctx.error(format!("could not check {id}: {e}"));
                    pass.failed += 1;
                }
            }
            pass.tracks += 1;
        }
        pass.last_id = Some(id);
    }
    Ok(docs.len())
}

pub async fn run(
    ctx: &TaskContext,
    params: HoldTracksToPrecisionParams,
) -> Result<serde_json::Value, TaskError> {
    let db = ctx.db();
    let checkpoints = db.collection::<Document>(COUNTERS_COLLECTION);
    let checkpoint_id = format!("{TASK_TYPE}:{}", ctx.task_id());
    let resumed = checkpoints
        .find_one(doc! { "_id": &checkpoint_id })
        .await
        .map_err(failed)?
        .and_then(|d| d.get_document("pass").ok().cloned())
        .and_then(|p| mongodb::bson::from_document::<Pass>(p).ok());
    let mut pass = match resumed {
        Some(pass) => {
            ctx.info(format!(
                "resuming after {}",
                pass.last_id.as_deref().unwrap_or("the start")
            ));
            pass
        }
        None => Pass {
            last_id: params.after.clone(),
            ..Pass::default()
        },
    };
    let remaining = db
        .collection::<Document>(TRACKS_COLLECTION)
        .count_documents(after(&pass.last_id))
        .await
        .map_err(failed)?;
    let total = pass.tracks + remaining;
    load_planets().await.map_err(failed)?;
    ctx.info(format!(
        "{remaining} track(s) to check{}",
        if params.dry_run {
            ", dry run: nothing is written"
        } else {
            ""
        }
    ));

    let outcome = loop {
        let lock = if params.dry_run {
            None
        } else {
            match take_lock(ctx, db).await {
                Ok(lock) => Some(lock),
                Err(e) => break Err(e),
            }
        };
        let checked = check_batch(ctx, db, &params, lock.as_ref(), &mut pass).await;
        if let Some(lock) = &lock {
            if let Err(e) = release_lock(db, lock).await {
                ctx.warn(format!("could not release the tracks lock: {e}"));
            }
        }
        if !ctx.task_id().is_empty() {
            let saved = mongodb::bson::to_document(&pass).map_err(failed)?;
            checkpoints
                .replace_one(
                    doc! { "_id": &checkpoint_id },
                    doc! { "_id": &checkpoint_id, "pass": saved },
                )
                .upsert(true)
                .await
                .map_err(failed)?;
        }
        match checked {
            Ok(0) => break Ok(()),
            Ok(_) => {
                ctx.progress(pass.tracks, total.max(pass.tracks), pass.summary())
                    .await
            }
            Err(e) => break Err(e),
        }
    };
    // A deploy cancels the run and requeues it under the same id, which resumes from the checkpoint.
    if !matches!(outcome, Err(TaskError::Canceled)) {
        if let Err(e) = checkpoints.delete_one(doc! { "_id": &checkpoint_id }).await {
            ctx.warn(format!("could not remove the checkpoint: {e}"));
        }
    }
    if let Err(e) = outcome {
        ctx.warn(format!(
            "stopped after track {}; submit again with after set to it to check the rest",
            pass.last_id.as_deref().unwrap_or("none")
        ));
        return Err(e);
    }

    let (cleaned, deleted) = (pass.total(|c| c.cleaned), pass.total(|c| c.deleted));
    if !params.dry_run {
        let target = MutationTarget {
            database: db.name().to_string(),
            collection: TRACKS_COLLECTION.to_string(),
            catalog: None,
            survey: None,
        };
        if cleaned > 0 {
            ctx.record_mutation(
                target.clone(),
                Operation::Recompute,
                doc! {
                    "cleaned": cleaned as i64,
                    "detections_dropped": pass.total(|c| c.detections_dropped) as i64,
                },
            )
            .await;
        }
        if deleted > 0 {
            ctx.record_mutation(
                target,
                Operation::Delete,
                doc! { "deleted": deleted as i64 },
            )
            .await;
        }
    }
    if pass.missing_alerts > 0 {
        ctx.warn(format!(
            "{} track(s) not checked: some of their alerts are gone",
            pass.missing_alerts
        ));
    }
    ctx.info(format!(
        "{} track(s) checked, {}",
        pass.tracks,
        pass.summary()
    ));

    Ok(serde_json::json!({
        "dry_run": params.dry_run,
        "tracks": pass.tracks,
        "by_survey": pass.by_survey,
        "missing_alerts": pass.missing_alerts,
        "unreadable": pass.unreadable,
        "failed": pass.failed,
        "last_id": pass.last_id,
    }))
}
