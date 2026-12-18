use super::context::TaskContext;
use super::hold_tracks_to_precision::{surveys_of, take_lock, ON_KNOWN_ORBIT_ARCSEC};
use super::ledger::{MutationTarget, Operation};
use super::TaskError;
use crate::utils::discovery::{designations, load_positions, WELL_KNOWN_UNCERTAINTY};
use crate::utils::identify::{median, nbody_separations, IdentifyConfig, KnownRule, OrbitEntry};
use crate::utils::linking::Detection;
use crate::utils::mpcorb::{
    changed_since, closest_epoch, load_mpcorb, propagated_to, EPOCHS_COLLECTION,
};
use crate::utils::nbody::load_planets;
use crate::utils::sso_geometry::OrbitalElements;
use crate::utils::tracks::{
    detection_id, release_lock, renew_lock, stamp_members, Member, StoredTrack, TracksLock,
    COUNTERS_COLLECTION, LOCK_RENEW_EVERY, TRACKS_COLLECTION,
};
use futures::TryStreamExt;
use mongodb::bson::{doc, Bson, Document};
use mongodb::Database;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::Instant;
use utoipa::ToSchema;

pub const TASK_TYPE: &str = "rematch_track_designations";

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
pub struct RematchTrackDesignationsParams {
    #[serde(default)]
    pub dry_run: bool,
    /// Only these tracks, by id.
    #[serde(default)]
    pub track_ids: Option<Vec<String>>,
    /// Only unnamed tracks, and only those near an orbit that changed since
    /// this Unix time. The scheduler sets it after each refresh of MPC_orbits.
    #[serde(default)]
    pub orbits_changed_since: Option<f64>,
    /// Names to give back to these unnamed tracks, by id, when a detection lies on the well-known orbit.
    #[serde(default)]
    pub names: HashMap<String, String>,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct Counts {
    unchanged: u64,
    named: u64,
    renamed: u64,
    cleared: u64,
    missing_alerts: u64,
    changed_meanwhile: u64,
}

#[derive(Debug, Default, Clone, Serialize, Deserialize)]
struct Pass {
    last_epoch: Option<i64>,
    tracks: u64,
    by_survey: BTreeMap<String, Counts>,
    unreadable: u64,
    failed: u64,
}

impl Pass {
    fn total(&self, field: fn(&Counts) -> u64) -> u64 {
        self.by_survey.values().map(field).sum()
    }

    fn summary(&self) -> String {
        format!(
            "{} named, {} renamed, {} cleared",
            self.total(|c| c.named),
            self.total(|c| c.renamed),
            self.total(|c| c.cleared)
        )
    }

    fn counts(&mut self, members: &[Member]) -> &mut Counts {
        self.by_survey.entry(surveys_of(members)).or_default()
    }
}

fn failed(e: impl std::fmt::Display) -> TaskError {
    TaskError::Failed(e.to_string())
}

/// A name the catalog no longer finds is kept unless ruled out: DECam's own matches name tracks too.
fn new_designation(
    stored: Option<&str>,
    now: Option<&str>,
    ruled_out: bool,
) -> Option<Option<String>> {
    match (stored, now) {
        (_, Some(now)) if stored != Some(now) => Some(Some(now.to_string())),
        (Some(_), None) if ruled_out => Some(None),
        _ => None,
    }
}

async fn orbits_at(
    db: &Database,
    orbits: &[OrbitEntry],
    epoch: Option<f64>,
) -> Result<Vec<OrbitEntry>, TaskError> {
    match epoch {
        Some(epoch) => propagated_to(db, orbits.to_vec(), epoch)
            .await
            .map_err(failed),
        None => Ok(orbits.to_vec()),
    }
}

/// The readable tracks of `ids`, the detection ids of each, and the detections.
async fn load_tracks(
    ctx: &TaskContext,
    db: &Database,
    ids: &[String],
    pass: &mut Pass,
) -> Result<(Vec<StoredTrack>, Vec<Vec<i64>>, Vec<Detection>), TaskError> {
    let mut tracks = Vec::with_capacity(ids.len());
    for chunk in ids.chunks(1_000) {
        let docs: Vec<Document> = db
            .collection::<Document>(TRACKS_COLLECTION)
            .find(doc! { "_id": { "$in": chunk } })
            .await
            .map_err(failed)?
            .try_collect()
            .await
            .map_err(failed)?;
        for doc in docs {
            match mongodb::bson::from_document::<StoredTrack>(doc) {
                Ok(track) => tracks.push(track),
                Err(e) => {
                    ctx.warn(format!("could not read a track: {e}"));
                    pass.unreadable += 1;
                }
            }
        }
    }
    let members: Vec<Member> = tracks.iter().flat_map(|t| t.member_keys()).collect();
    let positions = load_positions(db, &members).await.map_err(failed)?;

    let mut checked = Vec::with_capacity(tracks.len());
    let mut groups: Vec<Vec<i64>> = Vec::with_capacity(tracks.len());
    let mut detections: Vec<Detection> = Vec::new();
    let mut seen = HashSet::new();
    for track in tracks {
        let keys = track.member_keys();
        let mut found: Vec<Detection> = keys
            .iter()
            .filter_map(|(survey, id)| positions.get(&detection_id(survey, *id)).copied())
            .collect();
        if found.len() < keys.len() {
            pass.counts(&keys).missing_alerts += 1;
            continue;
        }
        found.extend(track.itf.iter().map(|o| o.detection()));
        groups.push(found.iter().map(|d| d.id).collect());
        detections.extend(found.into_iter().filter(|d| seen.insert(d.id)));
        checked.push(track);
    }
    Ok((checked, groups, detections))
}

/// The tracks of `ids` that `orbits` alone would name.
async fn named_by(
    ctx: &TaskContext,
    db: &Database,
    ids: &[String],
    orbits: &[OrbitEntry],
    pass: &mut Pass,
) -> Result<Vec<String>, TaskError> {
    let (tracks, groups, detections) = load_tracks(ctx, db, ids, pass).await?;
    let matched = designations(
        &groups,
        &detections,
        orbits,
        &IdentifyConfig::default(),
        &KnownRule::default(),
    );
    Ok(tracks
        .into_iter()
        .zip(matched)
        .filter(|(_, designation)| designation.is_some())
        .map(|(track, _)| track.id)
        .collect())
}

async fn match_epoch(
    ctx: &TaskContext,
    db: &Database,
    ids: &[String],
    catalog: &[OrbitEntry],
    names: &HashMap<String, String>,
    dry_run: bool,
    pass: &mut Pass,
) -> Result<Vec<(StoredTrack, Option<String>)>, TaskError> {
    let (checked, groups, detections) = load_tracks(ctx, db, ids, pass).await?;
    let identify = IdentifyConfig::default();
    let rule = KnownRule::default();
    let matched = designations(&groups, &detections, catalog, &identify, &rule);
    let lost: HashSet<&str> = checked
        .iter()
        .zip(&matched)
        .filter(|(_, now)| now.is_none())
        .filter_map(|(track, _)| {
            track
                .designation
                .as_deref()
                .or_else(|| names.get(&track.id).map(String::as_str))
        })
        .collect();
    let well_known: HashMap<&str, &OrbitalElements> = catalog
        .iter()
        .filter(|o| o.uncertainty.is_some_and(|u| u <= WELL_KNOWN_UNCERTAINTY))
        .filter(|o| lost.contains(o.designation.as_str()))
        .map(|o| (o.designation.as_str(), &o.elements))
        .collect();
    let by_id: HashMap<i64, &Detection> = detections.iter().map(|d| (d.id, d)).collect();

    let mut changes = Vec::new();
    for ((track, now), group) in checked.iter().zip(matched).zip(&groups) {
        let stored = track.designation.as_deref();
        let given = stored
            .is_none()
            .then(|| names.get(&track.id).map(String::as_str))
            .flatten();
        let separations: Option<Vec<f64>> = stored
            .or(given)
            .filter(|_| now.is_none())
            .and_then(|d| well_known.get(d))
            .and_then(|elements| {
                let members: Vec<&Detection> = group
                    .iter()
                    .filter_map(|id| by_id.get(id).copied())
                    .collect();
                Some(
                    nbody_separations(&members, elements, &identify.site)?
                        .into_iter()
                        .flatten()
                        .collect(),
                )
            });
        let on_orbit = separations
            .as_deref()
            .is_some_and(|separations| separations.iter().any(|&s| s <= ON_KNOWN_ORBIT_ARCSEC));
        let ruled_out = !on_orbit
            && separations
                .as_deref()
                .and_then(median)
                .is_some_and(|offset| offset > rule.max_offset_arcsec);
        let now = now.or_else(|| given.filter(|_| on_orbit).map(str::to_string));
        let Some(to) = new_designation(stored, now.as_deref(), ruled_out) else {
            pass.counts(&track.member_keys()).unchanged += 1;
            continue;
        };
        let verb = if dry_run { "would" } else { "will" };
        let counts = pass.counts(&track.member_keys());
        match (stored, to.as_deref()) {
            (None, Some(to)) => {
                counts.named += 1;
                ctx.info(format!("{verb} name {} {to}", track.id));
            }
            (Some(from), Some(to)) => {
                counts.renamed += 1;
                ctx.info(format!("{verb} rename {} from {from} to {to}", track.id));
            }
            (Some(from), None) => {
                counts.cleared += 1;
                ctx.info(format!("{verb} clear {} (was {from})", track.id));
            }
            (None, None) => {}
        }
        changes.push((track.clone(), to));
    }
    Ok(changes)
}

async fn write(
    ctx: &TaskContext,
    db: &Database,
    lock: &TracksLock,
    changes: Vec<(StoredTrack, Option<String>)>,
    pass: &mut Pass,
) -> Result<(), TaskError> {
    let tracks = db.collection::<Document>(TRACKS_COLLECTION);
    let mut renewed = Instant::now();
    for (track, to) in changes {
        if renewed.elapsed() >= LOCK_RENEW_EVERY {
            if !renew_lock(db, lock).await.map_err(failed)? {
                return Err(failed("lost the tracks lock"));
            }
            renewed = Instant::now();
        }
        let now = chrono::Utc::now().timestamp_millis() as f64 / 1000.0;
        let update = match &to {
            Some(designation) => {
                doc! { "$set": { "designation": designation, "updated_at": now } }
            }
            None => doc! { "$unset": { "designation": "" }, "$set": { "updated_at": now } },
        };
        let written = tracks
            .update_one(
                doc! { "_id": &track.id, "updated_at": track.updated_at },
                update,
            )
            .await
            .map_err(failed)?;
        if written.matched_count == 0 {
            pass.counts(&track.member_keys()).changed_meanwhile += 1;
            continue;
        }
        let track = StoredTrack {
            designation: to,
            updated_at: now,
            ..track
        };
        if let Err(e) = stamp_members(db, &track).await {
            ctx.error(format!("could not stamp the alerts of {}: {e}", track.id));
            pass.failed += 1;
        }
    }
    Ok(())
}

pub async fn run(
    ctx: &TaskContext,
    params: RematchTrackDesignationsParams,
) -> Result<serde_json::Value, TaskError> {
    let db = ctx.db();
    let checkpoints = db.collection::<Document>(COUNTERS_COLLECTION);
    let checkpoint_id = format!("{TASK_TYPE}:{}", ctx.task_id());
    let mut pass = checkpoints
        .find_one(doc! { "_id": &checkpoint_id })
        .await
        .map_err(failed)?
        .and_then(|d| d.get_document("pass").ok().cloned())
        .and_then(|p| mongodb::bson::from_document::<Pass>(p).ok())
        .unwrap_or_default();

    let epochs: Vec<f64> = db
        .collection::<Document>(EPOCHS_COLLECTION)
        .find(doc! {})
        .await
        .map_err(failed)?
        .try_collect::<Vec<Document>>()
        .await
        .map_err(failed)?
        .iter()
        .filter_map(|d| d.get_f64("_id").ok())
        .collect();
    let mut filter = doc! {};
    if let Some(ids) = &params.track_ids {
        filter.insert("_id", doc! { "$in": ids });
    } else if !params.names.is_empty() {
        let ids: Vec<&str> = params.names.keys().map(String::as_str).collect();
        filter.insert("_id", doc! { "$in": ids });
    }
    if params.orbits_changed_since.is_some() {
        filter.insert("designation", Bson::Null);
    }
    let mut by_epoch: BTreeMap<i64, (Option<f64>, Vec<String>)> = BTreeMap::new();
    let mut cursor = db
        .collection::<Document>(TRACKS_COLLECTION)
        .find(filter)
        .projection(doc! { "first_jd": 1, "last_jd": 1 })
        .await
        .map_err(failed)?;
    while let Some(d) = cursor.try_next().await.map_err(failed)? {
        let (Ok(id), Ok(first), Ok(last)) = (
            d.get_str("_id"),
            d.get_f64("first_jd"),
            d.get_f64("last_jd"),
        ) else {
            continue;
        };
        let epoch = closest_epoch(&epochs, 0.5 * (first + last));
        let key = epoch.map_or(i64::MIN, |e| (e * 10.0).round() as i64);
        by_epoch
            .entry(key)
            .or_insert_with(|| (epoch, Vec::new()))
            .1
            .push(id.to_string());
    }
    by_epoch.retain(|key, _| pass.last_epoch.is_none_or(|done| *key > done));
    let total = pass.tracks
        + by_epoch
            .values()
            .map(|(_, ids)| ids.len() as u64)
            .sum::<u64>();
    ctx.info(format!(
        "{} track(s) to match over {} epoch(s){}",
        total - pass.tracks,
        by_epoch.len(),
        if params.dry_run {
            ", dry run: nothing is written"
        } else {
            ""
        }
    ));

    load_planets().await.map_err(failed)?;
    let base = load_mpcorb(db).await.map_err(failed)?;
    let changed: Option<Vec<OrbitEntry>> = match params.orbits_changed_since {
        Some(since) => {
            let changed = changed_since(db, since).await.map_err(failed)?;
            ctx.info(format!("{} orbit(s) changed", changed.len()));
            Some(
                base.iter()
                    .filter(|o| changed.contains(&o.designation))
                    .cloned()
                    .collect(),
            )
        }
        None => None,
    };
    let mut outcome = Ok(());
    for (key, (epoch, ids)) in by_epoch {
        if ctx.is_canceled() {
            outcome = Err(TaskError::Canceled);
            break;
        }
        pass.tracks += ids.len() as u64;
        let ids = match &changed {
            Some(orbits) => {
                let orbits = orbits_at(db, orbits, epoch).await?;
                named_by(ctx, db, &ids, &orbits, &mut pass).await?
            }
            None => ids,
        };
        let changes = if ids.is_empty() {
            Vec::new()
        } else {
            let catalog = orbits_at(db, &base, epoch).await?;
            match_epoch(
                ctx,
                db,
                &ids,
                &catalog,
                &params.names,
                params.dry_run,
                &mut pass,
            )
            .await?
        };
        if !params.dry_run && !changes.is_empty() {
            let lock = take_lock(ctx, db).await?;
            let written = write(ctx, db, &lock, changes, &mut pass).await;
            if let Err(e) = release_lock(db, &lock).await {
                ctx.warn(format!("could not release the tracks lock: {e}"));
            }
            if let Err(e) = written {
                outcome = Err(e);
                break;
            }
        }
        pass.last_epoch = Some(key);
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
        ctx.progress(pass.tracks, total.max(pass.tracks), pass.summary())
            .await;
    }
    if !matches!(outcome, Err(TaskError::Canceled)) {
        if let Err(e) = checkpoints.delete_one(doc! { "_id": &checkpoint_id }).await {
            ctx.warn(format!("could not remove the checkpoint: {e}"));
        }
    }
    outcome?;

    let changed = pass.total(|c| c.named) + pass.total(|c| c.renamed) + pass.total(|c| c.cleared);
    if !params.dry_run && changed > 0 {
        ctx.record_mutation(
            MutationTarget {
                database: db.name().to_string(),
                collection: TRACKS_COLLECTION.to_string(),
                catalog: None,
                survey: None,
            },
            Operation::Recompute,
            doc! {
                "named": pass.total(|c| c.named) as i64,
                "renamed": pass.total(|c| c.renamed) as i64,
                "cleared": pass.total(|c| c.cleared) as i64,
            },
        )
        .await;
    }
    ctx.info(format!(
        "{} track(s) matched, {}",
        pass.tracks,
        pass.summary()
    ));

    Ok(serde_json::json!({
        "dry_run": params.dry_run,
        "tracks": pass.tracks,
        "by_survey": pass.by_survey,
        "unreadable": pass.unreadable,
        "failed": pass.failed,
    }))
}
