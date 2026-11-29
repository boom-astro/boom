//! The shared insert path: a pool of workers draining one channel into Mongo.
//!
//! Every format engine parses on the calling task and hands records to this
//! pool, so the parse and the insert overlap and only the engine differs
//! between catalogs.

use crate::utils::spatial::Coordinates;
use mongodb::bson::{doc, to_document, Document};
use mongodb::options::{UpdateModifications, UpdateOneModel, WriteModel};
use mongodb::{Collection, Database};
use serde::Serialize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use tracing::instrument;

/// Whether a record carries sky coordinates, and so wants a `coordinates`
/// subdocument and a 2dsphere index.
///
/// Implemented per record type rather than sniffed from the serialized
/// document: a catalog that happens to have `ra`/`dec` columns meaning
/// something else must not silently acquire a spatial index.
pub trait HasCoordinates {
    fn has_coordinates() -> bool {
        true
    }
}

#[derive(thiserror::Error, Debug)]
pub enum IngestError {
    #[error("failed to serialize record: {0}")]
    Serialize(#[from] mongodb::bson::ser::Error),
    #[error(transparent)]
    Mongo(#[from] mongodb::error::Error),
    #[error(transparent)]
    Index(#[from] crate::utils::db::CreateIndexError),
    #[error("insert worker panicked: {0}")]
    WorkerPanic(String),
    #[error("{0}")]
    Read(String),
}

/// Render one record as its stored document, adding `coordinates` when the type
/// declares sky positions.
///
/// `ra`/`dec` are read back off the serialized document rather than required on
/// the Rust type, because the catalogs disagree on their width (2MASS stores
/// f32, NED f64) and on whether the fields are renamed on the way out.
fn to_catalog_document<T: Serialize + HasCoordinates>(
    record: &T,
) -> Result<Rendered, mongodb::bson::ser::Error> {
    let mut doc = to_document(record)?;
    if T::has_coordinates() {
        if let (Ok(ra), Ok(dec)) = (doc.get_f64("ra"), doc.get_f64("dec")) {
            // Coordinates::new also derives galactic l/b, which is what the rest
            // of boom stores alongside radec_geojson.
            match Coordinates::try_new(ra, dec) {
                Some(coordinates) => {
                    doc.insert("coordinates", to_document(&coordinates)?);
                }
                None => return Ok(Rendered::OffSphere(doc)),
            }
        }
    }
    Ok(Rendered::Ready(doc))
}

/// A record rendered for storage, or rejected because its position is not on
/// the sphere.
///
/// The rejected document is carried back rather than dropped here so the caller
/// can say which row it was.
enum Rendered {
    Ready(Document),
    OffSphere(Document),
}

/// How many off-sphere rows to tolerate before giving up on a file.
///
/// The same trade as the parse-error cap in `ascii.rs`: a handful of bad
/// positions in a hundred-million-row catalog is upstream noise, while a file
/// that is mostly rejects means the columns are not what the record type says
/// they are -- degrees read as radians, or ra and dec the other way round --
/// and ingesting the remainder would quietly install a half-empty catalog.
///
/// Per file, like that cap, because one [`Inserter`] serves every chunk of a
/// run: a run-wide count would spend the whole allowance on the first few
/// chunks and then fail a catalog of thousands of files for a rate of bad rows
/// that any one file comfortably survives.
pub(super) const MAX_OFF_SPHERE: u64 = 100;

/// A pool of insert workers fed by a bounded channel.
pub struct Inserter {
    db: Database,
    collection_name: String,
    num_workers: usize,
    batch_size: usize,
    channel_capacity: usize,
    /// Rows written so far, across every worker.
    ///
    /// Shared rather than returned at the end so a caller can report progress
    /// while a chunk is still running. A chunk of a large catalog takes minutes,
    /// and without this the only feedback until it finishes is the log.
    inserted: Arc<AtomicU64>,
    versioned: bool,
}

/// What one pool of workers did, summed over the pool.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Tally {
    pub inserted: u64,
    pub updated: u64,
    pub skipped: u64,
}

/// What one file's ingest did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct IngestReport {
    /// Records parsed out of the source and sent to the workers.
    pub read: u64,
    /// Records the workers acknowledged into Mongo.
    pub inserted: u64,
    pub updated: u64,
    /// Source records that failed to parse and were skipped.
    pub skipped: u64,
}

impl IngestReport {
    pub fn merge(&mut self, other: IngestReport) {
        self.read += other.read;
        self.inserted += other.inserted;
        self.updated += other.updated;
        self.skipped += other.skipped;
    }
}

impl Inserter {
    pub fn new(
        db: Database,
        collection_name: impl Into<String>,
        num_workers: usize,
        batch_size: usize,
        channel_capacity: usize,
    ) -> Self {
        Self {
            db,
            collection_name: collection_name.into(),
            // A zero here would drop every record on the floor silently.
            num_workers: num_workers.max(1),
            batch_size: batch_size.max(1),
            channel_capacity: channel_capacity.max(1),
            inserted: Arc::new(AtomicU64::new(0)),
            versioned: false,
        }
    }

    pub fn with_versioned_updates(mut self) -> Self {
        self.versioned = true;
        self
    }

    /// A handle on the running total, for a caller that wants to publish it on
    /// its own schedule rather than polling this object.
    pub fn clone_counter(&self) -> Arc<AtomicU64> {
        self.inserted.clone()
    }

    /// Rows written so far by the workers currently running.
    ///
    /// Relaxed ordering: this drives a progress message, and a count that is a
    /// batch stale is not worth synchronizing for.
    pub fn inserted_so_far(&self) -> u64 {
        self.inserted.load(Ordering::Relaxed)
    }

    pub fn collection(&self) -> Collection<Document> {
        self.db.collection::<Document>(&self.collection_name)
    }

    /// Start the workers and return the sender to feed them.
    ///
    /// Drop the sender to signal the end of the stream, then call
    /// [`Inserter::finish`] with the handles.
    pub fn start<T>(&self) -> (async_channel::Sender<T>, Vec<InsertWorker>)
    where
        T: Serialize + HasCoordinates + Send + 'static,
    {
        let (sender, receiver) = async_channel::bounded::<T>(self.channel_capacity);
        let mut workers = Vec::with_capacity(self.num_workers);
        // Per call rather than per `Inserter`: this is what scopes
        // [`MAX_OFF_SPHERE`] to one file, and it is shared across the pool so
        // the cap counts the file rather than one worker's share of it.
        let off_sphere = Arc::new(AtomicU64::new(0));
        for worker_id in 0..self.num_workers {
            let receiver = receiver.clone();
            let collection = self.collection();
            let batch_size = self.batch_size;
            let inserted = self.inserted.clone();
            let off_sphere = off_sphere.clone();
            let versioned = self.versioned;
            workers.push(tokio::spawn(async move {
                insert_worker(
                    worker_id, receiver, collection, batch_size, inserted, off_sphere, versioned,
                )
                .await
            }));
        }
        (sender, workers)
    }

    /// Wait for every worker and sum what they inserted.
    ///
    /// A worker that failed is an error rather than a warning: a partially
    /// inserted chunk that reports success would be recorded as done and never
    /// retried.
    pub async fn finish(&self, workers: Vec<InsertWorker>) -> Result<Tally, IngestError> {
        let mut tally = Tally::default();
        let mut first_error = None;
        // Every handle is awaited even after one fails, so no worker is left
        // writing into a collection the caller believes it has finished with.
        for handle in workers {
            match handle.await {
                Ok(Ok(t)) => {
                    tally.inserted += t.inserted;
                    tally.updated += t.updated;
                    tally.skipped += t.skipped;
                }
                Ok(Err(e)) => first_error = first_error.or(Some(e)),
                Err(e) => {
                    first_error = first_error.or(Some(IngestError::WorkerPanic(e.to_string())));
                }
            }
        }
        match first_error {
            Some(e) => Err(e),
            None => Ok(tally),
        }
    }

    /// Build the 2dsphere index, once the load is done.
    ///
    /// Deliberately not created up front: an index that exists during the load
    /// has to be maintained on every insert, which roughly doubles the time to
    /// ingest a large catalog.
    #[instrument(skip(self), fields(collection = %self.collection_name))]
    pub async fn create_indexes(&self, has_coordinates: bool) -> Result<(), IngestError> {
        if !has_coordinates {
            return Ok(());
        }
        tracing::info!("building 2dsphere index on {}", self.collection_name);
        crate::utils::db::create_index(
            &self.collection(),
            mongodb::bson::doc! { "coordinates.radec_geojson": "2dsphere" },
            false,
        )
        .await?;
        Ok(())
    }
}

pub type InsertWorker = tokio::task::JoinHandle<Result<Tally, IngestError>>;

async fn insert_worker<T>(
    worker_id: usize,
    receiver: async_channel::Receiver<T>,
    collection: Collection<Document>,
    batch_size: usize,
    inserted_total: Arc<AtomicU64>,
    off_sphere: Arc<AtomicU64>,
    versioned: bool,
) -> Result<Tally, IngestError>
where
    T: Serialize + HasCoordinates,
{
    let mut batch: Vec<Document> = Vec::with_capacity(batch_size);
    let mut tally = Tally::default();

    while let Ok(record) = receiver.recv().await {
        match to_catalog_document(&record)? {
            Rendered::Ready(doc) => batch.push(doc),
            Rendered::OffSphere(doc) => {
                tally.skipped += 1;
                let seen = off_sphere.fetch_add(1, Ordering::Relaxed) + 1;
                // Only the first few: a catalog whose columns are wrong would
                // otherwise write millions of identical lines into the run log.
                if seen <= 5 {
                    tracing::warn!(
                        worker_id,
                        id = ?doc.get("_id"),
                        ra = ?doc.get("ra"),
                        dec = ?doc.get("dec"),
                        "record is not on the sphere, skipping it"
                    );
                }
                if seen > MAX_OFF_SPHERE {
                    return Err(IngestError::Read(format!(
                        "gave up after {seen} records off the sphere; the last was {:?}. Check \
                         that ra and dec are degrees, and the right way round",
                        doc.get("_id")
                    )));
                }
                continue;
            }
        }
        if batch.len() >= batch_size {
            let (inserted, updated) = write_batch(
                &collection,
                std::mem::take(&mut batch),
                worker_id,
                &inserted_total,
                versioned,
            )
            .await?;
            tally.inserted += inserted;
            tally.updated += updated;
            batch.reserve(batch_size);
        }
    }
    if !batch.is_empty() {
        let (inserted, updated) =
            write_batch(&collection, batch, worker_id, &inserted_total, versioned).await?;
        tally.inserted += inserted;
        tally.updated += updated;
    }
    Ok(tally)
}

/// Insert one batch, tolerating duplicate keys but nothing else.
///
/// Catalogs derive `_id` from a stable source identifier, so re-ingesting a
/// chunk that was interrupted after a partial write is expected to collide.
/// Those collisions mean "already there" and are counted as written; any other
/// bulk-write failure is propagated, because dropping records from a catalog
/// silently produces alerts that look confidently unmatched.
async fn write_batch(
    collection: &Collection<Document>,
    batch: Vec<Document>,
    worker_id: usize,
    inserted_total: &AtomicU64,
    versioned: bool,
) -> Result<(u64, u64), IngestError> {
    if versioned {
        let models: Vec<WriteModel> = batch
            .into_iter()
            .map(|record| versioned_write(collection, record))
            .collect::<Result<_, _>>()?;
        let result = collection
            .client()
            .bulk_write(models)
            .ordered(false)
            .await?;
        let inserted = result.upserted_count as u64;
        let updated = result.modified_count as u64;
        tracing::debug!(worker_id, inserted, updated, "applied catalog revisions");
        inserted_total.fetch_add(inserted, Ordering::Relaxed);
        return Ok((inserted, updated));
    }
    let n = batch.len() as u64;
    let opts = mongodb::options::InsertManyOptions::builder()
        .ordered(false)
        .build();
    match collection.insert_many(batch).with_options(opts).await {
        Ok(result) => {
            let written = result.inserted_ids.len() as u64;
            inserted_total.fetch_add(written, Ordering::Relaxed);
            Ok((written, 0))
        }
        Err(e) => match duplicate_key_count(&e) {
            Some(duplicates) => {
                // Everything that was not a duplicate did land, and the
                // duplicates were already there. Counting the whole batch as
                // new would inflate the catalog's record count on every retry,
                // which is the number the admin page shows.
                let written = n.saturating_sub(duplicates as u64);
                tracing::debug!(
                    worker_id,
                    duplicates,
                    written,
                    "batch had records already present, counting only the new ones"
                );
                inserted_total.fetch_add(written, Ordering::Relaxed);
                Ok((written, 0))
            }
            None => Err(e.into()),
        },
    }
}

fn versioned_write(
    collection: &Collection<Document>,
    record: Document,
) -> Result<WriteModel, IngestError> {
    let id = record
        .get_str("_id")
        .map_err(|_| IngestError::Read("versioned catalog record needs a string _id".into()))?;
    let revision = record
        .get_i64("revision")
        .ok()
        .filter(|value| *value >= 0)
        .ok_or_else(|| {
            IngestError::Read("versioned catalog record needs a nonnegative revision".into())
        })?;
    Ok(UpdateOneModel::builder()
        .namespace(collection.namespace())
        .filter(doc! { "_id": id })
        .update(UpdateModifications::Pipeline(vec![doc! {
            "$replaceWith": { "$cond": [
                { "$lt": [{ "$ifNull": ["$revision", -1] }, revision] },
                { "$literal": record },
                "$$ROOT"
            ]}
        }]))
        .upsert(true)
        .build()
        .into())
}

/// `Some(n)` when every write error in the failure was a duplicate key (11000).
fn duplicate_key_count(error: &mongodb::error::Error) -> Option<usize> {
    match *error.kind {
        mongodb::error::ErrorKind::InsertMany(ref failure) => {
            // A write-concern failure means the batch may not be durable, which
            // is not the same thing as "already there".
            if failure.write_concern_error.is_some() {
                return None;
            }
            let errors = failure.write_errors.as_ref()?;
            errors
                .iter()
                .all(|e| e.code == 11000)
                .then_some(errors.len())
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn spectroscopy_replay_keeps_newer_revision() {
        let db = crate::conf::get_test_db().await;
        let collection = db.collection::<Document>("test_spectroscopy_revision_upsert");
        collection.drop().await.unwrap();
        let count = AtomicU64::new(0);
        let seed = doc! {"_id":"gaia-dr3:123", "revision":1_i64, "independent_visits":0};
        let gained = doc! {"_id":"gaia-dr3:123", "revision":2_i64, "independent_visits":1};
        assert_eq!(
            write_batch(&collection, vec![seed.clone()], 0, &count, true)
                .await
                .unwrap(),
            (1, 0)
        );
        assert_eq!(
            write_batch(&collection, vec![gained.clone()], 0, &count, true)
                .await
                .unwrap(),
            (0, 1)
        );
        assert_eq!(
            write_batch(&collection, vec![seed, gained], 0, &count, true)
                .await
                .unwrap(),
            (0, 0)
        );
        let result = collection
            .find_one(doc! {"_id":"gaia-dr3:123"})
            .await
            .unwrap()
            .unwrap();
        assert_eq!(result.get_i64("revision").unwrap(), 2);
        assert_eq!(result.get_i32("independent_visits").unwrap(), 1);
        collection.drop().await.unwrap();
    }

    /// A record with sky coordinates, to exercise the `coordinates` subdocument.
    #[derive(Serialize)]
    struct Positioned {
        #[serde(rename = "_id")]
        id: &'static str,
        ra: f64,
        dec: f64,
    }
    impl HasCoordinates for Positioned {}

    /// A record that is deliberately not on the sky.
    #[derive(Serialize)]
    struct Unpositioned {
        #[serde(rename = "_id")]
        id: &'static str,
        ra: f64,
        dec: f64,
    }
    impl HasCoordinates for Unpositioned {
        fn has_coordinates() -> bool {
            false
        }
    }

    /// The rendered document, for a record expected to be on the sphere.
    fn rendered<T: Serialize + HasCoordinates>(record: &T) -> Document {
        match to_catalog_document(record).expect("serializes") {
            Rendered::Ready(doc) => doc,
            Rendered::OffSphere(doc) => panic!("unexpectedly off the sphere: {doc:?}"),
        }
    }

    #[test]
    fn a_positioned_record_gets_coordinates_in_boom_s_own_shape() {
        // The longitude is shifted by -180 because Mongo's 2dsphere index needs
        // [-180, 180], and galactic l/b come along -- the same shape the alert
        // pipeline writes, which is why this lives in Rust rather than being
        // rebuilt in the Python that fetches the files.
        let doc = rendered(&Positioned {
            id: "x",
            ra: 211.275,
            dec: 55.154,
        });
        let coords = doc.get_document("coordinates").expect("has coordinates");
        let point = coords
            .get_document("radec_geojson")
            .expect("has radec_geojson");
        let xy = point.get_array("coordinates").expect("has a position");
        assert_eq!(xy[0].as_f64().unwrap(), 211.275 - 180.0);
        assert_eq!(xy[1].as_f64().unwrap(), 55.154);
        assert!(coords.contains_key("l") && coords.contains_key("b"));
    }

    #[test]
    fn a_catalog_that_declares_no_coordinates_gets_none() {
        // A catalog whose ra/dec mean something else must not silently acquire
        // a spatial index, which is why this is per-type rather than sniffed.
        let doc = rendered(&Unpositioned {
            id: "x",
            ra: 1.0,
            dec: 2.0,
        });
        assert!(!doc.contains_key("coordinates"));
    }

    #[test]
    fn a_record_off_the_sphere_is_rejected_rather_than_stored() {
        // Catalogs do contain these. Stored, a bad dec panics an insert worker
        // and a bad ra fails the 2dsphere index build at the end of the run,
        // which is hours of ingest thrown away for one row.
        for (ra, dec) in [(400.0, 0.0), (-1.0, 0.0), (10.0, 91.0), (10.0, -91.0)] {
            let record = Positioned { id: "x", ra, dec };
            assert!(
                matches!(
                    to_catalog_document(&record).expect("serializes"),
                    Rendered::OffSphere(_)
                ),
                "ra={ra} dec={dec} should be rejected"
            );
        }
    }

    #[test]
    fn a_record_off_the_sphere_is_only_rejected_when_the_type_has_coordinates() {
        // ra/dec that mean something else are not positions, so they are not
        // range-checked either.
        let doc = rendered(&Unpositioned {
            id: "x",
            ra: 4000.0,
            dec: -999.0,
        });
        assert_eq!(doc.get_f64("ra").unwrap(), 4000.0);
    }

    /// A database handle that is never dialed -- these tests only need an
    /// `Inserter`, not a server. `with_uri_str` resolves the URI without
    /// connecting.
    async fn unused_db() -> mongodb::Database {
        mongodb::Client::with_uri_str("mongodb://127.0.0.1:1/")
            .await
            .expect("uri parses")
            .database("unused")
    }

    #[tokio::test]
    async fn the_running_count_starts_at_zero_and_is_shared() {
        // The progress ticker reads this handle while the workers write to it;
        // if `clone_counter` returned a copy rather than a handle, the admin
        // page would show zero for the whole run.
        let inserter = Inserter::new(unused_db().await, "unused", 1, 1, 1);
        let counter = inserter.clone_counter();
        assert_eq!(inserter.inserted_so_far(), 0);
        counter.fetch_add(7, std::sync::atomic::Ordering::Relaxed);
        assert_eq!(inserter.inserted_so_far(), 7);
    }

    #[tokio::test]
    async fn zero_workers_or_batch_size_are_clamped_rather_than_dropping_records() {
        // A zero here would silently drop every record on the floor.
        let inserter = Inserter::new(unused_db().await, "unused", 0, 0, 0);
        assert_eq!(inserter.num_workers, 1);
        assert_eq!(inserter.batch_size, 1);
        assert_eq!(inserter.channel_capacity, 1);
    }
}
