use crate::utils::identify::{closest, IdentifyConfig, NightPaths, OrbitEntry};
use crate::utils::linking::{night_start, Detection};
use crate::utils::mpcorb::{load_catalogue, MAX_EPOCH_GAP_DAYS};
use crate::utils::o11y::logging::{log_error, WARN};
use rayon::prelude::*;
use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, LazyLock, Mutex};
use std::time::{Duration, Instant};
use tracing::warn;

const CATALOGUE_MAX_AGE: Duration = Duration::from_secs(60 * 60);
const CATALOGUE_MIN_RELOAD: Duration = Duration::from_secs(10 * 60);

static SHARED: LazyLock<tokio::sync::Mutex<Option<Arc<KnownObjects>>>> =
    LazyLock::new(|| tokio::sync::Mutex::new(None));

type PathsKey = (i64, &'static str, u64);

pub struct KnownObjects {
    pub orbits: Vec<OrbitEntry>,
    loaded: Instant,
    jd: f64,
    paths: Mutex<Option<(PathsKey, Arc<NightPaths>)>>,
}

impl KnownObjects {
    pub async fn shared(db: &mongodb::Database, jd: f64) -> Option<Arc<KnownObjects>> {
        let mut slot = SHARED.lock().await;
        if slot.as_ref().is_none_or(|k| {
            k.loaded.elapsed() >= CATALOGUE_MAX_AGE
                || ((k.jd - jd).abs() > MAX_EPOCH_GAP_DAYS
                    && k.loaded.elapsed() >= CATALOGUE_MIN_RELOAD)
        }) {
            match load_catalogue(db, jd).await {
                Ok(orbits) if !orbits.is_empty() => {
                    *slot = Some(Arc::new(KnownObjects {
                        orbits,
                        loaded: Instant::now(),
                        jd,
                        paths: Mutex::new(None),
                    }));
                }
                Ok(_) => warn!("MPC_orbits is empty, alerts are not matched to known objects"),
                Err(error) => log_error!(WARN, error, "could not load MPC_orbits"),
            }
        }
        slot.clone()
    }

    fn night_paths(&self, night: i64, cfg: &IdentifyConfig) -> Arc<NightPaths> {
        let key = (night, cfg.site.mpc_code, cfg.coarse_radius_deg.to_bits());
        let mut slot = self.paths.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((k, paths)) = slot.as_ref() {
            if *k == key {
                return paths.clone();
            }
        }
        let paths = Arc::new(NightPaths::new(
            &self.orbits,
            night_start(night, Some(&cfg.site)),
            night_start(night + 1, Some(&cfg.site)),
            cfg.coarse_radius_deg,
            Some(&cfg.site),
        ));
        *slot = Some((key, paths.clone()));
        paths
    }

    pub fn closest(
        &self,
        detections: &[Detection],
        cfg: &IdentifyConfig,
    ) -> HashMap<i64, (usize, f64)> {
        let mut by_night: BTreeMap<i64, Vec<&Detection>> = BTreeMap::new();
        for detection in detections {
            by_night
                .entry(detection.night())
                .or_default()
                .push(detection);
        }

        let mut found = HashMap::new();
        for (night, detections) in by_night {
            let paths = self.night_paths(night, cfg);
            found.extend(
                detections
                    .par_iter()
                    .filter_map(|d| closest(d, &self.orbits, &paths, cfg).map(|m| (d.id, m)))
                    .collect::<Vec<_>>(),
            );
        }
        found
    }
}
