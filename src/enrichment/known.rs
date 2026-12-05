use crate::utils::identify::{closest, IdentifyConfig, NightPaths, OrbitEntry};
use crate::utils::linking::{night_start, Detection};
use crate::utils::mpcorb::{load_catalogue, MAX_EPOCH_GAP_DAYS};
use crate::utils::o11y::logging::{log_error, WARN};
use rayon::prelude::*;
use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};
use tracing::warn;

const CATALOGUE_MAX_AGE: Duration = Duration::from_secs(24 * 60 * 60);
const CATALOGUE_MIN_RELOAD: Duration = Duration::from_secs(10 * 60);

pub struct KnownObjects {
    pub orbits: Vec<OrbitEntry>,
    loaded: Instant,
    jd: f64,
    paths: Option<(i64, NightPaths)>,
}

impl KnownObjects {
    pub async fn refresh<'a>(
        slot: &'a mut Option<KnownObjects>,
        db: &mongodb::Database,
        jd: f64,
    ) -> Option<&'a mut KnownObjects> {
        if slot.as_ref().is_none_or(|k| {
            k.loaded.elapsed() >= CATALOGUE_MAX_AGE
                || ((k.jd - jd).abs() > MAX_EPOCH_GAP_DAYS
                    && k.loaded.elapsed() >= CATALOGUE_MIN_RELOAD)
        }) {
            match load_catalogue(db, jd).await {
                Ok(orbits) if !orbits.is_empty() => {
                    *slot = Some(KnownObjects {
                        orbits,
                        loaded: Instant::now(),
                        jd,
                        paths: None,
                    });
                }
                Ok(_) => warn!("MPC_orbits is empty, alerts are not matched to known objects"),
                Err(error) => log_error!(WARN, error, "could not load MPC_orbits"),
            }
        }
        slot.as_mut()
    }

    pub fn closest(
        &mut self,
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
            if !matches!(&self.paths, Some((n, _)) if *n == night) {
                let paths = NightPaths::new(
                    &self.orbits,
                    night_start(night, Some(&cfg.site)),
                    night_start(night + 1, Some(&cfg.site)),
                    cfg.coarse_radius_deg,
                );
                self.paths = Some((night, paths));
            }
            let Some((_, paths)) = &self.paths else {
                continue;
            };
            let orbits = &self.orbits;
            found.extend(
                detections
                    .par_iter()
                    .filter_map(|d| closest(d, orbits, paths, cfg).map(|m| (d.id, m)))
                    .collect::<Vec<_>>(),
            );
        }
        found
    }
}
