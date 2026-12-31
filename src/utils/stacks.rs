//! Linking detections that carry their own motion.
//!
//! Exposures stacked along trial motions reach objects too faint for any one of
//! them, and give one position and one rate a visit, each with its own error.
//! Beyond the giant planets a path over a few weeks is a straight line seen from
//! a moving observer: position and velocity on a tangent plane and the inverse
//! distance describe it, and enter linearly (Bernstein & Khushalani 2000).

use crate::utils::heliolinc::{state_to_elements, unit_vector, Conics, State, MU};
use crate::utils::linking::{circular_mean_deg, Detection, Rate};
use crate::utils::orbit_fit::{
    converge_orbit, moving_observations, observed_minus_computed, rms_arcsec, Observation,
    OrbitFit, CONVERGE_ITERATIONS, C_AU_PER_DAY,
};
use crate::utils::sso_geometry::{dot, norm, observer_position, ZTF};
use rayon::prelude::*;
use std::collections::{HashMap, HashSet};

const ARCSEC: f64 = 206_264.806_247;
/// Detections closer in time than this are of one pass over the field, days.
const PASS_DAYS: f64 = 0.05;
const CELL_ARCSEC: f64 = 10.0;
/// Half the step the observer's velocity is differenced over, days.
const HALF_STEP_DAYS: f64 = 0.01;
/// Distances tried when asking whether a path is bound.
const DISTANCE_STEPS: usize = 20;
/// How much chi2 the radial velocity must take off to be worth fitting.
const RADIAL_GAIN: f64 = 9.0;

/// One stack's detection of a moving object, at the middle of the stack. Its
/// site carries the error of this one position.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Stacked {
    pub detection: Detection,
    pub rate: Rate,
}

#[derive(Debug, Clone)]
pub struct StackConfig {
    /// Nearest and farthest distance, au.
    pub distances_au: (f64, f64),
    /// How far chi2 may exceed its expectation, in units of its scatter.
    pub max_excess: f64,
    /// Brightness change allowed beyond the measurement error, magnitudes.
    pub intrinsic_mag_scatter: f64,
    pub min_detections: usize,
    pub min_nights: usize,
}

impl Default for StackConfig {
    fn default() -> Self {
        Self {
            distances_au: (22.0, 150.0),
            max_excess: 3.5,
            intrinsic_mag_scatter: 0.15,
            min_detections: 3,
            min_nights: 3,
        }
    }
}

/// Detections one bound path explains.
#[derive(Debug, Clone)]
pub struct StackTrack {
    /// Indices into the slice handed to [`link`], in order of time.
    pub members: Vec<usize>,
    /// Most detections as bright within [`CELL_ARCSEC`] of a member, in its pass.
    /// What subtraction leaves around a bright galaxy lines up with itself.
    pub neighbors: usize,
    /// Of the positions, rates and magnitudes about the path.
    pub chi2: f64,
    pub degrees_of_freedom: usize,
    /// From the Sun at `epoch_jd`.
    pub distance_au: f64,
    pub distance_sigma_au: f64,
    pub epoch_jd: f64,
    /// Without radial motion unless the detections ask for it.
    pub orbit: Option<OrbitFit>,
    /// Of the positions and rates about `orbit`.
    pub orbit_chi2: Option<f64>,
}

impl StackTrack {
    /// How far chi2 is above its expectation, in units of its scatter.
    pub fn excess(&self) -> f64 {
        excess(self.chi2, self.degrees_of_freedom)
    }
}

fn excess(chi2: f64, degrees_of_freedom: usize) -> f64 {
    let n = degrees_of_freedom as f64;
    (chi2 - n) / (2.0 * n).sqrt()
}

type Row = ([f64; 5], f64);

/// A detection in the plane, and the observer in the frame of that plane, both
/// from the reference point and epoch.
struct Sighting {
    t: f64,
    /// Arcseconds, and arcseconds a day.
    place: [f64; 2],
    rate: [f64; 2],
    /// East, north and along the line of sight: au, and au a day.
    observer: [f64; 3],
    motion: [f64; 3],
    sigma: [f64; 2],
}

impl Sighting {
    /// What each coordinate and rate would be, linear in the path.
    fn design(&self) -> [[f64; 5]; 4] {
        let (o, m) = (&self.observer, &self.motion);
        let place = |k: usize| self.place[k] * o[2] - ARCSEC * o[k];
        let rate = |k: usize| self.place[k] * m[2] + self.rate[k] * o[2] - ARCSEC * m[k];
        [
            [1.0, self.t, 0.0, 0.0, place(0)],
            [0.0, 0.0, 1.0, self.t, place(1)],
            [0.0, 1.0, 0.0, 0.0, rate(0)],
            [0.0, 0.0, 0.0, 1.0, rate(1)],
        ]
    }

    fn rows(&self) -> [Row; 4] {
        let measured = [self.place[0], self.place[1], self.rate[0], self.rate[1]];
        let design = self.design();
        std::array::from_fn(|k| {
            let w = 1.0 / self.sigma[k / 2];
            (design[k].map(|v| v * w), measured[k] * w)
        })
    }
}

/// A path: offset and velocity east, the same north, and the inverse distance.
#[derive(Clone, Copy)]
struct Path {
    p: [f64; 5],
    covariance: [[f64; 5]; 5],
    chi2: f64,
}

/// Inverse of a symmetric positive definite matrix.
fn inverse(a: &[[f64; 5]; 5]) -> Option<[[f64; 5]; 5]> {
    // The unknowns differ by many orders of magnitude, so scale them alike.
    let scale: [f64; 5] = std::array::from_fn(|i| 1.0 / a[i][i].sqrt());
    let mut l = [[0.0; 5]; 5];
    for i in 0..5 {
        for j in 0..=i {
            let mut sum = a[i][j] * scale[i] * scale[j];
            for (x, y) in l[i][..j].iter().zip(&l[j][..j]) {
                sum -= x * y;
            }
            if i == j {
                if sum <= 0.0 || !sum.is_finite() {
                    return None;
                }
                l[i][i] = sum.sqrt();
            } else {
                l[i][j] = sum / l[j][j];
            }
        }
    }
    let mut low = [[0.0; 5]; 5];
    for i in 0..5 {
        low[i][i] = 1.0 / l[i][i];
        for j in 0..i {
            let sum: f64 = (j..i).map(|k| l[i][k] * low[k][j]).sum();
            low[i][j] = -sum / l[i][i];
        }
    }
    Some(std::array::from_fn(|i| {
        std::array::from_fn(|j| {
            (i.max(j)..5).map(|k| low[k][i] * low[k][j]).sum::<f64>() * scale[i] * scale[j]
        })
    }))
}

struct Linker<'a> {
    detections: &'a [Stacked],
    sightings: Vec<Sighting>,
    cfg: &'a StackConfig,
    /// Keeps the distance where the search looks when the detections do not say.
    prior: Row,
    epoch_jd: f64,
    origin: [f64; 3],
    axes: [[f64; 3]; 3],
    passes: Vec<Pass>,
    neighbors: Vec<usize>,
}

/// The detections of one pass, by place.
struct Pass {
    t: f64,
    cells: HashMap<(i32, i32), Vec<usize>>,
    low: [f64; 2],
    high: [f64; 2],
}

fn cell(v: f64) -> i32 {
    (v / CELL_ARCSEC).floor() as i32
}

impl<'a> Linker<'a> {
    fn new(detections: &'a [Stacked], cfg: &'a StackConfig) -> Option<Self> {
        let sky = || detections.iter().map(|s| &s.detection);
        let n = detections.len() as f64;
        let ra0 = circular_mean_deg(sky().map(|d| d.ra))?;
        let dec0 = sky().map(|d| d.dec).sum::<f64>() / n;
        let epoch_jd = sky().map(|d| d.jd).sum::<f64>() / n;
        let north_ra = ra0 + 180.0;
        let along = unit_vector(ra0, dec0);
        let axes = [
            unit_vector(ra0 + 90.0, 0.0),
            unit_vector(north_ra, 90.0 - dec0),
            along,
        ];
        let seen: Vec<([f64; 3], [f64; 3])> = detections
            .par_iter()
            .map(|s| {
                let site = s.detection.site.unwrap_or(ZTF);
                let at = |dt: f64| observer_position(s.detection.jd + dt, &site);
                let (a, b) = (at(-HALF_STEP_DAYS), at(HALF_STEP_DAYS));
                (
                    at(0.0),
                    std::array::from_fn(|k| (b[k] - a[k]) / (2.0 * HALF_STEP_DAYS)),
                )
            })
            .collect();
        let origin = std::array::from_fn(|k| seen.iter().map(|(o, _)| o[k]).sum::<f64>() / n);
        let sightings: Vec<Sighting> = detections
            .iter()
            .zip(&seen)
            .map(|(s, (o, m))| {
                let d = &s.detection;
                let u = unit_vector(d.ra, d.dec);
                let away = dot(&u, &axes[2]);
                let place = [0, 1].map(|k| ARCSEC * dot(&u, &axes[k]) / away);
                let from: [f64; 3] = std::array::from_fn(|k| o[k] - origin[k]);
                Sighting {
                    t: d.jd - epoch_jd,
                    place,
                    rate: plane_rate(s, &axes),
                    observer: axes.map(|a| dot(&from, &a)),
                    motion: axes.map(|a| dot(m, &a)),
                    sigma: [
                        d.site.unwrap_or(ZTF).astrometric_sigma_arcsec,
                        s.rate.sigma * 3600.0,
                    ],
                }
            })
            .collect();
        let (near, far) = (1.0 / cfg.distances_au.0, 1.0 / cfg.distances_au.1);
        let sigma = (near - far) / 2.0;
        let prior = (
            [0.0, 0.0, 0.0, 0.0, 1.0 / sigma],
            (near + far) / 2.0 / sigma,
        );
        let mut linker = Linker {
            detections,
            sightings,
            cfg,
            prior,
            epoch_jd,
            origin,
            axes,
            passes: Vec::new(),
            neighbors: Vec::new(),
        };
        linker.passes = linker.passes();
        linker.neighbors = linker.neighbors();
        Some(linker)
    }

    fn passes(&self) -> Vec<Pass> {
        let mut passes: HashMap<i64, Pass> = HashMap::new();
        for (i, s) in self.sightings.iter().enumerate() {
            let k = (s.t / PASS_DAYS).floor();
            let pass = passes.entry(k as i64).or_insert_with(|| Pass {
                t: (k + 0.5) * PASS_DAYS,
                cells: HashMap::new(),
                low: [f64::INFINITY; 2],
                high: [f64::NEG_INFINITY; 2],
            });
            for axis in 0..2 {
                pass.low[axis] = pass.low[axis].min(s.place[axis]);
                pass.high[axis] = pass.high[axis].max(s.place[axis]);
            }
            let at = (cell(s.place[0]), cell(s.place[1]));
            pass.cells.entry(at).or_default().push(i);
        }
        let mut passes: Vec<Pass> = passes.into_values().collect();
        passes.sort_by(|a, b| a.t.total_cmp(&b.t));
        passes
    }

    /// How many detections as bright each has around it, in its pass.
    fn neighbors(&self) -> Vec<usize> {
        let mut counts = vec![0; self.sightings.len()];
        for pass in &self.passes {
            for (&(x, y), members) in &pass.cells {
                let near: Vec<usize> = (x - 1..=x + 1)
                    .flat_map(|i| (y - 1..=y + 1).map(move |j| (i, j)))
                    .filter_map(|at| pass.cells.get(&at))
                    .flatten()
                    .copied()
                    .collect();
                for &i in members {
                    let faintest = self.detections[i].detection.mag.unwrap_or(f64::INFINITY);
                    let a = self.sightings[i].place;
                    counts[i] = near
                        .iter()
                        .filter(|&&k| {
                            let p = self.sightings[k].place;
                            let mag = self.detections[k].detection.mag;
                            k != i
                                && mag.is_none_or(|m| m <= faintest)
                                && (p[0] - a[0]).hypot(p[1] - a[1]) < CELL_ARCSEC
                        })
                        .count();
                }
            }
        }
        counts
    }

    fn solve(&self, members: &[usize]) -> Option<Path> {
        let rows: Vec<Row> = members
            .iter()
            .flat_map(|&i| self.sightings[i].rows())
            .chain([self.prior])
            .collect();
        let mut normal = [[0.0; 5]; 5];
        let mut right = [0.0; 5];
        for (a, b) in &rows {
            for i in 0..5 {
                right[i] += a[i] * b;
                for j in 0..5 {
                    normal[i][j] += a[i] * a[j];
                }
            }
        }
        let covariance = inverse(&normal)?;
        let times = |b: &[f64; 5]| -> [f64; 5] {
            std::array::from_fn(|i| covariance[i].iter().zip(b).map(|(c, r)| c * r).sum())
        };
        let left =
            |p: &[f64; 5], (a, b): &Row| b - a.iter().zip(p).map(|(x, y)| x * y).sum::<f64>();
        let mut p = times(&right);
        // One correction takes out the rounding of the normal equations.
        let mut remaining = [0.0; 5];
        for row in &rows {
            let r = left(&p, row);
            for (sum, a) in remaining.iter_mut().zip(row.0) {
                *sum += a * r;
            }
        }
        for (v, step) in p.iter_mut().zip(times(&remaining)) {
            *v += step;
        }
        let chi2 = rows.iter().map(|row| left(&p, row).powi(2)).sum();
        Some(Path {
            p,
            covariance,
            chi2,
        })
    }

    /// Whether the path is bound at some distance within reach that the
    /// detections allow. The speed follows from the distance.
    fn admits(&self, path: &Path) -> bool {
        let (p, c) = (&path.p, &path.covariance);
        let (near, far) = self.cfg.distances_au;
        let sigma = 3.0 * c[4][4].sqrt();
        let low = (p[4] - sigma).max(1.0 / far);
        let high = (p[4] + sigma).min(1.0 / near);
        let left = |i: usize| c[i][i] - c[i][4].powi(2) / c[4][4];
        let slack = 3.0 * (left(1) + left(3)).max(0.0).sqrt() / ARCSEC;
        low <= high
            && (0..=DISTANCE_STEPS).any(|k| {
                let g = low + (high - low) * k as f64 / DISTANCE_STEPS as f64;
                let speed = |i: usize| p[i] + c[i][4] / c[4][4] * (g - p[4]);
                let escape = (2.0 * MU * g.powi(3)).sqrt();
                speed(1).hypot(speed(3)) / ARCSEC < escape + slack.min(0.5 * escape)
            })
    }

    /// Where `path` puts the object for an observer like that of `s`, and how
    /// uncertain each coordinate is.
    fn seen(&self, path: &Path, s: &Sighting, t: f64) -> ([f64; 2], [f64; 2]) {
        let p = &path.p;
        let o: [f64; 3] = std::array::from_fn(|k| s.observer[k] + s.motion[k] * (t - s.t));
        let away = 1.0 - p[4] * o[2];
        let mut place = [0.0; 2];
        let mut sigma = [0.0; 2];
        for axis in 0..2 {
            let k = 2 * axis;
            place[axis] = (p[k] + p[k + 1] * t - p[4] * ARCSEC * o[axis]) / away;
            let slope = [
                (k, 1.0),
                (k + 1, t),
                (4, place[axis] * o[2] - ARCSEC * o[axis]),
            ];
            let var: f64 = slope
                .iter()
                .flat_map(|(i, a)| slope.iter().map(move |(j, b)| (i, a, j, b)))
                .map(|(i, a, j, b)| a * b * path.covariance[*i][*j])
                .sum();
            sigma[axis] = var.max(0.0).sqrt() / away;
        }
        (place, sigma)
    }

    /// The detections of `pass` that `path` could reach.
    fn within_reach(&self, path: &Path, pass: &Pass) -> Vec<usize> {
        let Some(&any) = pass.cells.values().next().and_then(|v| v.first()) else {
            return Vec::new();
        };
        let (place, sigma) = self.seen(path, &self.sightings[any], pass.t);
        let reach: [f64; 2] = std::array::from_fn(|k| {
            4.0 * sigma[k] + 0.5 + PASS_DAYS * path.p[1 + 2 * k].abs().max(5.0)
        });
        let low = std::array::from_fn(|k| (place[k] - reach[k]).max(pass.low[k]));
        let high = std::array::from_fn(|k| (place[k] + reach[k]).min(pass.high[k]));
        let ([x0, y0], [x1, y1]): ([f64; 2], [f64; 2]) = (low, high);
        if x0 > x1 || y0 > y1 {
            return Vec::new();
        }
        let mut found = Vec::new();
        for x in cell(x0)..=cell(x1) {
            for y in cell(y0)..=cell(y1) {
                found.extend(pass.cells.get(&(x, y)).into_iter().flatten().copied());
            }
        }
        found
    }

    /// `members` with one more, if one path still explains them.
    fn with(&self, members: &[usize], next: usize) -> Option<(Vec<usize>, Path)> {
        let mut all = members.to_vec();
        all.push(next);
        let path = self.solve(&all)?;
        let fits = excess(path.chi2, 4 * all.len() - 5) <= self.cfg.max_excess;
        (fits && self.admits(&path)).then_some((all, path))
    }

    /// Chi2 of the magnitudes in one band about their mean, and its degrees of
    /// freedom.
    fn light(&self, members: &[usize]) -> (f64, usize) {
        let mut bands: HashMap<Option<char>, Vec<(f64, f64)>> = HashMap::new();
        for d in members.iter().map(|&i| &self.detections[i].detection) {
            if let (Some(mag), Some(err)) = (d.mag, d.mag_err) {
                let weight = 1.0 / (err * err + self.cfg.intrinsic_mag_scatter.powi(2));
                bands.entry(d.band).or_default().push((mag, weight));
            }
        }
        bands.values().fold((0.0, 0), |(chi2, dof), seen| {
            let total: f64 = seen.iter().map(|(_, w)| w).sum();
            let mean = seen.iter().map(|(m, w)| m * w).sum::<f64>() / total;
            let sum: f64 = seen.iter().map(|(m, w)| w * (m - mean).powi(2)).sum();
            (chi2 + sum, dof + seen.len() - 1)
        })
    }

    fn nights(&self, members: &[usize]) -> usize {
        members
            .iter()
            .map(|&i| self.detections[i].detection.night())
            .collect::<HashSet<_>>()
            .len()
    }

    /// Every path that starts at `first`, each as long as it goes.
    fn from(&self, first: usize) -> Vec<StackTrack> {
        let Some(alone) = self.solve(&[first]) else {
            return Vec::new();
        };
        let start = self.sightings[first].t;
        let later = |t: f64| {
            self.passes
                .iter()
                .filter(move |p| p.t > t + PASS_DAYS / 2.0)
        };
        let mut found = Vec::new();
        for pass in later(start) {
            for second in self.within_reach(&alone, pass) {
                let Some((pair, path)) = self.with(&[first], second) else {
                    continue;
                };
                for third_pass in later(self.sightings[second].t) {
                    for third in self.within_reach(&path, third_pass) {
                        if let Some((three, path)) = self.with(&pair, third) {
                            found.extend(self.finish(three, path));
                        }
                    }
                }
            }
        }
        found
    }

    /// `members` and the best detection of each later pass that fits.
    fn finish(&self, mut members: Vec<usize>, mut path: Path) -> Option<StackTrack> {
        let last = self.sightings[*members.last()?].t;
        for pass in self.passes.iter().filter(|p| p.t > last + PASS_DAYS / 2.0) {
            let best = self
                .within_reach(&path, pass)
                .into_iter()
                .filter_map(|next| self.with(&members, next))
                .min_by(|a, b| a.1.chi2.total_cmp(&b.1.chi2));
            if let Some(longer) = best {
                (members, path) = longer;
            }
        }
        let track = self.track(members, &path);
        (track.members.len() >= self.cfg.min_detections
            && self.nights(&track.members) >= self.cfg.min_nights
            && track.excess() <= self.cfg.max_excess)
            .then_some(track)
    }

    fn track(&self, members: Vec<usize>, path: &Path) -> StackTrack {
        let (light, steps) = self.light(&members);
        let (g, sigma) = (path.p[4], path.covariance[4][4].sqrt());
        StackTrack {
            neighbors: members
                .iter()
                .map(|&i| self.neighbors[i])
                .max()
                .unwrap_or(0),
            chi2: path.chi2 + light,
            degrees_of_freedom: 4 * members.len() - 5 + steps,
            members,
            distance_au: norm(&self.state(path).pos),
            distance_sigma_au: sigma / (g * g),
            epoch_jd: self.epoch_jd,
            orbit: None,
            orbit_chi2: None,
        }
    }

    /// The path as a heliocentric state, moving neither nearer nor farther.
    fn state(&self, path: &Path) -> State {
        let p = &path.p;
        let distance = 1.0 / p[4];
        let along = [p[0] / ARCSEC * distance, p[2] / ARCSEC * distance, distance];
        let speed = [p[1] / ARCSEC * distance, p[3] / ARCSEC * distance, 0.0];
        let turn = |v: &[f64; 3], k: usize| (0..3).map(|a| v[a] * self.axes[a][k]).sum::<f64>();
        let vel: [f64; 3] = std::array::from_fn(|k| turn(&speed, k));
        // The path is where the light left from, so the object has moved on.
        let light_time = distance / C_AU_PER_DAY;
        State {
            pos: std::array::from_fn(|k| self.origin[k] + turn(&along, k) + vel[k] * light_time),
            vel,
        }
    }

    fn with_orbit(&self, mut track: StackTrack) -> StackTrack {
        let observations: Vec<Observation> = track
            .members
            .iter()
            .flat_map(|&i| {
                let s = &self.detections[i];
                moving_observations(&s.detection, &s.rate, &ZTF)
            })
            .collect();
        let chi2 = |state: &State| -> Option<f64> {
            observations
                .iter()
                .map(|obs| {
                    let (x, y) = observed_minus_computed(state, self.epoch_jd, obs)?;
                    Some((x * x + y * y) / obs.site.astrometric_sigma_arcsec.powi(2))
                })
                .sum()
        };
        let Some(state) = self.solve(&track.members).map(|path| self.state(&path)) else {
            return track;
        };
        let level = state_to_elements(&state, self.epoch_jd)
            .zip(rms_arcsec(&state, self.epoch_jd, &observations))
            .map(|(elements, rms_arcsec)| OrbitFit {
                state,
                epoch_jd: self.epoch_jd,
                elements,
                rms_arcsec,
                iterations: 0,
                n_obs: observations.len(),
            });
        let free = converge_orbit(
            &observations,
            &state,
            self.epoch_jd,
            CONVERGE_ITERATIONS,
            Conics::Bound,
        );
        let judged = |fit: OrbitFit| Some((chi2(&fit.state)?, fit));
        let best = match (level.and_then(judged), free.and_then(judged)) {
            (Some(level), Some(free)) if free.0 < level.0 - RADIAL_GAIN => Some(free),
            (level, free) => level.or(free),
        };
        if let Some((chi2, orbit)) = best {
            (track.orbit_chi2, track.orbit) = (Some(chi2), Some(orbit));
        }
        track
    }
}

/// The measured rate as seen on the tangent plane, arcseconds a day.
fn plane_rate(s: &Stacked, axes: &[[f64; 3]; 3]) -> [f64; 2] {
    let d = &s.detection;
    let (east, north) = (
        unit_vector(d.ra + 90.0, 0.0),
        unit_vector(d.ra + 180.0, 90.0 - d.dec),
    );
    let u = unit_vector(d.ra, d.dec);
    let v: [f64; 3] =
        std::array::from_fn(|k| (s.rate.ra * east[k] + s.rate.dec * north[k]) * 3600.0);
    let away = dot(&u, &axes[2]);
    [0, 1].map(|k| (dot(&v, &axes[k]) - dot(&u, &axes[k]) / away * dot(&v, &axes[2])) / away)
}

/// The path and orbit through all of `detections`, however badly they fit.
pub fn fit(detections: &[Stacked], cfg: &StackConfig) -> Option<StackTrack> {
    let linker = Linker::new(detections, cfg)?;
    let members: Vec<usize> = (0..detections.len()).collect();
    let path = linker.solve(&members).filter(|p| linker.admits(p))?;
    Some(linker.with_orbit(linker.track(members, &path)))
}

/// Tracks among stacked detections, best first, each detection in at most one.
pub fn link(detections: &[Stacked], cfg: &StackConfig) -> Vec<StackTrack> {
    let Some(linker) = Linker::new(detections, cfg) else {
        return Vec::new();
    };
    let mut tracks: Vec<StackTrack> = (0..detections.len())
        .into_par_iter()
        .flat_map_iter(|first| linker.from(first))
        .collect();
    // A detection of the object adds one per degree of freedom; one that only
    // happens to pass adds more.
    let cost = |t: &StackTrack| t.chi2 - 2.5 * t.degrees_of_freedom as f64;
    tracks.sort_by(|a, b| cost(a).total_cmp(&cost(b)).then(a.members.cmp(&b.members)));
    let mut claimed = HashSet::new();
    tracks.retain(|t| {
        let free = t.members.iter().all(|m| !claimed.contains(m));
        if free {
            claimed.extend(t.members.iter().copied());
        }
        free
    });
    tracks
        .into_par_iter()
        .map(|track| linker.with_orbit(track))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::discovery::{thor_clusters, ThorSearch};
    use crate::utils::orbit_fit::predict_radec;
    use crate::utils::sso_geometry::{Site, JWST};
    use crate::utils::thor;
    use crate::utils::tracks::BoundFit;

    const POSITION_SIGMA: f64 = 0.012;
    const RATE_SIGMA: f64 = 0.4;
    /// When JWST saw the field of program 1568 in 2023.
    const NIGHTS: [f64; 3] = [2_459_969.56, 2_459_974.05, 2_459_980.14];

    /// A distant object on a circular orbit, `inclination` degrees off the
    /// ecliptic, near (209.4, -10.85) at the middle night.
    fn object(distance_au: f64, east: f64, inclination: f64) -> State {
        let look = unit_vector(209.4 + east / 3600.0, -10.85);
        let from = observer_position(NIGHTS[1], &JWST);
        let pos: [f64; 3] = std::array::from_fn(|k| from[k] + distance_au * look[k]);
        let r = norm(&pos);
        let along = [-pos[1] / r, pos[0] / r, 0.0];
        let (sin, cos) = inclination.to_radians().sin_cos();
        let speed = (MU / r).sqrt();
        let vel = [along[0] * cos * speed, along[1] * cos * speed, sin * speed];
        State { pos, vel }
    }

    /// Errors that look random and are the same every run.
    fn error(k: usize) -> f64 {
        ((k as f64 * 12.9898).sin() * 43758.5453).fract() * 1.5
    }

    fn seen(state: &State, id: i64, jd: f64) -> Stacked {
        let at = |t: f64| predict_radec(state, NIGHTS[1], t, &JWST).unwrap();
        let ((a, b), (ra, dec), (c, d)) = (at(jd - 0.02), at(jd), at(jd + 0.02));
        let cos = dec.to_radians().cos();
        let e = |k: usize| error(4 * id as usize + k);
        Stacked {
            detection: Detection {
                id,
                jd,
                ra: ra + POSITION_SIGMA * e(0) / 3600.0 / cos,
                dec: dec + POSITION_SIGMA * e(1) / 3600.0,
                mag: Some(28.0),
                mag_err: Some(0.1),
                band: None,
                site: Some(Site {
                    astrometric_sigma_arcsec: POSITION_SIGMA,
                    ..JWST
                }),
            },
            rate: Rate {
                ra: (c - a) / 0.04 * cos + RATE_SIGMA * e(2) / 3600.0,
                dec: (d - b) / 0.04 + RATE_SIGMA * e(3) / 3600.0,
                sigma: RATE_SIGMA / 3600.0,
            },
        }
    }

    fn field() -> (Vec<Stacked>, Vec<(f64, f64)>) {
        let objects = [(30.0, 12.0), (43.0, 2.0), (45.0, 25.0), (82.0, 5.0)];
        let mut detections = Vec::new();
        for (k, (distance, inclination)) in objects.iter().enumerate() {
            let state = object(*distance, 40.0 * k as f64, *inclination);
            for (n, night) in NIGHTS.iter().enumerate() {
                detections.push(seen(&state, (10 * k + n) as i64, *night));
            }
        }
        (detections, objects.to_vec())
    }

    #[test]
    fn distant_objects_are_linked_at_their_distances() {
        let (detections, objects) = field();
        let tracks = link(&detections, &StackConfig::default());
        assert_eq!(tracks.len(), objects.len());
        for track in &tracks {
            let k = track.members[0] / 3;
            assert_eq!(track.members, vec![3 * k, 3 * k + 1, 3 * k + 2]);
            let state = object(objects[k].0, 40.0 * k as f64, objects[k].1);
            let truth = norm(&state.pos);
            assert!(
                (track.distance_au - truth).abs() < 0.01 * truth,
                "{} au for {truth}",
                track.distance_au
            );
            let orbit = track.orbit.as_ref().unwrap();
            assert!((orbit.elements.incl - objects[k].1).abs() < 5.0);
            assert!(orbit.rms_arcsec < 0.05, "{}", orbit.rms_arcsec);
        }
    }

    /// Three nights in a row leave the distance open, and with it the speed.
    #[test]
    fn far_objects_are_linked_over_three_nights_in_a_row() {
        let mut detections = Vec::new();
        for k in 0..20 {
            let state = object(60.0 + 2.0 * k as f64, 40.0 * k as f64, 5.0);
            for n in 0..3 {
                let night = NIGHTS[1] + n as f64 - 1.0;
                detections.push(seen(&state, (10 * k + n) as i64, night));
            }
        }
        let tracks = link(&detections, &StackConfig::default());
        assert_eq!(tracks.len(), 20);
        for track in &tracks {
            let k = track.members[0] / 3;
            assert_eq!(track.members, vec![3 * k, 3 * k + 1, 3 * k + 2]);
        }
    }

    #[test]
    fn a_night_moved_aside_links_nothing() {
        let (mut detections, _) = field();
        for s in detections.iter_mut().skip(1).step_by(NIGHTS.len()) {
            s.detection.dec += 15.0 / 3600.0;
        }
        assert!(link(&detections, &StackConfig::default()).is_empty());
    }

    #[test]
    fn a_rate_that_disagrees_breaks_the_link() {
        let (mut detections, _) = field();
        detections[1].rate.ra += 10.0 * detections[1].rate.sigma;
        let tracks = link(&detections, &StackConfig::default());
        assert!(tracks.iter().all(|t| !t.members.contains(&1)));
    }

    #[test]
    fn only_neighbors_as_bright_are_counted() {
        let (mut detections, _) = field();
        let first = detections[0];
        for k in 0..6 {
            let mut near = first;
            near.detection.id = 100 + k;
            near.detection.dec += (k + 3) as f64 / 3600.0;
            near.detection.mag = Some(if k < 4 { 27.0 } else { 29.0 });
            near.rate.ra += 30.0 / 3600.0;
            detections.push(near);
        }
        let tracks = link(&detections, &StackConfig::default());
        let track = tracks.iter().find(|t| t.members.contains(&0)).unwrap();
        assert_eq!(track.neighbors, 4);
    }

    #[test]
    fn a_thor_search_finds_the_same_objects_past_a_passer_by() {
        let (mut detections, objects) = field();
        let mut passer = detections[1];
        passer.detection.id = 1000;
        passer.detection.jd += 0.1;
        passer.detection.dec += 0.7 / 3600.0;
        detections.push(passer);
        let plain: Vec<Detection> = detections.iter().map(|s| s.detection).collect();
        let search = ThorSearch {
            config: thor::Config {
                min_detections: 3,
                min_nights: 3,
                max_residual_rate_deg_per_day: 6.0 / 3600.0,
                rate_steps: 61,
                cluster_radius_arcsec: 1.2,
                max_offset_deg: 1.0,
                max_rms_arcsec: 0.6,
            },
            distances_au: vec![29.0, 30.0, 31.0, 42.0, 44.0, 46.0, 75.0, 82.0, 90.0],
            max_residual_arcsec: 0.06,
            max_poor_residual_arcsec: 0.06,
            site: JWST,
            conics: Conics::Bound,
            rates: detections
                .iter()
                .map(|s| (s.detection.id, s.rate))
                .collect(),
        };
        let mut found: Vec<Vec<i64>> = thor_clusters(&plain, &search)
            .into_iter()
            .filter(|(_, verdict)| verdict.0 == BoundFit::Good)
            .map(|(cluster, _)| cluster.ids)
            .collect();
        found.iter_mut().for_each(|ids| ids.sort_unstable());
        found.sort();
        let whole = |k: usize| (0..3).map(|n| (10 * k + n) as i64).collect::<Vec<i64>>();
        assert_eq!(found, (0..objects.len()).map(whole).collect::<Vec<_>>());
    }
}
