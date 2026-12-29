//! Match detections to known objects by ephemeris.
//!
//! ZTF labels a detection with an MPC designation and Rubin labels it with its
//! own `ssObjectId`, so the two surveys cannot be compared directly. Predicting
//! where every catalogued object sits at a detection's epoch supplies the
//! missing bridge: it names Rubin's objects in MPC terms, and the residual it
//! leaves measures each survey's astrometry against the same reference.

use crate::utils::heliolinc::radec_from_ecliptic;
use crate::utils::linking::{angular_separation_deg, tangent_plane, Detection, Tracklet};
use crate::utils::mpcorb::is_comet_designation;
use crate::utils::orbit_fit::C_AU_PER_DAY;
pub use crate::utils::outburst::median;
use crate::utils::sso_geometry::{
    earth_position_utc, heliocentric_position, observer_position, viewpoint, OrbitalElements, Site,
    ROMAN, TT_MINUS_UTC_DAYS, ZTF,
};
use rayon::prelude::*;
use std::collections::HashMap;

/// One catalogued object.
#[derive(Debug, Clone)]
pub struct OrbitEntry {
    pub designation: String,
    pub elements: OrbitalElements,
    pub uncertainty: Option<u8>,
}

/// A detection attributed to a catalogued object.
#[derive(Debug, Clone)]
pub struct Match {
    pub detection_id: i64,
    pub designation: String,
    pub separation_arcsec: f64,
    pub jd: f64,
    pub night: i64,
}

/// How wide to search, at each of the two stages.
#[derive(Debug, Clone)]
pub struct IdentifyConfig {
    /// Shortlisting radius around each object's path through the night, degrees.
    pub coarse_radius_deg: f64,
    /// Where the observations were made from, for the parallax correction.
    pub site: Site,
    /// Radius a refined prediction must fall inside to count, arcseconds.
    ///
    /// Has to cover the error two-body propagation accumulates between the
    /// catalogue's epoch and the observation, which is tens of arcseconds at the
    /// few months MPCORB's single standard epoch implies. Measured against
    /// `ssnamenr` over a night at an 86-day gap: recall is 1.7% at 10", 68.6% at
    /// 20", 98.9% at 30" and saturates at 99.4% by 60", while the false-match
    /// rate is flat at 0.55% from 30" all the way out to 600" -- asteroids are
    /// sparse enough that a wide radius costs almost nothing. The default
    /// doubles the saturation point so a staler catalogue still resolves.
    pub match_radius_arcsec: f64,
    pub comet_match_radius_arcsec: Option<f64>,
}

impl Default for IdentifyConfig {
    fn default() -> Self {
        Self {
            coarse_radius_deg: 1.5,
            site: ZTF,
            match_radius_arcsec: 120.0,
            comet_match_radius_arcsec: None,
        }
    }
}

/// Apparent position of `elements` at `jd` (UTC) as seen from `site`, degrees.
///
/// Topocentric rather than geocentric: an Earth radius of offset is several
/// arcseconds against a main-belt asteroid, which is a large share of the
/// residual a catalogue match has to tolerate. Light-time corrected for the
/// same reason, that being the larger of the two at tens of arcseconds.
pub fn predict_radec_from(elements: &OrbitalElements, jd: f64, site: &Site) -> (f64, f64) {
    let observer = observer_position(jd, site);
    radec_from_ecliptic(&light_time_corrected(elements, jd, &observer))
}

/// Vector from `observer` to where `elements` was when its light left, au.
fn light_time_corrected(elements: &OrbitalElements, jd: f64, observer: &[f64; 3]) -> [f64; 3] {
    let mut tau = 0.0;
    let mut los = [0.0; 3];
    for _ in 0..2 {
        let helio = heliocentric_position(elements, jd + TT_MINUS_UTC_DAYS - tau);
        los = [
            helio[0] - observer[0],
            helio[1] - observer[1],
            helio[2] - observer[2],
        ];
        tau = (los[0] * los[0] + los[1] * los[1] + los[2] * los[2]).sqrt() / C_AU_PER_DAY;
    }
    los
}

/// Apparent position from the Earth's centre, degrees.
pub fn predict_radec(elements: &OrbitalElements, jd: f64) -> (f64, f64) {
    radec_from_ecliptic(&light_time_corrected(elements, jd, &earth_position_utc(jd)))
}

/// Catalogued objects' paths on the sky, bucketed so a position's
/// neighbours are found without scanning the catalogue.
///
/// Cells are `size` degrees in dec. Each dec band is cut into RA bins at least
/// `size` wide on the sky at the band's poleward edge, so the 3x3 cells around
/// a position hold everything within `size` of it.
struct SkyGrid {
    size: f64,
    cells: HashMap<(i64, i64), Vec<usize>>,
}

impl SkyGrid {
    fn along(start: &[(f64, f64)], end: &[(f64, f64)], spacing: f64, size: f64) -> Self {
        let mut cells: HashMap<(i64, i64), Vec<usize>> = HashMap::new();
        for (i, (&a, &b)) in start.iter().zip(end).enumerate() {
            let steps = (angular_separation_deg(a.0, a.1, b.0, b.1) / spacing)
                .ceil()
                .max(1.0) as usize;
            let mut keys: Vec<(i64, i64)> = Vec::new();
            for step in 0..=steps {
                let (ra, dec) = interpolate(a, b, step as f64 / steps as f64);
                let band = Self::band(dec, size);
                let key = (band, Self::bin(ra, band, size));
                if !keys.contains(&key) {
                    keys.push(key);
                }
            }
            for key in keys {
                cells.entry(key).or_default().push(i);
            }
        }
        SkyGrid { size, cells }
    }

    fn band(dec: f64, size: f64) -> i64 {
        (dec / size).floor() as i64
    }

    /// RA bins in `band`: as many as fit at the band's poleward edge.
    fn bins(band: i64, size: f64) -> i64 {
        let lower = band as f64 * size;
        let edge = lower.abs().max((lower + size).abs()).min(89.999);
        ((360.0 * edge.to_radians().cos() / size).floor() as i64).max(1)
    }

    fn bin(ra: f64, band: i64, size: f64) -> i64 {
        let bins = Self::bins(band, size);
        ((ra.rem_euclid(360.0) / 360.0 * bins as f64).floor() as i64).min(bins - 1)
    }

    /// Indices of every position within `size` of `(ra, dec)`, and some more.
    fn near(&self, ra: f64, dec: f64) -> Vec<usize> {
        let band = Self::band(dec, self.size);
        let mut keys: Vec<(i64, i64)> = Vec::with_capacity(9);
        for b in band - 1..=band + 1 {
            let bins = Self::bins(b, self.size);
            let x = Self::bin(ra, b, self.size);
            for dx in -1..=1 {
                let key = (b, (x + dx).rem_euclid(bins));
                // A band with fewer than three bins wraps onto itself.
                if !keys.contains(&key) {
                    keys.push(key);
                }
            }
        }
        let mut out: Vec<usize> = keys
            .iter()
            .filter_map(|k| self.cells.get(k))
            .flatten()
            .copied()
            .collect();
        out.sort_unstable();
        out.dedup();
        out
    }
}

pub struct NightPaths {
    first: f64,
    span: f64,
    start: Vec<(f64, f64)>,
    end: Option<Vec<(f64, f64)>>,
    grid: SkyGrid,
    radius_deg: f64,
}

impl NightPaths {
    pub fn new(
        orbits: &[OrbitEntry],
        first: f64,
        last: f64,
        radius_deg: f64,
        site: Option<&Site>,
    ) -> Self {
        let place = |jd: f64| -> Vec<(f64, f64)> {
            let observer = viewpoint(jd, site);
            orbits
                .par_iter()
                .map(|o| radec_from_ecliptic(&light_time_corrected(&o.elements, jd, &observer)))
                .collect()
        };
        let start = place(first);
        let end = (last > first).then(|| place(last));
        let spacing = radius_deg / 2.0;
        // Widened by the spacing, so a path point between two samples is still found.
        let grid = SkyGrid::along(
            &start,
            end.as_deref().unwrap_or(&start),
            spacing,
            radius_deg + spacing,
        );
        NightPaths {
            first,
            span: last - first,
            start,
            end,
            grid,
            radius_deg,
        }
    }

    fn near(&self, ra: f64, dec: f64, jd: f64) -> impl Iterator<Item = usize> + '_ {
        let f = if self.span > 0.0 {
            (jd - self.first) / self.span
        } else {
            0.0
        };
        let end = self.end.as_deref().unwrap_or(&self.start);
        // The grid overreaches, so gate on the separation before paying for a
        // second propagation.
        self.grid.near(ra, dec).into_iter().filter(move |&idx| {
            let (night_ra, night_dec) = interpolate(self.start[idx], end[idx], f);
            angular_separation_deg(ra, dec, night_ra, night_dec) <= self.radius_deg
        })
    }
}

fn interpolate(a: (f64, f64), b: (f64, f64), f: f64) -> (f64, f64) {
    let unit = |(ra, dec): (f64, f64)| {
        let (ra, dec) = (ra.to_radians(), dec.to_radians());
        [dec.cos() * ra.cos(), dec.cos() * ra.sin(), dec.sin()]
    };
    let (u, v) = (unit(a), unit(b));
    let p = [
        u[0] + f * (v[0] - u[0]),
        u[1] + f * (v[1] - u[1]),
        u[2] + f * (v[2] - u[2]),
    ];
    let n = (p[0] * p[0] + p[1] * p[1] + p[2] * p[2]).sqrt();
    (
        p[1].atan2(p[0]).to_degrees().rem_euclid(360.0),
        (p[2] / n).clamp(-1.0, 1.0).asin().to_degrees(),
    )
}

/// Attribute each detection to the catalogued object it sits closest to.
///
/// Two stages, because propagating the whole catalogue per detection is
/// wasteful: every object is placed at the night's first and last epochs to
/// shortlist candidates, then only those are recomputed at the detection's
/// own epoch. The shortlist comes from a sky grid rather than a dec band
/// spanning every RA, and the detections of a night are matched in parallel.
pub fn identify(
    detections: &[Detection],
    orbits: &[OrbitEntry],
    cfg: &IdentifyConfig,
) -> Vec<Match> {
    let mut by_night: HashMap<(i64, bool), Vec<&Detection>> = HashMap::new();
    for d in detections {
        by_night
            .entry((d.night(), d.site == Some(ROMAN)))
            .or_default()
            .push(d);
    }

    // Sorted, since a HashMap's order would carry into `matches`.
    let mut nights: Vec<((i64, bool), Vec<&Detection>)> = by_night.into_iter().collect();
    nights.sort_by_key(|(night, _)| *night);

    let mut matches = Vec::new();
    for (_, dets) in nights {
        let first = dets.iter().map(|d| d.jd).fold(f64::INFINITY, f64::min);
        let last = dets.iter().map(|d| d.jd).fold(f64::NEG_INFINITY, f64::max);
        let paths = NightPaths::new(
            orbits,
            first,
            last,
            cfg.coarse_radius_deg,
            dets[0].site.as_ref(),
        );

        let found: Vec<Match> = dets
            .par_iter()
            .filter_map(|d| {
                closest(d, orbits, &paths, cfg).map(|(idx, sep)| Match {
                    detection_id: d.id,
                    designation: orbits[idx].designation.clone(),
                    separation_arcsec: sep,
                    jd: d.jd,
                    night: d.night(),
                })
            })
            .collect();
        matches.extend(found);
    }
    matches
}

pub fn closest(
    d: &Detection,
    orbits: &[OrbitEntry],
    paths: &NightPaths,
    cfg: &IdentifyConfig,
) -> Option<(usize, f64)> {
    let mut best: Option<(f64, usize)> = None;
    let observer = observer_position(d.jd, d.site.as_ref().unwrap_or(&cfg.site));
    for idx in paths.near(d.ra, d.dec, d.jd) {
        let (pra, pdec) = radec_from_ecliptic(&light_time_corrected(
            &orbits[idx].elements,
            d.jd,
            &observer,
        ));
        let sep = angular_separation_deg(d.ra, d.dec, pra, pdec) * 3600.0;
        let within = sep <= cfg.match_radius_arcsec
            || cfg
                .comet_match_radius_arcsec
                .is_some_and(|r| sep <= r && is_comet_designation(&orbits[idx].designation));
        // Ties go to the lower index, so the result does not
        // depend on the order the grid returns candidates in.
        if within && best.is_none_or(|(b, i)| sep < b || (sep == b && idx < i)) {
            best = Some((sep, idx));
        }
    }
    best.map(|(sep, idx)| (idx, sep))
}

/// How much agreement makes a linked track a catalogued object.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct KnownRule {
    /// Share of the track's detections that must match one designation.
    pub min_fraction: f64,
    /// Distinct nights those matching detections must span.
    pub min_nights: usize,
    /// How far any agreeing detection's separation may stray from their
    /// median, arcseconds. A catalogued orbit's error grows over months, so the
    /// real object sits at a nearly constant offset over a few nights; an
    /// unrelated neighbour moving almost in parallel drifts by tens of
    /// arcseconds a night.
    pub max_scatter_arcsec: f64,
    pub max_drift_arcsec_per_day: f64,
    /// Median separation allowed when the MPC rates the orbit U 2 or better.
    pub max_offset_arcsec: f64,
}

impl Default for KnownRule {
    /// Tuned on synthetic tracks against a catalogue of MPCORB's size, where
    /// 43% of a new object's detections land within 120" of some catalogued
    /// orbit: two thirds agreeing over two nights at a steady separation left
    /// 1 new object in 2,000 designated, and no known one missed. Half
    /// agreeing with no steadiness test designated 43.
    fn default() -> Self {
        Self {
            min_fraction: 2.0 / 3.0,
            min_nights: 2,
            max_scatter_arcsec: 10.0,
            max_drift_arcsec_per_day: 2.0,
            max_offset_arcsec: 30.0,
        }
    }
}

/// The designation a track's detections agree on, when enough of them do.
///
/// One detection landing near a catalogued orbit is weak evidence: at the
/// default match radius a random position near the ecliptic finds some object
/// a quarter to nearly half of the time. The same object on most of a track's
/// detections, across nights and at a steady offset, is not chance. `matches`
/// holds whatever [`identify`] returned for the track's `n_detections`
/// detections.
pub fn track_designation(
    matches: &[&Match],
    n_detections: usize,
    rule: &KnownRule,
) -> Option<String> {
    let (designation, agreeing) = leading_designation(matches)?;
    let nights: std::collections::BTreeSet<i64> = agreeing.iter().map(|m| m.night).collect();
    let separations: Vec<f64> = agreeing.iter().map(|m| m.separation_arcsec).collect();
    let centre = median(&separations)?;
    let jds: Vec<f64> = agreeing.iter().map(|m| m.jd).collect();
    let middle = median(&jds)?;
    let steady = agreeing.iter().all(|m| {
        (m.separation_arcsec - centre).abs()
            <= rule.max_scatter_arcsec + rule.max_drift_arcsec_per_day * (m.jd - middle).abs()
    });
    (agreeing.len() as f64 >= rule.min_fraction * n_detections as f64
        && nights.len() >= rule.min_nights
        && steady)
        .then(|| designation.to_string())
}

pub fn leading_designation<'a>(matches: &[&'a Match]) -> Option<(&'a str, Vec<&'a Match>)> {
    let mut votes: HashMap<&str, Vec<&Match>> = HashMap::new();
    for m in matches {
        votes.entry(m.designation.as_str()).or_default().push(m);
    }
    votes
        .into_iter()
        .max_by(|a, b| a.1.len().cmp(&b.1.len()).then(b.0.cmp(a.0)))
}

/// A steady neighbour passes the rule, so this radius is tight.
const NBODY_MATCH_RADIUS_ARCSEC: f64 = 10.0;

/// Arcseconds from each detection to the object, where its orbit could be propagated.
pub fn nbody_separations(
    detections: &[&Detection],
    elements: &OrbitalElements,
    site: &Site,
) -> Option<Vec<Option<f64>>> {
    let mut epochs: Vec<f64> = detections.iter().map(|d| d.jd).collect();
    epochs.sort_by(f64::total_cmp);
    epochs.dedup();
    let propagated = crate::utils::nbody::propagate_all(std::slice::from_ref(elements), &epochs, 0)
        .ok()?
        .pop()?;
    Some(
        detections
            .iter()
            .map(|d| {
                let at = propagated
                    .get(epochs.partition_point(|&jd| jd < d.jd))
                    .copied()
                    .flatten()?;
                let (ra, dec) = predict_radec_from(&at, d.jd, d.site.as_ref().unwrap_or(site));
                Some(angular_separation_deg(ra, dec, d.ra, d.dec) * 3600.0)
            })
            .collect(),
    )
}

/// Two-body from the catalog's N-body epoch drifts arcseconds a day near Earth.
pub fn designation_on_nbody_orbit(
    detections: &[&Detection],
    n_detections: usize,
    designation: &str,
    elements: &OrbitalElements,
    cfg: &IdentifyConfig,
    rule: &KnownRule,
) -> Option<String> {
    let matches: Vec<Match> = detections
        .iter()
        .zip(nbody_separations(detections, elements, &cfg.site)?)
        .filter_map(|(d, separation)| {
            let separation_arcsec = separation?;
            (separation_arcsec <= NBODY_MATCH_RADIUS_ARCSEC).then(|| Match {
                detection_id: d.id,
                designation: designation.to_string(),
                separation_arcsec,
                jd: d.jd,
                night: d.night(),
            })
        })
        .collect();
    let matches: Vec<&Match> = matches.iter().collect();
    track_designation(&matches, n_detections, rule)
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct MotionRule {
    pub radius_arcsec: f64,
    /// In units of the rate error the site's astrometry leaves over the tracklet.
    pub rate_sigma: f64,
}

impl Default for MotionRule {
    fn default() -> Self {
        Self {
            radius_arcsec: 30.0,
            rate_sigma: 4.0,
        }
    }
}

const RATE_STEP_DAYS: f64 = 0.01;

pub fn known_tracklets(
    tracklets: &[Tracklet],
    detections: &[Detection],
    orbits: &[OrbitEntry],
    cfg: &IdentifyConfig,
    rule: &MotionRule,
) -> Vec<Option<String>> {
    let by_id: HashMap<i64, &Detection> = detections.iter().map(|d| (d.id, d)).collect();
    let mut by_night: HashMap<(i64, bool), Vec<usize>> = HashMap::new();
    for (k, t) in tracklets.iter().enumerate() {
        by_night
            .entry((t.night(), t.site == Some(ROMAN)))
            .or_default()
            .push(k);
    }
    let mut known = vec![None; tracklets.len()];
    for members in by_night.into_values() {
        let epochs = members.iter().map(|&k| tracklets[k].jd_ref);
        let first = epochs.clone().fold(f64::INFINITY, f64::min);
        let last = epochs.fold(f64::NEG_INFINITY, f64::max);
        let paths = NightPaths::new(
            orbits,
            first,
            last,
            cfg.coarse_radius_deg,
            tracklets[members[0]].site.as_ref(),
        );
        let found: Vec<(usize, Option<usize>)> = members
            .par_iter()
            .map(|&k| {
                (
                    k,
                    moving_with(&tracklets[k], &by_id, orbits, &paths, cfg, rule),
                )
            })
            .collect();
        for (k, idx) in found {
            known[k] = idx.map(|i| orbits[i].designation.clone());
        }
    }
    known
}

fn moving_with(
    t: &Tracklet,
    by_id: &HashMap<i64, &Detection>,
    orbits: &[OrbitEntry],
    paths: &NightPaths,
    cfg: &IdentifyConfig,
    rule: &MotionRule,
) -> Option<usize> {
    let members: Vec<&Detection> = t
        .ids
        .iter()
        .filter_map(|id| by_id.get(id).copied())
        .collect();
    let site = members.first().and_then(|d| d.site).unwrap_or(cfg.site);
    let spread: f64 = members.iter().map(|d| (d.jd - t.jd_ref).powi(2)).sum();
    if spread <= 0.0 {
        return None;
    }
    let tolerance = rule.rate_sigma * site.astrometric_sigma_arcsec / spread.sqrt();
    let half = RATE_STEP_DAYS / 2.0;
    let observed = (
        crate::utils::linking::predict(t, t.jd_ref - half),
        crate::utils::linking::predict(t, t.jd_ref + half),
    );
    let [now, before, after] =
        [t.jd_ref, t.jd_ref - half, t.jd_ref + half].map(|jd| (jd, observer_position(jd, &site)));
    let seen = |elements: &OrbitalElements, (jd, observer): &(f64, [f64; 3])| {
        radec_from_ecliptic(&light_time_corrected(elements, *jd, observer))
    };
    paths
        .near(t.ra_ref, t.dec_ref, t.jd_ref)
        .filter_map(|idx| {
            let elements = &orbits[idx].elements;
            let center = seen(elements, &now);
            let sep = angular_separation_deg(t.ra_ref, t.dec_ref, center.0, center.1) * 3600.0;
            if sep > rule.radius_arcsec {
                return None;
            }
            let predicted = (seen(elements, &before), seen(elements, &after));
            let (ox, oy) = displacement(observed, center)?;
            let (px, py) = displacement(predicted, center)?;
            let gap = (ox - px).hypot(oy - py) * 3600.0 / RATE_STEP_DAYS;
            (gap <= tolerance).then_some((sep, idx))
        })
        .min_by(|a, b| a.0.total_cmp(&b.0).then(a.1.cmp(&b.1)))
        .map(|(_, idx)| idx)
}

fn displacement((from, to): ((f64, f64), (f64, f64)), center: (f64, f64)) -> Option<(f64, f64)> {
    let a = tangent_plane(from.0, from.1, center.0, center.1)?;
    let b = tangent_plane(to.0, to.1, center.0, center.1)?;
    Some((b.0 - a.0, b.1 - a.1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::sso_geometry::ROMAN;

    fn ceres_like() -> OrbitalElements {
        OrbitalElements::elliptical(2460000.5, 2.7658, 0.0785, 10.588, 80.25, 73.6, 100.0)
    }

    fn pallas_like() -> OrbitalElements {
        OrbitalElements::elliptical(2460000.5, 2.7696, 0.2307, 34.93, 172.89, 310.97, 254.25)
    }

    /// Eros as Horizons places it from Roman, 15' from where Palomar sees it.
    #[test]
    fn predicts_where_roman_sees_an_asteroid() {
        let eros = OrbitalElements::elliptical(
            2_461_313.5,
            1.458_268_01,
            0.222_848_061,
            10.828_554_72,
            304.267_998_2,
            178.923_097_4,
            125.755_095_35,
        );
        let off = |site| {
            let (ra, dec) = predict_radec_from(&eros, 2_461_316.0, site);
            angular_separation_deg(ra, dec, 236.667_809_668, -25.143_004_116) * 3600.0
        };
        assert!(off(&ROMAN) < 0.1, "{}", off(&ROMAN));
        assert!((900.0..905.0).contains(&off(&ZTF)), "{}", off(&ZTF));
    }

    /// From Roman it is degrees from where the ground sees it that night.
    #[test]
    fn test_names_a_passing_object_from_roman_and_from_the_ground() {
        use crate::utils::heliolinc::{state_to_elements, State};
        use crate::utils::linking::{find_tracklets, TrackletConfig};
        let jd = 2_461_330.7;
        let earth = earth_position_utc(jd);
        let (before, after) = (earth_position_utc(jd - 0.5), earth_position_utc(jd + 0.5));
        let state = State {
            pos: std::array::from_fn(|k| earth[k] + [0.06, 0.12, 0.03][k]),
            vel: std::array::from_fn(|k| after[k] - before[k] + [0.0003, -0.0006, 0.0006][k]),
        };
        let mut orbits = catalogue();
        orbits.push(OrbitEntry {
            designation: "passing".to_string(),
            elements: state_to_elements(&state, jd).expect("bound"),
            uncertainty: None,
        });
        let detections: Vec<Detection> = [None, Some(ROMAN)]
            .into_iter()
            .flat_map(|site| (0..3).map(move |n| (site, n)))
            .enumerate()
            .map(|(id, (site, n))| {
                let jd = jd + 0.02 * n as f64;
                let (ra, dec) = predict_radec_from(&orbits[2].elements, jd, &site.unwrap_or(ZTF));
                Detection {
                    id: id as i64,
                    jd,
                    ra,
                    dec,
                    mag: Some(19.0),
                    mag_err: Some(0.1),
                    band: Some('r'),
                    site,
                }
            })
            .collect();
        let (ground, roman) = (&detections[0], &detections[3]);
        let apart = angular_separation_deg(ground.ra, ground.dec, roman.ra, roman.dec);
        assert!(apart > 2.0, "{apart} deg");
        let cfg = IdentifyConfig::default();
        let found = identify(&detections, &orbits, &cfg);
        assert_eq!(found.len(), 6);
        assert!(found.iter().all(|m| m.designation == "passing"));

        let tracklets: Vec<Tracklet> = detections
            .chunks(3)
            .flat_map(|dets| find_tracklets(dets, &TrackletConfig::default()))
            .collect();
        assert_eq!(tracklets.len(), 2);
        let known = known_tracklets(
            &tracklets,
            &detections,
            &orbits,
            &cfg,
            &MotionRule::default(),
        );
        assert!(
            known.iter().all(|k| k.as_deref() == Some("passing")),
            "{known:?}"
        );
    }

    fn catalogue() -> Vec<OrbitEntry> {
        vec![
            OrbitEntry {
                designation: "1".to_string(),
                elements: ceres_like(),
                uncertainty: None,
            },
            OrbitEntry {
                designation: "2".to_string(),
                elements: pallas_like(),
                uncertainty: None,
            },
        ]
    }

    /// A detection placed exactly where `elements` predicts at `jd`.
    fn detection_of(elements: &OrbitalElements, jd: f64, id: i64) -> Detection {
        // Placed as the site would see it, since that is what `identify`
        // predicts; a geocentric fixture is offset by the parallax.
        let (ra, dec) = predict_radec_from(elements, jd, &ZTF);
        Detection {
            id,
            jd,
            ra,
            dec,
            mag: None,
            mag_err: None,
            band: None,
            site: None,
        }
    }

    #[test]
    fn test_identifies_the_right_object() {
        let jd = 2460010.3;
        let dets = vec![
            detection_of(&ceres_like(), jd, 1),
            detection_of(&pallas_like(), jd, 2),
        ];
        let found = identify(&dets, &catalogue(), &IdentifyConfig::default());
        assert_eq!(found.len(), 2);
        let by_id: HashMap<i64, &Match> = found.iter().map(|m| (m.detection_id, m)).collect();
        assert_eq!(by_id[&1].designation, "1");
        assert_eq!(by_id[&2].designation, "2");
        assert!(found.iter().all(|m| m.separation_arcsec < 1e-3));
    }

    #[test]
    fn test_leaves_an_unknown_position_unmatched() {
        // A degree off any catalogued object at this epoch.
        let jd = 2460010.3;
        let (ra, dec) = predict_radec_from(&ceres_like(), jd, &ZTF);
        let dets = vec![Detection {
            id: 9,
            jd,
            ra,
            dec: dec + 1.0,
            mag: None,
            mag_err: None,
            band: None,
            site: None,
        }];
        assert!(identify(&dets, &catalogue(), &IdentifyConfig::default()).is_empty());
    }

    #[test]
    fn test_a_small_offset_is_reported_not_discarded() {
        let jd = 2460010.3;
        let mut d = detection_of(&ceres_like(), jd, 1);
        // Two arcseconds north, the scale of a survey-to-survey difference.
        d.dec += 2.0 / 3600.0;
        let found = identify(&[d], &catalogue(), &IdentifyConfig::default());
        assert_eq!(found.len(), 1);
        assert!(
            (found[0].separation_arcsec - 2.0).abs() < 0.05,
            "separation {}",
            found[0].separation_arcsec
        );
    }

    #[test]
    fn test_matches_an_object_too_fast_for_one_placement_a_night() {
        use crate::utils::heliolinc::{state_to_elements, State};

        let jd = 2460010.6;
        let earth = earth_position_utc(jd);
        let (before, after) = (earth_position_utc(jd - 0.5), earth_position_utc(jd + 0.5));
        let r = (earth[0] * earth[0] + earth[1] * earth[1] + earth[2] * earth[2]).sqrt();
        let state = State {
            pos: [0, 1, 2].map(|k| earth[k] * (1.0 + 0.03 / r)),
            vel: [
                after[0] - before[0],
                after[1] - before[1],
                after[2] - before[2] + 0.01,
            ],
        };
        let fast = vec![OrbitEntry {
            designation: "fast".to_string(),
            elements: state_to_elements(&state, jd).expect("a bound orbit"),
            uncertainty: None,
        }];
        let dets = vec![
            detection_of(&fast[0].elements, 2460010.62, 1),
            detection_of(&fast[0].elements, 2460010.95, 2),
        ];
        assert!(
            angular_separation_deg(dets[0].ra, dets[0].dec, dets[1].ra, dets[1].dec) > 5.0,
            "the fixture should move several degrees within the night"
        );
        let found = identify(&dets, &fast, &IdentifyConfig::default());
        assert_eq!(found.len(), 2);
    }

    #[test]
    fn test_matches_across_separate_nights() {
        let dets = vec![
            detection_of(&ceres_like(), 2460010.3, 1),
            detection_of(&ceres_like(), 2460014.3, 2),
        ];
        let found = identify(&dets, &catalogue(), &IdentifyConfig::default());
        assert_eq!(found.len(), 2);
        assert!(found.iter().all(|m| m.designation == "1"));
    }

    #[test]
    fn test_a_tracklet_is_known_only_when_it_moves_as_predicted() {
        use crate::utils::linking::{fit_tracklet, TrackletConfig};
        use crate::utils::sso_geometry::DECAM;

        let detection = |id: i64, jd: f64, north_arcsec: f64| {
            let (ra, dec) = predict_radec_from(&ceres_like(), jd, &DECAM);
            Detection {
                id,
                jd,
                ra,
                dec: dec + north_arcsec / 3600.0,
                mag: None,
                mag_err: None,
                band: None,
                site: Some(DECAM),
            }
        };
        let (a, b) = (2460010.6, 2460010.63);
        let detections = vec![
            detection(1, a, 0.0),
            detection(2, b, 0.0),
            detection(3, a, 0.0),
            detection(4, b, 3.0),
            detection(5, a, 40.0),
            detection(6, b, 40.0),
        ];
        let tracklets: Vec<Tracklet> = detections
            .chunks(2)
            .map(|pair| fit_tracklet(pair, &TrackletConfig::default()).expect("a tracklet"))
            .collect();
        let known = known_tracklets(
            &tracklets,
            &detections,
            &catalogue(),
            &IdentifyConfig::default(),
            &MotionRule::default(),
        );
        assert_eq!(known, vec![Some("1".to_string()), None, None]);
    }

    /// A spread of orbits, deterministic, reaching high inclinations so some
    /// objects sit near the poles and some near RA 0.
    fn scattered_catalogue(n: usize) -> Vec<OrbitEntry> {
        let mut state: u64 = 0x2545_F491_4F6C_DD1D;
        let mut next = move || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            (state >> 11) as f64 / (1u64 << 53) as f64
        };
        (0..n)
            .map(|i| OrbitEntry {
                designation: format!("S{i}"),
                elements: OrbitalElements::elliptical(
                    2460000.5,
                    1.8 + 1.8 * next(),
                    0.3 * next(),
                    90.0 * next(),
                    360.0 * next(),
                    360.0 * next(),
                    360.0 * next(),
                ),
                uncertainty: None,
            })
            .collect()
    }

    /// The answer without a shortlist: every object refined at every detection.
    fn brute_force(
        detections: &[Detection],
        orbits: &[OrbitEntry],
        cfg: &IdentifyConfig,
    ) -> Vec<(i64, String)> {
        detections
            .iter()
            .filter_map(|d| {
                let mut best: Option<(f64, usize)> = None;
                for (idx, o) in orbits.iter().enumerate() {
                    let (pra, pdec) =
                        predict_radec_from(&o.elements, d.jd, d.site.as_ref().unwrap_or(&cfg.site));
                    let sep = angular_separation_deg(d.ra, d.dec, pra, pdec) * 3600.0;
                    if sep <= cfg.match_radius_arcsec
                        && best.is_none_or(|(b, i)| sep < b || (sep == b && idx < i))
                    {
                        best = Some((sep, idx));
                    }
                }
                best.map(|(_, idx)| (d.id, orbits[idx].designation.clone()))
            })
            .collect()
    }

    /// The sky grid shortlists exactly what a full scan finds, including across
    /// RA 0 and near the poles, where its bins are widest.
    #[test]
    fn test_the_sky_grid_matches_a_full_scan() {
        let orbits = scattered_catalogue(1500);
        let cfg = IdentifyConfig::default();
        let jd = 2460010.3;
        let mut detections: Vec<Detection> = orbits
            .iter()
            .step_by(5)
            .enumerate()
            .map(|(k, o)| {
                // Offset up to a minute of arc, inside the match radius.
                let mut d = detection_of(&o.elements, jd, k as i64);
                d.dec += ((k % 7) as f64 - 3.0) * 20.0 / 3600.0;
                d
            })
            .collect();
        // Positions tied to no object, at the RA seam and the poles.
        for (k, (ra, dec)) in [(359.99, 10.0), (0.01, -5.0), (120.0, 88.5), (300.0, -89.0)]
            .into_iter()
            .enumerate()
        {
            detections.push(Detection {
                id: 10_000 + k as i64,
                jd,
                ra,
                dec,
                mag: None,
                mag_err: None,
                band: None,
                site: None,
            });
        }
        assert!(
            detections.iter().any(|d| d.ra < 1.5 || d.ra > 358.5),
            "the fixture should reach the RA seam"
        );
        assert!(
            detections.iter().any(|d| d.dec.abs() > 60.0),
            "the fixture should reach high declination"
        );

        let mut grid: Vec<(i64, String)> = identify(&detections, &orbits, &cfg)
            .into_iter()
            .map(|m| (m.detection_id, m.designation))
            .collect();
        let mut full = brute_force(&detections, &orbits, &cfg);
        grid.sort();
        full.sort();
        assert!(!full.is_empty());
        assert_eq!(grid, full);
    }

    fn a_match(designation: &str, jd: f64) -> Match {
        Match {
            detection_id: 0,
            designation: designation.to_string(),
            separation_arcsec: 30.0,
            jd,
            night: crate::utils::linking::night_of(jd),
        }
    }

    #[test]
    fn test_a_track_most_of_whose_detections_match_one_object_is_that_object() {
        let matches = [
            a_match("1", 2460010.8),
            a_match("1", 2460010.85),
            a_match("1", 2460012.8),
        ];
        let refs: Vec<&Match> = matches.iter().collect();
        assert_eq!(
            track_designation(&refs, 4, &KnownRule::default()).as_deref(),
            Some("1")
        );
    }

    /// Scattered chance matches, each to a different object, are not a
    /// designation for the track.
    #[test]
    fn test_chance_matches_to_different_objects_are_not_a_designation() {
        let matches = [
            a_match("1", 2460010.8),
            a_match("2", 2460012.8),
            a_match("3", 2460014.8),
        ];
        let refs: Vec<&Match> = matches.iter().collect();
        assert_eq!(track_designation(&refs, 6, &KnownRule::default()), None);
    }

    /// Agreement confined to one night could be a single chance match repeated.
    #[test]
    fn test_agreement_on_a_single_night_is_not_enough() {
        let matches = [
            a_match("1", 2460010.8),
            a_match("1", 2460010.83),
            a_match("1", 2460010.85),
        ];
        let refs: Vec<&Match> = matches.iter().collect();
        assert_eq!(track_designation(&refs, 4, &KnownRule::default()), None);
    }

    /// A neighbour moving almost in parallel can stay inside the radius for two
    /// nights, but its offset drifts; a catalogued object's offset holds still.
    #[test]
    fn test_a_drifting_offset_is_a_neighbour_not_the_object() {
        let at = |jd: f64, sep: f64| Match {
            separation_arcsec: sep,
            ..a_match("1", jd)
        };
        let drifting = [
            at(2460010.8, 20.0),
            at(2460010.85, 21.0),
            at(2460012.8, 70.0),
        ];
        let refs: Vec<&Match> = drifting.iter().collect();
        assert_eq!(track_designation(&refs, 4, &KnownRule::default()), None);

        let steady = [
            at(2460010.8, 20.0),
            at(2460010.85, 21.0),
            at(2460012.8, 24.0),
        ];
        let refs: Vec<&Match> = steady.iter().collect();
        assert_eq!(
            track_designation(&refs, 4, &KnownRule::default()).as_deref(),
            Some("1")
        );
    }

    #[test]
    fn test_a_minority_of_matching_detections_is_not_enough() {
        let matches = [a_match("1", 2460010.8), a_match("1", 2460012.8)];
        let refs: Vec<&Match> = matches.iter().collect();
        assert_eq!(track_designation(&refs, 8, &KnownRule::default()), None);
    }

    #[test]
    fn test_median_of_separations() {
        assert_eq!(median(&mut [3.0, 1.0, 2.0]), Some(2.0));
        assert_eq!(median(&mut []), None);
    }
}
