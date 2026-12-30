//! Cross-night linking: group tracklets from different nights, and different
//! surveys, into tracks belonging to one moving object.
//!
//! A tracklet fixes a direction and an on-sky rate but not a distance, so it
//! cannot be propagated on its own. Assuming a heliocentric distance and radial
//! velocity supplies the missing pair, which turns each tracklet into a full
//! heliocentric state. Tracklets of one object agree on that state once
//! propagated to a common epoch, whatever night or survey they came from;
//! unrelated ones scatter. Sweeping a grid of assumptions and clustering the
//! propagated states is then the whole method (Holman et al. 2018).

use crate::utils::linking::{angular_separation_deg, Detection, Tracklet};
use crate::utils::orbit_fit::{
    converge_orbit, fit_orbit_with, keeps_unbound, predict_radec, rms_arcsec, GiveUp, Observation,
    CONVERGE_ITERATIONS, SCREEN_ITERATIONS,
};
use crate::utils::outburst::{hg12, DEFAULT_G12};
use crate::utils::sso_geometry::{
    dot, earth_position_utc, norm, viewpoint, OrbitalElements, Site, PARABOLIC_TOLERANCE, ZTF,
};
use rayon::prelude::*;
use std::collections::{BTreeMap, HashMap};

/// Heliocentric gravitational parameter, au^3/day^2.
pub(crate) const MU: f64 = 0.017_202_098_95 * 0.017_202_098_95;
/// Obliquity of the ecliptic at J2000, degrees.
const OBLIQUITY_DEG: f64 = 23.439_281;
/// Step for differencing Earth's position, days.
const EARTH_DERIV_STEP: f64 = 0.5;
/// Eccentricity below which an orbit is treated as circular. Ignoring it moves
/// a main-belt position by well under a milliarcsecond.
const CIRCULAR_ECCENTRICITY: f64 = 1e-10;
/// Kilometers per second in one au/day.
pub const KM_S_PER_AU_DAY: f64 = 1_731.456_829;
const UNIVERSAL_TOLERANCE: f64 = 1e-13;
const UNIVERSAL_MAX_ITER: usize = 100;

/// One assumed heliocentric distance and radial velocity at the reference epoch.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Hypothesis {
    /// Heliocentric distance, au.
    pub r_au: f64,
    /// Heliocentric radial velocity, au/day.
    pub rdot_au_per_day: f64,
}

/// A heliocentric state in ecliptic coordinates, au and au/day.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct State {
    pub pos: [f64; 3],
    pub vel: [f64; 3],
}

fn energy(state: &State) -> f64 {
    dot(&state.vel, &state.vel) / 2.0 - MU / norm(&state.pos)
}

pub fn is_bound(state: &State) -> bool {
    energy(state) < 0.0
}

/// The orbits a search or a fit may use.
#[derive(Debug, Clone, Copy, Default, PartialEq)]
pub enum Conics {
    #[default]
    Bound,
    /// Hyperbolae too, up to `vinf_au_per_day` of excess speed, an unbound fit
    /// standing only if it leaves at most `max_rms_arcsec`.
    Unbound {
        vinf_au_per_day: f64,
        max_rms_arcsec: f64,
    },
}

impl Conics {
    /// Unbound for a positive `vinf_au_per_day`, bound otherwise.
    pub fn up_to(vinf_au_per_day: f64, max_rms_arcsec: f64) -> Self {
        if vinf_au_per_day > 0.0 {
            Conics::Unbound {
                vinf_au_per_day,
                max_rms_arcsec,
            }
        } else {
            Conics::Bound
        }
    }

    pub fn admits(self, state: &State) -> bool {
        match self {
            Conics::Bound => is_bound(state),
            Conics::Unbound {
                vinf_au_per_day: vinf,
                ..
            } => energy(state) < vinf * vinf / 2.0,
        }
    }
}

/// Tracklets that agree on a state once propagated to a common epoch.
#[derive(Debug, Clone)]
pub struct Track {
    /// Indices into the tracklet slice handed to [`link_tracklets`].
    pub members: Vec<usize>,
    pub hypothesis: Hypothesis,
    /// State at the reference epoch, averaged over the members.
    pub state: State,
    /// Nights the members span, by integer JD.
    pub nights: usize,
    /// Spread of the member states about their mean position, au. Lower is a
    /// better fit, so it picks between hypotheses that both cluster a track.
    pub rms_au: f64,
    /// How well a fitted orbit reproduces the members' positions, arcseconds.
    /// `None` when there were too few to constrain one.
    pub residual_arcsec: Option<f64>,
}

/// Bounds the search and how tightly propagated states must agree.
#[derive(Debug, Clone)]
pub struct LinkConfig {
    pub hypotheses: Vec<Hypothesis>,
    /// Epoch the states are compared at; the middle of the arc is the safest.
    pub reference_jd: f64,
    /// Position agreement required to cluster, au.
    pub position_tol_au: f64,
    /// Velocity agreement required to cluster, au/day.
    pub velocity_tol_au_per_day: f64,
    /// Tracks must draw on at least this many distinct nights.
    pub min_nights: usize,
    /// Largest sky residual a fitted orbit may leave, arcseconds. Candidates
    /// that no orbit explains are rejected rather than ranked.
    pub max_residual_arcsec: f64,
    /// Where the astrometry was taken from. An Earth radius is several
    /// arcseconds at these distances, so the fit is not site-independent.
    pub site: Site,
    /// Which states are clustered and which orbits their fits may reach.
    pub conics: Conics,
}

/// Largest radial velocity a bound object can have at `r_au`, au/day.
fn escape_speed(r_au: f64) -> f64 {
    (2.0 * MU / r_au).sqrt()
}

/// `state` slowed to just under escape speed, to seed a bound fit.
pub fn bound_seed(state: &State) -> State {
    let limit = 0.98 * escape_speed(norm(&state.pos));
    let scale = (limit / norm(&state.vel)).min(1.0);
    State {
        pos: state.pos,
        vel: state.vel.map(|v| v * scale),
    }
}

/// Hypotheses over `distances` heliocentric distances from `first_au` to
/// `last_au`, spaced geometrically so the closer, faster-changing region is
/// sampled more finely.
///
/// Radial velocity carries the sampling: a wrong choice displaces a propagated
/// state by its error times the baseline, so the step is set from the
/// clustering tolerance and the longest baseline the search spans, while the
/// range covers everything up to escape speed.
fn hypothesis_grid(
    first_au: f64,
    last_au: f64,
    distances: u32,
    baseline_days: f64,
    tol_au: f64,
) -> Vec<Hypothesis> {
    radial_grid(
        first_au,
        last_au,
        distances,
        baseline_days,
        tol_au,
        |r_au| (None, 0.98 * escape_speed(r_au)),
    )
}

fn radial_grid(
    first_au: f64,
    last_au: f64,
    distances: u32,
    baseline_days: f64,
    tol_au: f64,
    band: impl Fn(f64) -> (Option<f64>, f64),
) -> Vec<Hypothesis> {
    let step = (tol_au / baseline_days).max(f64::MIN_POSITIVE);
    let ratio = (last_au / first_au).powf(1.0 / f64::from(distances.saturating_sub(1).max(1)));
    let mut out = Vec::new();
    for i in 0..distances {
        let r_au = first_au * ratio.powi(i as i32);
        let (above, limit) = band(r_au);
        let arms = (limit / step).floor() as i64;
        let inner = above.map_or(-1, |lo| (lo / step).floor() as i64);
        for k in (-arms..=arms).filter(|k| k.abs() > inner) {
            out.push(Hypothesis {
                r_au,
                rdot_au_per_day: step * k as f64,
            });
        }
    }
    out
}

/// Radial velocities past the bound grids, up to excess speed `vinf_au_per_day`.
pub fn unbound_hypotheses(vinf_au_per_day: f64) -> Vec<Hypothesis> {
    let band = |r_au: f64| {
        let escape = escape_speed(r_au);
        (Some(0.98 * escape), escape.hypot(vinf_au_per_day.max(0.0)))
    };
    let mut out = radial_grid(1.1, 5.6, 18, 7.0, 0.002, band);
    out.extend(radial_grid(1.5, 9.5, 29, 7.0, 0.002, band));
    out
}

/// A grid over the main belt and beyond, matching the span heliolinx searches.
pub fn main_belt_hypotheses() -> Vec<Hypothesis> {
    hypothesis_grid(1.5, 9.5, 29, 7.0, 0.002)
}

/// A grid over the near-Earth region.
///
/// Overlaps the belt grid deliberately: an object's distance is unknown, and
/// the two populations are separated by orbit rather than by where they happen
/// to be when detected.
pub fn neo_hypotheses() -> Vec<Hypothesis> {
    hypothesis_grid(1.1, 5.6, 18, 7.0, 0.002)
}

/// Both populations, which is what a survey-wide search needs.
pub fn default_hypotheses() -> Vec<Hypothesis> {
    let mut out = neo_hypotheses();
    out.extend(main_belt_hypotheses());
    out
}

impl Default for LinkConfig {
    fn default() -> Self {
        Self {
            hypotheses: default_hypotheses(),
            reference_jd: 0.0,
            position_tol_au: 0.002,
            velocity_tol_au_per_day: 0.0004,
            min_nights: 2,
            max_residual_arcsec: 2.0,
            site: ZTF,
            conics: Conics::Bound,
        }
    }
}

impl LinkConfig {
    /// Search `conics`, adding the unbound hypotheses when they are unbound.
    pub fn with_conics(mut self, conics: Conics) -> Self {
        if let Conics::Unbound {
            vinf_au_per_day, ..
        } = conics
        {
            self.hypotheses.extend(unbound_hypotheses(vinf_au_per_day));
        }
        self.conics = conics;
        self
    }
}

/// Equatorial degrees to an ecliptic unit vector.
pub(crate) fn unit_vector(ra_deg: f64, dec_deg: f64) -> [f64; 3] {
    let (ra, dec) = (ra_deg.to_radians(), dec_deg.to_radians());
    let (x, y, z) = (dec.cos() * ra.cos(), dec.cos() * ra.sin(), dec.sin());
    let (s, c) = OBLIQUITY_DEG.to_radians().sin_cos();
    [x, c * y + s * z, -s * y + c * z]
}

/// Right ascension and declination, degrees, for an ecliptic vector.
pub fn radec_from_ecliptic(v: &[f64; 3]) -> (f64, f64) {
    let (s, c) = OBLIQUITY_DEG.to_radians().sin_cos();
    let eq = [v[0], c * v[1] - s * v[2], s * v[1] + c * v[2]];
    let r = (eq[0] * eq[0] + eq[1] * eq[1] + eq[2] * eq[2]).sqrt();
    (
        eq[1].atan2(eq[0]).to_degrees().rem_euclid(360.0),
        (eq[2] / r).asin().to_degrees(),
    )
}

/// Rate of change of the line of sight, per day, from the on-sky rates.
fn unit_vector_rate(t: &Tracklet) -> [f64; 3] {
    // Differencing the unit vector keeps one definition of the projection.
    let step = 0.01;
    let a = unit_vector(
        t.ra_ref - t.ra_rate_deg_per_day * step / 2.0 / t.dec_ref.to_radians().cos().max(1e-6),
        t.dec_ref - t.dec_rate_deg_per_day * step / 2.0,
    );
    let b = unit_vector(
        t.ra_ref + t.ra_rate_deg_per_day * step / 2.0 / t.dec_ref.to_radians().cos().max(1e-6),
        t.dec_ref + t.dec_rate_deg_per_day * step / 2.0,
    );
    [
        (b[0] - a[0]) / step,
        (b[1] - a[1]) / step,
        (b[2] - a[2]) / step,
    ]
}

fn cross(a: &[f64; 3], b: &[f64; 3]) -> [f64; 3] {
    [
        a[1] * b[2] - a[2] * b[1],
        a[2] * b[0] - a[0] * b[2],
        a[0] * b[1] - a[1] * b[0],
    ]
}

/// Heliocentric velocity of a [`viewpoint`], au/day, by central difference.
fn viewpoint_velocity(jd: f64, site: Option<&Site>) -> [f64; 3] {
    let a = viewpoint(jd - EARTH_DERIV_STEP, site);
    let b = viewpoint(jd + EARTH_DERIV_STEP, site);
    let d = 2.0 * EARTH_DERIV_STEP;
    [(b[0] - a[0]) / d, (b[1] - a[1]) / d, (b[2] - a[2]) / d]
}

struct Sight {
    rho: [f64; 3],
    rho_dot: [f64; 3],
    observer: [f64; 3],
    observer_vel: [f64; 3],
}

impl Sight {
    fn of(t: &Tracklet) -> Self {
        Sight {
            rho: unit_vector(t.ra_ref, t.dec_ref),
            rho_dot: unit_vector_rate(t),
            observer: viewpoint(t.jd_ref, t.site.as_ref()),
            observer_vel: viewpoint_velocity(t.jd_ref, t.site.as_ref()),
        }
    }

    /// The heliocentric state at distance `r_au` and radial velocity
    /// `rdot_au_per_day`.
    ///
    /// The distance along the line of sight follows from placing the object on
    /// a sphere of radius `r_au`; the range rate then follows from requiring the
    /// heliocentric radial velocity.
    fn state(&self, r_au: f64, rdot_au_per_day: f64) -> Option<State> {
        let (rho, rho_dot, e_pos, e_vel) =
            (&self.rho, &self.rho_dot, &self.observer, &self.observer_vel);
        // |E + d rho| = r, taking the root in front of the observer.
        let b = dot(e_pos, rho);
        let c = dot(e_pos, e_pos) - r_au * r_au;
        let disc = b * b - c;
        if disc < 0.0 {
            return None;
        }
        let d = -b + disc.sqrt();
        if d <= 0.0 {
            return None;
        }

        let pos = [
            e_pos[0] + d * rho[0],
            e_pos[1] + d * rho[1],
            e_pos[2] + d * rho[2],
        ];
        let denom = dot(&pos, rho);
        if denom.abs() < 1e-9 {
            return None;
        }
        let d_dot = (r_au * rdot_au_per_day - dot(&pos, e_vel) - d * dot(&pos, rho_dot)) / denom;
        let vel = [
            e_vel[0] + d_dot * rho[0] + d * rho_dot[0],
            e_vel[1] + d_dot * rho[1] + d * rho_dot[1],
            e_vel[2] + d_dot * rho[2] + d * rho_dot[2],
        ];
        Some(State { pos, vel })
    }

    /// The state under `h`, which holds at the reference epoch `dt` days away.
    /// L^2 is solved by secant: plain iteration oscillates for nearby objects.
    fn state_under(&self, h: &Hypothesis, dt: f64) -> Option<State> {
        let (r0, rdot0) = (h.r_au, h.rdot_au_per_day);
        let at = |l2: f64| {
            let accel = (l2 / r0 - MU) / (r0 * r0);
            let jerk = (2.0 * MU - 3.0 * l2 / r0) / r0.powi(3) * rdot0;
            let r = r0 + dt * (rdot0 + dt * (accel / 2.0 + dt * jerk / 6.0));
            if r <= 0.0 {
                return None;
            }
            self.state(r, rdot0 + dt * (accel + dt * jerk / 2.0))
        };
        let excess = |l2: f64, s: &State| {
            let h_vec = cross(&s.pos, &s.vel);
            dot(&h_vec, &h_vec) - l2
        };
        if dt == 0.0 {
            return at(0.0);
        }
        let (mut x0, s0) = (0.0, at(0.0)?);
        let mut f0 = excess(x0, &s0);
        let mut x1 = f0;
        let Some(mut s1) = at(x1) else {
            return Some(s0);
        };
        for _ in 0..4 {
            let f1 = excess(x1, &s1);
            if f1 == f0 || f1.abs() <= 1e-9 * x1 {
                break;
            }
            let x2 = (x1 - f1 * (x1 - x0) / (f1 - f0)).max(0.0);
            let Some(s2) = at(x2) else {
                break;
            };
            (x0, f0, x1, s1) = (x1, f1, x2, s2);
        }
        Some(s1)
    }
}

/// The heliocentric state a tracklet implies under `h` at its own epoch.
pub fn state_from_tracklet(t: &Tracklet, h: &Hypothesis) -> Option<State> {
    Sight::of(t).state(h.r_au, h.rdot_au_per_day)
}

/// Osculating elements for a state on any conic, or `None` when it is degenerate.
pub fn state_to_elements(state: &State, epoch_jd: f64) -> Option<OrbitalElements> {
    let r = norm(&state.pos);
    let v2 = dot(&state.vel, &state.vel);
    if r <= 0.0 {
        return None;
    }
    let energy = v2 / 2.0 - MU / r;

    let h_vec = cross(&state.pos, &state.vel);
    let h_norm = norm(&h_vec);
    if h_norm <= 0.0 {
        return None;
    }

    let rv = dot(&state.pos, &state.vel);
    let e_vec = [
        (v2 - MU / r) * state.pos[0] / MU - rv * state.vel[0] / MU,
        (v2 - MU / r) * state.pos[1] / MU - rv * state.vel[1] / MU,
        (v2 - MU / r) * state.pos[2] / MU - rv * state.vel[2] / MU,
    ];
    let e = norm(&e_vec);
    if !e.is_finite() {
        return None;
    }

    let incl = (h_vec[2] / h_norm).clamp(-1.0, 1.0).acos();
    let n_vec = [-h_vec[1], h_vec[0], 0.0];
    let n_norm = norm(&n_vec);
    let equatorial = n_norm < 1e-12;

    // A circular orbit has no perihelion, and the angles measured from it
    // divide by e. The trial orbits THOR searches with are circular by
    // construction and often come out at exactly e = 0, which left every
    // position propagated from them NaN. Put perihelion on the node line, or
    // on the origin of longitude when the node is undefined too, and measure
    // the anomaly from there.
    if e < CIRCULAR_ECCENTRICITY {
        let a = -MU / (2.0 * energy);
        let two_pi = 2.0 * std::f64::consts::PI;
        let (node, nu) = if equatorial {
            // Retrograde, the rotation into the ecliptic mirrors y.
            let y = state.pos[1] * h_vec[2].signum();
            (0.0, y.atan2(state.pos[0]))
        } else {
            let mut u = (dot(&n_vec, &state.pos) / (n_norm * r))
                .clamp(-1.0, 1.0)
                .acos();
            if state.pos[2] < 0.0 {
                u = two_pi - u;
            }
            (n_vec[1].atan2(n_vec[0]), u)
        };
        return Some(OrbitalElements::elliptical(
            epoch_jd,
            a,
            0.0,
            incl.to_degrees(),
            node.to_degrees().rem_euclid(360.0),
            0.0,
            nu.to_degrees().rem_euclid(360.0),
        ));
    }

    // At zero inclination the node is undefined; put it at the origin of longitude.
    let (node, peri) = if equatorial {
        (0.0, e_vec[1].atan2(e_vec[0]))
    } else {
        let node = n_vec[1].atan2(n_vec[0]);
        let mut peri = (dot(&n_vec, &e_vec) / (n_norm * e)).clamp(-1.0, 1.0).acos();
        if e_vec[2] < 0.0 {
            peri = 2.0 * std::f64::consts::PI - peri;
        }
        (node, peri)
    };

    let mut nu = (dot(&e_vec, &state.pos) / (e * r)).clamp(-1.0, 1.0).acos();
    if rv < 0.0 {
        nu = 2.0 * std::f64::consts::PI - nu;
    }

    if e < 1.0 - PARABOLIC_TOLERANCE {
        let a = -MU / (2.0 * energy);
        // True to eccentric to mean anomaly.
        let ecc_anom =
            2.0 * ((1.0 - e).sqrt() * (nu / 2.0).sin()).atan2((1.0 + e).sqrt() * (nu / 2.0).cos());
        let mean_anom = ecc_anom - e * ecc_anom.sin();
        return Some(OrbitalElements::elliptical(
            epoch_jd,
            a,
            e,
            incl.to_degrees(),
            node.to_degrees().rem_euclid(360.0),
            peri.to_degrees().rem_euclid(360.0),
            mean_anom.to_degrees().rem_euclid(360.0),
        ));
    }

    let q = h_norm * h_norm / (MU * (1.0 + e));
    let k = MU.sqrt();
    let half = (nu / 2.0).tan();
    let (a, mean_anom, since_perihelion) = if e <= 1.0 + PARABOLIC_TOLERANCE {
        (
            f64::INFINITY,
            0.0,
            (2.0 * q.powi(3)).sqrt() * (half + half.powi(3) / 3.0) / k,
        )
    } else {
        let a = -MU / (2.0 * energy);
        let hyp_anom = 2.0 * (((e - 1.0) / (e + 1.0)).sqrt() * half).atanh();
        let mean_anom = e * hyp_anom.sinh() - hyp_anom;
        (a, mean_anom, mean_anom * (-a).powf(1.5) / k)
    };
    if !since_perihelion.is_finite() {
        return None;
    }
    Some(OrbitalElements {
        epoch_jd,
        a,
        e,
        incl: incl.to_degrees(),
        node: node.to_degrees().rem_euclid(360.0),
        peri: peri.to_degrees().rem_euclid(360.0),
        mean_anomaly: mean_anom.to_degrees(),
        q,
        tp: epoch_jd - since_perihelion,
    })
}

/// Stumpff's c2 and c3.
fn stumpff(z: f64) -> (f64, f64) {
    if z.abs() < 0.1 {
        // The closed forms cancel near zero.
        let (mut c2, mut c3, mut t2, mut t3) = (0.0, 0.0, 0.5, 1.0 / 6.0);
        for k in 0..7 {
            c2 += t2;
            c3 += t3;
            let k = f64::from(k);
            t2 *= -z / ((2.0 * k + 3.0) * (2.0 * k + 4.0));
            t3 *= -z / ((2.0 * k + 4.0) * (2.0 * k + 5.0));
        }
        (c2, c3)
    } else if z > 0.0 {
        let s = z.sqrt();
        ((1.0 - s.cos()) / z, (s - s.sin()) / (z * s))
    } else {
        let s = (-z).sqrt();
        ((s.cosh() - 1.0) / -z, (s.sinh() - s) / (-z * s))
    }
}

/// Two-body state `dt` days on, by universal variables.
fn kepler(state: &State, dt: f64) -> Option<State> {
    let (r0v, v0v) = (&state.pos, &state.vel);
    let r0 = norm(r0v);
    if r0.is_nan() || r0 <= 0.0 {
        return None;
    }
    let k = MU.sqrt();
    let sigma = dot(r0v, v0v) / k;
    let alpha = 2.0 / r0 - dot(v0v, v0v) / MU;
    let target = k * dt;
    let (mut lo, mut hi) = if dt >= 0.0 {
        (0.0, f64::INFINITY)
    } else {
        (f64::NEG_INFINITY, 0.0)
    };
    let mut chi = target / r0;
    let mut converged = dt == 0.0;
    for _ in 0..UNIVERSAL_MAX_ITER {
        if converged {
            break;
        }
        let z = alpha * chi * chi;
        let (c2, c3) = stumpff(z);
        let f = sigma * chi * chi * c2 + (1.0 - alpha * r0) * chi.powi(3) * c3 + r0 * chi - target;
        if f == 0.0 {
            converged = true;
            break;
        }
        // Overflow only happens beyond the root.
        if !f.is_finite() {
            if dt >= 0.0 {
                hi = chi;
            } else {
                lo = chi;
            }
        } else if f < 0.0 {
            lo = chi;
        } else {
            hi = chi;
        }
        let slope = chi * chi * c2 + sigma * chi * (1.0 - z * c3) + r0 * (1.0 - z * c2);
        let mut next = chi - f / slope;
        if !(next > lo && next < hi) {
            if !(lo.is_finite() && hi.is_finite()) {
                return None;
            }
            next = 0.5 * (lo + hi);
        }
        converged = (next - chi).abs() <= UNIVERSAL_TOLERANCE * (1.0 + chi.abs());
        chi = next;
    }
    if !converged {
        return None;
    }

    let z = alpha * chi * chi;
    let (c2, c3) = stumpff(z);
    let f = 1.0 - chi * chi * c2 / r0;
    let g = dt - chi.powi(3) * c3 / k;
    let pos = [
        f * r0v[0] + g * v0v[0],
        f * r0v[1] + g * v0v[1],
        f * r0v[2] + g * v0v[2],
    ];
    let r = norm(&pos);
    let f_dot = k * chi * (z * c3 - 1.0) / (r * r0);
    let g_dot = 1.0 - chi * chi * c2 / r;
    let vel = [
        f_dot * r0v[0] + g_dot * v0v[0],
        f_dot * r0v[1] + g_dot * v0v[1],
        f_dot * r0v[2] + g_dot * v0v[2],
    ];
    // A state the conic cannot place is no orbit, not one at NaN.
    pos.iter()
        .chain(&vel)
        .all(|c| c.is_finite())
        .then_some(State { pos, vel })
}

/// Propagate a state to `jd` on its own two-body orbit.
pub fn propagate(state: &State, epoch_jd: f64, jd: f64) -> Option<State> {
    kepler(state, jd - epoch_jd)
}

/// Position alone, for callers that discard the velocity.
pub fn propagate_position(state: &State, epoch_jd: f64, jd: f64) -> Option<[f64; 3]> {
    kepler(state, jd - epoch_jd).map(|s| s.pos)
}

const MAX_NIGHT_MAG_SPREAD: f64 = 3.0;

/// MPC offsets taking a band to V, so nights observed in different bands compare.
pub fn v_offset(band: Option<char>) -> f64 {
    match band {
        Some('g') => -0.35,
        Some('r') => 0.14,
        Some('i') => 0.32,
        Some('z') => 0.26,
        Some('y') => 0.32,
        Some('G') => 0.28,
        Some('R') => 0.4,
        Some('w') => -0.13,
        Some('o') => 0.33,
        Some('c') => -0.05,
        _ => 0.0,
    }
}

pub fn magnitude_term(state: &State, epoch_jd: f64, jd: f64) -> Option<f64> {
    let p = propagate_position(state, epoch_jd, jd)?;
    let e = earth_position_utc(jd);
    let to_object = [p[0] - e[0], p[1] - e[1], p[2] - e[2]];
    let (r, delta) = (norm(&p), norm(&to_object));
    let phase_deg = (dot(&p, &to_object) / (r * delta))
        .clamp(-1.0, 1.0)
        .acos()
        .to_degrees()
        .min(150.0);
    Some(5.0 * (r * delta).log10() + hg12(phase_deg, DEFAULT_G12))
}

pub fn night_magnitude_spread(
    state: &State,
    epoch_jd: f64,
    detections: &[&Detection],
) -> Option<f64> {
    let mut by_night: BTreeMap<i64, Vec<f64>> = BTreeMap::new();
    for d in detections {
        let (Some(mag), Some(term)) = (d.mag, magnitude_term(state, epoch_jd, d.jd)) else {
            continue;
        };
        by_night
            .entry(d.night())
            .or_default()
            .push(mag + v_offset(d.band) - term);
    }
    let medians: Vec<f64> = by_night
        .into_values()
        .map(|mut v| {
            v.sort_by(f64::total_cmp);
            let n = v.len();
            (v[(n - 1) / 2] + v[n / 2]) / 2.0
        })
        .collect();
    let lo = medians.iter().copied().reduce(f64::min)?;
    let hi = medians.iter().copied().reduce(f64::max)?;
    (medians.len() > 1).then_some(hi - lo)
}

fn photometry_agrees(
    track: &Track,
    tracklets: &[Tracklet],
    by_id: &HashMap<i64, &Detection>,
    cfg: &LinkConfig,
) -> bool {
    let detections: Vec<&Detection> = track
        .members
        .iter()
        .flat_map(|&m| {
            tracklets[m]
                .ids
                .iter()
                .filter_map(|id| by_id.get(id).copied())
        })
        .collect();
    night_magnitude_spread(&track.state, cfg.reference_jd, &detections)
        .is_none_or(|spread| spread <= MAX_NIGHT_MAG_SPREAD)
}

/// Where `state` appears on the sky from `site` at each of `jds`, degrees.
///
/// `None` if the orbit cannot be propagated to one of them, since a test orbit
/// with a gap in its track cannot anchor a co-moving frame.
pub fn sky_track(
    state: &State,
    epoch_jd: f64,
    jds: &[f64],
    site: Option<&Site>,
) -> Option<(Vec<f64>, Vec<f64>)> {
    let mut ras = Vec::with_capacity(jds.len());
    let mut decs = Vec::with_capacity(jds.len());
    for &jd in jds {
        let p = propagate_position(state, epoch_jd, jd)?;
        let e = viewpoint(jd, site);
        let (ra, dec) = radec_from_ecliptic(&[p[0] - e[0], p[1] - e[1], p[2] - e[2]]);
        ras.push(ra);
        decs.push(dec);
    }
    Some((ras, decs))
}

/// Trial orbits through `(ra_deg, dec_deg)` at `epoch_jd`, one per heliocentric
/// distance, each given the circular speed there.
///
/// A tracklet-less search needs whole orbits rather than the distance and
/// radial velocity a tracklet's rate supplies, so the direction is taken from
/// where the field is and the speed from what a bound orbit at that distance
/// must have. Nearby real orbits drift slowly in the frame co-moving with one
/// of these, which is what makes their detections cluster.
pub fn test_orbits(
    ra_deg: f64,
    dec_deg: f64,
    epoch_jd: f64,
    distances_au: &[f64],
) -> Vec<(State, f64)> {
    let look = unit_vector(ra_deg, dec_deg);
    let earth = earth_position_utc(epoch_jd);
    let mut out = Vec::new();

    for &r_au in distances_au {
        // Distance along the line of sight that puts the object at r_au from
        // the Sun: solves |earth + d*look| = r_au.
        let b = dot(&earth, &look);
        let c = dot(&earth, &earth) - r_au * r_au;
        let disc = b * b - c;
        if disc < 0.0 {
            continue;
        }
        let d = -b + disc.sqrt();
        if d <= 0.0 {
            continue;
        }
        let pos = [
            earth[0] + d * look[0],
            earth[1] + d * look[1],
            earth[2] + d * look[2],
        ];

        // Circular speed, perpendicular to the radius and in the orbit plane
        // closest to the ecliptic, which is where most of the population sits.
        let speed = (MU / r_au).sqrt();
        let up = [0.0, 0.0, 1.0];
        let tangent = cross(&up, &pos);
        let n = norm(&tangent);
        if n < 1e-12 {
            continue;
        }
        let vel = [
            speed * tangent[0] / n,
            speed * tangent[1] / n,
            speed * tangent[2] / n,
        ];
        out.push((State { pos, vel }, r_au));
    }
    out
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct SkyResolution {
    pub rate_step_deg_per_day: f64,
    pub max_rate_deg_per_day: f64,
    pub curvature_deg_per_day2: f64,
}

const UNBOUND_TRIAL_AU: (f64, f64) = (2.5, 6.0);

fn cell_centers(lo: f64, hi: f64, step: f64) -> impl Iterator<Item = f64> {
    let n = ((hi - lo) / step).ceil().max(1.0) as usize;
    (0..n).map(move |k| lo + (k as f64 + 0.5) * (hi - lo) / n as f64)
}

/// Unbound trial orbits through `(ra_deg, dec_deg)`, spaced as finely as `res` resolves.
pub fn unbound_test_orbits(
    ra_deg: f64,
    dec_deg: f64,
    epoch_jd: f64,
    vinf_au_per_day: f64,
    res: &SkyResolution,
) -> Vec<State> {
    let look = unit_vector(ra_deg, dec_deg);
    let east = cross(&unit_vector(0.0, 90.0), &look);
    let n = norm(&east);
    if n < 1e-9 {
        return Vec::new();
    }
    let east = [east[0] / n, east[1] / n, east[2] / n];
    let north = cross(&look, &east);
    let earth = earth_position_utc(epoch_jd);
    let earth_vel = viewpoint_velocity(epoch_jd, None);
    let along = dot(&earth, &look);
    let range = |r_au: f64| -along + (along * along - dot(&earth, &earth) + r_au * r_au).sqrt();
    let (near, far) = (range(UNBOUND_TRIAL_AU.0), range(UNBOUND_TRIAL_AU.1));
    if !(near > 0.0 && far > near) {
        return Vec::new();
    }

    let step = res.rate_step_deg_per_day.to_radians();
    let max_rate = res.max_rate_deg_per_day.to_radians();
    let curvature = res.curvature_deg_per_day2.to_radians();
    if !(step > 0.0 && curvature > 0.0) {
        return Vec::new();
    }
    let reflex = MU * (dot(&earth, &earth) - along * along).max(0.0).sqrt() / norm(&earth).powi(3);
    let inverse: Vec<f64> = cell_centers(1.0 / far, 1.0 / near, 4.0 * curvature / reflex).collect();
    let across_earth = {
        let a = dot(&earth_vel, &look);
        [
            earth_vel[0] - a * look[0],
            earth_vel[1] - a * look[1],
            earth_vel[2] - a * look[2],
        ]
    };

    let reach = (max_rate / step).floor() as i64;
    let mut out = Vec::new();
    for i in -reach..=reach {
        for j in -reach..=reach {
            let (rate_e, rate_n) = (i as f64 * step, j as f64 * step);
            let rate = rate_e.hypot(rate_n);
            if rate > max_rate {
                continue;
            }
            let range_rate_step = 2.0 * curvature / rate.max(step / 2.0);
            for &x in &inverse {
                let d = 1.0 / x;
                let pos = [
                    earth[0] + d * look[0],
                    earth[1] + d * look[1],
                    earth[2] + d * look[2],
                ];
                let across = [
                    across_earth[0] + d * (rate_e * east[0] + rate_n * north[0]),
                    across_earth[1] + d * (rate_e * east[1] + rate_n * north[1]),
                    across_earth[2] + d * (rate_e * east[2] + rate_n * north[2]),
                ];
                let across2 = dot(&across, &across);
                let escape2 = 2.0 * MU / norm(&pos);
                let limit2 = escape2 + vinf_au_per_day * vinf_au_per_day;
                if across2 >= limit2 {
                    continue;
                }
                let (lo, hi) = (
                    (escape2 - across2).max(0.0).sqrt(),
                    (limit2 - across2).sqrt(),
                );
                let bands: &[(f64, f64)] = if lo > 0.0 {
                    &[(-hi, -lo), (lo, hi)]
                } else {
                    &[(-hi, hi)]
                };
                for &(a, b) in bands {
                    for v in cell_centers(a, b, range_rate_step * d) {
                        let vel = [
                            across[0] + v * look[0],
                            across[1] + v * look[1],
                            across[2] + v * look[2],
                        ];
                        out.push(State { pos, vel });
                    }
                }
            }
        }
    }
    out
}

/// Bucket key placing a state in a grid cell of side `tol`.
fn cell(pos: &[f64; 3], tol: f64) -> (i64, i64, i64) {
    (
        (pos[0] / tol).floor() as i64,
        (pos[1] / tol).floor() as i64,
        (pos[2] / tol).floor() as i64,
    )
}

/// Whether two propagated states agree closely enough to belong to one object.
fn agree(a: &State, b: &State, cfg: &LinkConfig) -> bool {
    let dp = [
        b.pos[0] - a.pos[0],
        b.pos[1] - a.pos[1],
        b.pos[2] - a.pos[2],
    ];
    let dv = [
        b.vel[0] - a.vel[0],
        b.vel[1] - a.vel[1],
        b.vel[2] - a.vel[2],
    ];
    norm(&dp) <= cfg.position_tol_au && norm(&dv) <= cfg.velocity_tol_au_per_day
}

/// Every state reachable from `seed` through chains of agreeing states.
///
/// Grown transitively rather than taken from the seed alone: an object observed
/// over many nights spreads its propagated states further than one tolerance
/// width, and collecting only the seed's own neighbours splits it into pieces.
/// `used` members are skipped, so a group is never stolen from a kept track.
fn connected_group(
    seed: usize,
    states: &[(usize, State)],
    grid: &HashMap<(i64, i64, i64), Vec<usize>>,
    used: &[bool],
    cfg: &LinkConfig,
) -> Vec<usize> {
    let mut group = vec![seed];
    let mut seen = std::collections::HashSet::from([seed]);
    let mut queue = vec![seed];

    while let Some(current) = queue.pop() {
        let base = cell(&states[current].1.pos, cfg.position_tol_au);
        for dx in -1..=1 {
            for dy in -1..=1 {
                for dz in -1..=1 {
                    let Some(bucket) = grid.get(&(base.0 + dx, base.1 + dy, base.2 + dz)) else {
                        continue;
                    };
                    for &m in bucket {
                        if used[m] || seen.contains(&m) {
                            continue;
                        }
                        if agree(&states[current].1, &states[m].1, cfg) {
                            seen.insert(m);
                            group.push(m);
                            queue.push(m);
                        }
                    }
                }
            }
        }
    }
    group
}

/// Tracks this one hypothesis produces.
///
/// Each hypothesis is independent -- it propagates every tracklet under its own
/// assumption and clusters the result -- so the sweep parallelises over them.
fn tracks_for_hypothesis(
    tracklets: &[Tracklet],
    sights: &[Sight],
    hypothesis: &Hypothesis,
    cfg: &LinkConfig,
) -> Vec<Track> {
    let mut tracks: Vec<Track> = Vec::new();
    // Propagated state per tracklet under this hypothesis.
    let mut states: Vec<(usize, State)> = Vec::new();
    for (i, (t, sight)) in tracklets.iter().zip(sights).enumerate() {
        let Some(s) = sight.state_under(hypothesis, t.jd_ref - cfg.reference_jd) else {
            continue;
        };
        if !cfg.conics.admits(&s) {
            continue;
        }
        if let Some(p) = propagate(&s, t.jd_ref, cfg.reference_jd) {
            states.push((i, p));
        }
    }
    // Nothing can cluster with fewer than two states.
    if states.len() < 2 {
        return tracks;
    }

    // Grid on position so only nearby states are compared.
    let mut grid: HashMap<(i64, i64, i64), Vec<usize>> = HashMap::new();
    for (k, (_, s)) in states.iter().enumerate() {
        grid.entry(cell(&s.pos, cfg.position_tol_au))
            .or_default()
            .push(k);
    }

    // Marks a state's component as walked. Components are equivalence
    // classes, so re-seeding from another member only rediscovers the same
    // one; without this a rejected component is re-walked once per member.
    let mut used = vec![false; states.len()];
    for k in 0..states.len() {
        if used[k] {
            continue;
        }
        let group = connected_group(k, &states, &grid, &used, cfg);
        for &g in &group {
            used[g] = true;
        }
        if group.len() < 2 {
            continue;
        }

        let members: Vec<usize> = group.iter().map(|&g| states[g].0).collect();
        let nights = nights_of(&members, tracklets).len();
        if nights < cfg.min_nights {
            continue;
        }

        let n = group.len() as f64;
        let mut pos = [0.0; 3];
        let mut vel = [0.0; 3];
        for &g in &group {
            let (_, ref s) = states[g];
            for c in 0..3 {
                pos[c] += s.pos[c] / n;
                vel[c] += s.vel[c] / n;
            }
        }
        let mut sq = 0.0;
        for &g in &group {
            let (_, ref s) = states[g];
            sq += (s.pos[0] - pos[0]).powi(2)
                + (s.pos[1] - pos[1]).powi(2)
                + (s.pos[2] - pos[2]).powi(2);
        }
        tracks.push(Track {
            members,
            hypothesis: *hypothesis,
            state: State { pos, vel },
            nights,
            rms_au: (sq / n).sqrt(),
            residual_arcsec: None,
        });
    }

    tracks
}

/// The positions a candidate's orbit is fitted to.
fn observations_of(
    track: &Track,
    tracklets: &[Tracklet],
    by_id: &HashMap<i64, &Detection>,
    site: &Site,
) -> Vec<Observation> {
    // Every detection of every member. A tracklet's midpoint alone leaves a
    // two-tracklet track fitting six parameters to four residuals, which no
    // amount of iteration can determine, and the residual it reports is then
    // the underdetermination rather than the quality of the link.
    let observations: Vec<Observation> = track
        .members
        .iter()
        .flat_map(|&m| tracklets[m].ids.iter().filter_map(|id| by_id.get(id)))
        .map(|d| Observation {
            jd: d.jd,
            ra: d.ra,
            dec: d.dec,
            site: d.site.unwrap_or(*site),
        })
        .collect();
    // A tracklet built without its detections to hand still carries a midpoint.
    if observations.len() >= track.members.len() {
        observations
    } else {
        track
            .members
            .iter()
            .map(|&m| Observation {
                jd: tracklets[m].jd_ref,
                ra: tracklets[m].ra_ref,
                dec: tracklets[m].dec_ref,
                site: tracklets[m]
                    .ids
                    .iter()
                    .find_map(|id| by_id.get(id).and_then(|d| d.site))
                    .unwrap_or(*site),
            })
            .collect()
    }
}

/// Score a candidate by how well one orbit reproduces its members' positions.
///
/// A cluster in state space is only a claim that the tracklets agree under some
/// assumed distance; fitting the sky positions tests that claim against the
/// astrometry itself, which is what separates a real track from tracklets that
/// happen to land near each other.
fn score(track: &mut Track, observations: &[Observation], cfg: &LinkConfig, conics: Conics) {
    // A fit still far above the gate after a few iterations is not going to
    // pass it, and most candidates are like that.
    let give_up = GiveUp::for_gate(gate_arcsec(observations, cfg));
    track.residual_arcsec = match fit_orbit_with(
        observations,
        &track.state,
        cfg.reference_jd,
        SCREEN_ITERATIONS,
        Some(give_up),
        conics,
    ) {
        Some(fit) => {
            track.state = fit.state;
            Some(fit.rms_arcsec)
        }
        // Too few positions to refine six parameters, so take the state as it
        // stands rather than discarding a candidate for being short.
        None if conics.admits(&track.state) => {
            rms_arcsec(&track.state, cfg.reference_jd, observations)
        }
        None => None,
    };
}

/// The best-fitting copy of one set of tracklets whose orbit passes the gate,
/// run to convergence.
///
/// Copies of a set differ in the hypothesis that clustered them, and a short
/// arc's fit mostly keeps the distance it was seeded at: seeded far from the
/// truth it settles into a worse, often near-parabolic, orbit however long it
/// runs, and the tightest cluster is not reliably the nearest. So one copy per
/// assumed distance is screened -- the tightest, since the radial velocity
/// moves the fit far less -- and the best of those is converged, which makes
/// the residual reported, persisted, and ranked on across sets the orbit's
/// rather than one seed's. Only when none of them passes are the remaining
/// copies tried, first to pass winning, so no set is lost that a copy could
/// have passed. `None` when no copy passes.
fn best_passing(
    mut copies: Vec<Track>,
    tracklets: &[Tracklet],
    by_id: &HashMap<i64, &Detection>,
    cfg: &LinkConfig,
) -> Option<Track> {
    // Every copy has the same members, so the same positions to fit.
    let observations = observations_of(copies.first()?, tracklets, by_id, &cfg.site);
    let gate = gate_arcsec(&observations, cfg);
    // Stable, so equally tight copies keep their hypothesis order.
    copies.sort_by(|a, b| a.rms_au.total_cmp(&b.rms_au));
    let mut distances = std::collections::HashSet::new();
    let (first, rest): (Vec<Track>, Vec<Track>) = copies.into_iter().partition(|copy| {
        distances.insert((copy.hypothesis.r_au.to_bits(), is_bound(&copy.state)))
    });
    let bound_copies = |copies: &[Track]| -> Vec<Track> {
        copies
            .iter()
            .filter(|copy| is_bound(&copy.state))
            .cloned()
            .collect()
    };
    let fallback = match cfg.conics {
        Conics::Unbound { .. } => Some((bound_copies(&first), bound_copies(&rest))),
        Conics::Bound => None,
    };
    let (track, screened) = settle(first, rest, &observations, cfg, cfg.conics);
    let mut track = track.filter(|track| residual(track) <= gate)?;
    if let Some((first, rest)) = fallback.filter(|_| !is_bound(&track.state)) {
        // A search kept to ellipses screens these same bound copies.
        let slowed: Vec<Track> = screened
            .iter()
            .chain([&track.state])
            .filter(|state| !is_bound(state))
            .map(|state| Track {
                state: bound_seed(state),
                ..track.clone()
            })
            .collect();
        let (bound, _) = settle(
            first.into_iter().chain(slowed).collect(),
            rest,
            &observations,
            cfg,
            Conics::Bound,
        );
        track = choose_conic(track, bound, &observations, cfg)?;
    }
    photometry_agrees(&track, tracklets, by_id, cfg).then_some(track)
}

fn residual(track: &Track) -> f64 {
    track.residual_arcsec.unwrap_or(f64::INFINITY)
}

/// The copy of `first` that fits best under `conics`, or when it fails the gate
/// the first of `rest` to pass, converged if it passes; and the states `first`
/// screened to.
fn settle(
    first: Vec<Track>,
    rest: Vec<Track>,
    observations: &[Observation],
    cfg: &LinkConfig,
    conics: Conics,
) -> (Option<Track>, Vec<State>) {
    let gate = gate_arcsec(observations, cfg);
    let screened: Vec<Track> = first
        .into_iter()
        .map(|mut copy| {
            score(&mut copy, observations, cfg, conics);
            copy
        })
        .collect();
    let states = screened.iter().map(|copy| copy.state).collect();
    let best = screened
        .into_iter()
        .min_by(|a, b| residual(a).total_cmp(&residual(b)));
    let track = match best {
        Some(track) if residual(&track) <= gate => Some(track),
        best => rest
            .into_iter()
            .find_map(|mut copy| {
                score(&mut copy, observations, cfg, conics);
                (residual(&copy) <= gate).then_some(copy)
            })
            .or(best),
    };
    let track = track.map(|mut track| {
        if residual(&track) <= gate {
            converge(&mut track, observations, cfg, conics);
        }
        track
    });
    (track, states)
}

/// `track` if it is bound or [`keeps_unbound`] lets it stand against `bound`,
/// otherwise `bound` if it passes the gate.
fn choose_conic(
    track: Track,
    bound: Option<Track>,
    observations: &[Observation],
    cfg: &LinkConfig,
) -> Option<Track> {
    let against = bound.as_ref().map(|b| (residual(b), &b.state));
    if is_bound(&track.state) || keeps_unbound(cfg.conics, residual(&track), against) {
        return Some(track);
    }
    bound.filter(|b| residual(b) <= gate_arcsec(observations, cfg))
}

/// Run a track whose screening fit passed the gate on to convergence, so the
/// residual it reports is its orbit's rather than one truncated fit's.
fn converge(track: &mut Track, observations: &[Observation], cfg: &LinkConfig, conics: Conics) {
    // The weighted optimum can raise the plain residual past the gate.
    if let Some(fit) = converge_orbit(
        observations,
        &track.state,
        cfg.reference_jd,
        CONVERGE_ITERATIONS,
        conics,
    )
    .filter(|fit| fit.rms_arcsec <= gate_arcsec(observations, cfg))
    {
        track.state = fit.state;
        track.residual_arcsec = Some(fit.rms_arcsec);
    }
}

/// The residual gate for `observations`: the configured one, widened to three
/// sigma at any site whose astrometry is coarser, as its tracklets are.
fn gate_arcsec(observations: &[Observation], cfg: &LinkConfig) -> f64 {
    if observations.is_empty() {
        return cfg.max_residual_arcsec;
    }
    let sum: f64 = observations
        .iter()
        .map(|obs| {
            cfg.max_residual_arcsec
                .max(3.0 * obs.site.astrometric_sigma_arcsec)
                .powi(2)
        })
        .sum();
    (sum / observations.len() as f64).sqrt()
}

/// Every candidate the hypothesis sweep produces, grouped by set of tracklets.
///
/// One object clusters under every hypothesis near its true distance, so the
/// same set of tracklets arrives dozens to hundreds of times over, and fitting
/// every copy was most of the cost of linking. Grouping lets each distinct set
/// fit a few of its copies rather than all of them.
fn candidate_sets(tracklets: &[Tracklet], cfg: &LinkConfig) -> Vec<Vec<Track>> {
    // Collected in hypothesis order, so the result does not depend on thread
    // scheduling and deduplication stays reproducible.
    let sights: Vec<Sight> = tracklets.par_iter().map(Sight::of).collect();
    let candidates: Vec<Track> = cfg
        .hypotheses
        .par_iter()
        .flat_map(|hypothesis| tracks_for_hypothesis(tracklets, &sights, hypothesis, cfg))
        .collect();
    // A BTreeMap keeps the order, and so deduplication, reproducible.
    let mut sets: BTreeMap<Vec<usize>, Vec<Track>> = BTreeMap::new();
    for candidate in candidates {
        let mut key = candidate.members.clone();
        key.sort_unstable();
        sets.entry(key).or_default().push(candidate);
    }
    sets.into_values().collect()
}

/// A track's tracklet indices, ascending.
fn sorted_members(track: &Track) -> Vec<usize> {
    let mut members = track.members.clone();
    members.sort_unstable();
    members.dedup();
    members
}

/// The nights `members` draw on, by integer JD, ascending.
fn nights_of(members: &[usize], tracklets: &[Tracklet]) -> Vec<i64> {
    let mut nights: Vec<i64> = members.iter().map(|&m| tracklets[m].night()).collect();
    nights.sort_unstable();
    nights.dedup();
    nights
}

/// Whether ascending `small` is contained in ascending `big`.
fn is_subset(small: &[usize], big: &[usize]) -> bool {
    let mut rest = big.iter();
    small.iter().all(|x| rest.by_ref().any(|y| y == x))
}

/// Sets of tracklet indices, looked up by any member.
struct SetIndex {
    sets: Vec<Vec<usize>>,
    by_member: HashMap<usize, Vec<usize>>,
}

impl SetIndex {
    /// `sets` must each be ascending.
    fn new(sets: Vec<Vec<usize>>) -> Self {
        let mut by_member: HashMap<usize, Vec<usize>> = HashMap::new();
        for (i, set) in sets.iter().enumerate() {
            for &m in set {
                by_member.entry(m).or_default().push(i);
            }
        }
        SetIndex { sets, by_member }
    }

    /// Indices of the sets other than `skip` that contain all of `key`.
    fn containing<'a>(
        &'a self,
        key: &'a [usize],
        skip: Option<usize>,
    ) -> impl Iterator<Item = usize> + 'a {
        // The member shared by the fewest sets bounds the search.
        let rarest = key
            .iter()
            .filter_map(|m| self.by_member.get(m))
            .min_by_key(|sets| sets.len());
        let complete = key.iter().all(|m| self.by_member.contains_key(m));
        rarest
            .filter(|_| complete)
            .into_iter()
            .flatten()
            .copied()
            .filter(move |&i| Some(i) != skip && is_subset(key, &self.sets[i]))
    }

    /// Whether some set contains all of `key`.
    fn covers(&self, key: &[usize]) -> bool {
        self.containing(key, None).next().is_some()
    }
}

/// For each set, whether another, larger set contains it.
fn contained_sets(keys: &[Vec<usize>]) -> Vec<bool> {
    let index = SetIndex::new(keys.to_vec());
    keys.par_iter()
        .enumerate()
        .map(|(i, key)| {
            index
                .containing(key, Some(i))
                .any(|j| keys[j].len() > key.len())
        })
        .collect()
}

/// How far apart two disjoint fragments' orbits may place them at the
/// reference epoch and still be compared, degrees. A fragment's orbit is fitted
/// to a few nights, so it can mispredict the rest of the window by this much.
const MERGE_RADIUS_DEG: f64 = 2.0;
/// How different two disjoint fragments' on-sky rates at the reference epoch
/// may be, degrees/day.
const MERGE_RATE_DEG_PER_DAY: f64 = 0.1;
/// How far one fragment's orbit may miss the other's first tracklet for the
/// pair to be worth a joint fit, arcseconds. Two predictions are far cheaper
/// than a fit, and unrelated objects miss by degrees.
const MERGE_PREDICT_ARCSEC: f64 = 600.0;

/// Where a track's orbit places it at the reference epoch, and how fast it moves
/// there: RA, Dec, and the rates along each, degrees and degrees/day, the RA
/// rate on a great circle.
fn sky_motion(track: &Track, cfg: &LinkConfig) -> Option<[f64; 4]> {
    let at = |jd: f64| predict_radec(&track.state, cfg.reference_jd, jd, &cfg.site);
    let (ra, dec) = at(cfg.reference_jd)?;
    let (ra_a, dec_a) = at(cfg.reference_jd - 0.5)?;
    let (ra_b, dec_b) = at(cfg.reference_jd + 0.5)?;
    let dra = ((ra_b - ra_a + 540.0).rem_euclid(360.0) - 180.0) * dec.to_radians().cos();
    Some([ra, dec, dra, dec_b - dec_a])
}

/// The RA bin of `ra` in dec band `band`, and the band's bin count. Bands are
/// `size` degrees in dec.
///
/// A bin spans at least the RA that `size` on the sky can cover anywhere a
/// point in the band, or a neighbor within `size` of one, can be. Bins are
/// therefore sized for the dec farthest from the equator, `size` beyond the
/// band's poleward edge, and anything within `size` of a point lies in an
/// adjacent bin of its own or a neighboring band.
fn sky_cell(ra: f64, band: i64, size: f64) -> (i64, i64) {
    let poleward = (band as f64 * size)
        .abs()
        .max(((band + 1) as f64 * size).abs());
    let farthest = (poleward + size).min(90.0).to_radians();
    // Exact rather than the small-angle `size / cos(dec)`, which falls short
    // near the poles: haversine bounds the RA difference by this.
    let half = (size / 2.0).to_radians().sin() / farthest.cos();
    let width = if half >= 1.0 {
        360.0
    } else {
        2.0 * half.asin().to_degrees()
    };
    let bins = ((360.0 / width).floor() as i64).max(1);
    (
        (ra.rem_euclid(360.0) / 360.0 * bins as f64).floor() as i64 % bins,
        bins,
    )
}

/// Whether `a`'s orbit passes near `b`'s earliest tracklet.
fn predicts(a: &Track, b_members: &[usize], tracklets: &[Tracklet], cfg: &LinkConfig) -> bool {
    let Some(t) = b_members
        .iter()
        .map(|&m| &tracklets[m])
        .min_by(|x, y| x.jd_ref.total_cmp(&y.jd_ref))
    else {
        return false;
    };
    predict_radec(&a.state, cfg.reference_jd, t.jd_ref, &cfg.site).is_some_and(|(ra, dec)| {
        angular_separation_deg(ra, dec, t.ra_ref, t.dec_ref) * 3600.0 <= MERGE_PREDICT_ARCSEC
    })
}

/// Pairs of tracks worth a joint fit: those sharing a tracklet, and disjoint
/// ones from different nights whose orbits agree on where the object is.
fn merge_candidates(
    tracks: &[Track],
    members: &[Vec<usize>],
    nights: &[Vec<i64>],
    tracklets: &[Tracklet],
    cfg: &LinkConfig,
) -> Vec<(usize, usize)> {
    let index = SetIndex::new(members.to_vec());
    let motion: Vec<Option<[f64; 4]>> = tracks.par_iter().map(|t| sky_motion(t, cfg)).collect();
    let mut grid: HashMap<(i64, i64), Vec<usize>> = HashMap::new();
    for (i, m) in motion.iter().enumerate() {
        if let Some([ra, dec, _, _]) = m {
            let band = (dec / MERGE_RADIUS_DEG).floor() as i64;
            grid.entry((band, sky_cell(*ra, band, MERGE_RADIUS_DEG).0))
                .or_default()
                .push(i);
        }
    }
    let mut pairs: Vec<(usize, usize)> = (0..tracks.len())
        .into_par_iter()
        .flat_map_iter(|i| {
            let mut found: Vec<(usize, usize)> = Vec::new();
            // Tracks sharing a tracklet: the same object found twice, overlapping.
            for &m in &members[i] {
                if let Some(others) = index.by_member.get(&m) {
                    found.extend(others.iter().filter(|&&j| j > i).map(|&j| (i, j)));
                }
            }
            // Disjoint pieces: close on the sky, moving alike, on other nights,
            // and one orbit landing near the other piece.
            let Some([ra, dec, ra_rate, dec_rate]) = motion[i] else {
                return found;
            };
            let band = (dec / MERGE_RADIUS_DEG).floor() as i64;
            for b in band - 1..=band + 1 {
                let (x, bins) = sky_cell(ra, b, MERGE_RADIUS_DEG);
                for dx in -1..=1 {
                    let Some(bucket) = grid.get(&(b, (x + dx).rem_euclid(bins))) else {
                        continue;
                    };
                    for &j in bucket {
                        let Some([ra_j, dec_j, ra_rate_j, dec_rate_j]) = motion[j] else {
                            continue;
                        };
                        if j > i
                            && angular_separation_deg(ra, dec, ra_j, dec_j) <= MERGE_RADIUS_DEG
                            && (ra_rate - ra_rate_j).hypot(dec_rate - dec_rate_j)
                                <= MERGE_RATE_DEG_PER_DAY
                            && disjoint(&nights[i], &nights[j])
                            && (predicts(&tracks[i], &members[j], tracklets, cfg)
                                || predicts(&tracks[j], &members[i], tracklets, cfg))
                        {
                            found.push((i, j));
                        }
                    }
                }
            }
            found
        })
        .collect();
    pairs.sort_unstable();
    pairs.dedup();
    pairs
}

/// Join tracks that are pieces of one object: tracks sharing tracklets, and
/// disjoint pieces whose union one orbit still fits within the residual gate.
///
/// A window long enough to link an object over many nights also splits it more
/// often, since each piece can cluster under a different hypothesis. A track
/// another one contains is absorbed; any other pair is joined only once its
/// union is fitted and passes the gate.
///
/// Rounds run until one joins nothing. A round joins each track to at most one
/// other, so a later round joins the pieces an earlier one assembled, and every
/// round that joins anything leaves fewer tracks, so the rounds end.
fn merge_fragments(
    mut tracks: Vec<Track>,
    tracklets: &[Tracklet],
    by_id: &HashMap<i64, &Detection>,
    cfg: &LinkConfig,
) -> Vec<Track> {
    // Pairs whose union failed the gate, by their members. A track no round
    // joins keeps its members, so its pairs would only be fitted again.
    let mut failed: std::collections::HashSet<(Vec<usize>, Vec<usize>)> =
        std::collections::HashSet::new();
    // Indices change between rounds, so a pair is known by its members, in
    // order so either way round finds it.
    let pair_key = |a: &Vec<usize>, b: &Vec<usize>| {
        if a <= b {
            (a.clone(), b.clone())
        } else {
            (b.clone(), a.clone())
        }
    };
    loop {
        let members: Vec<Vec<usize>> = tracks.iter().map(sorted_members).collect();
        let nights: Vec<Vec<i64>> = members.iter().map(|m| nights_of(m, tracklets)).collect();
        let pairs = merge_candidates(&tracks, &members, &nights, tracklets, cfg);

        let attempts: Vec<(usize, usize, Option<Track>)> = pairs
            .par_iter()
            .filter(|&&(i, j)| !failed.contains(&pair_key(&members[i], &members[j])))
            .map(|&(i, j)| {
                // A track inside another adds nothing to it.
                if is_subset(&members[i], &members[j]) {
                    return (i, j, Some(tracks[j].clone()));
                }
                if is_subset(&members[j], &members[i]) {
                    return (i, j, Some(tracks[i].clone()));
                }
                (
                    i,
                    j,
                    try_merge(&tracks[i], &tracks[j], tracklets, by_id, cfg),
                )
            })
            .collect();
        let mut joined: Vec<(usize, usize, Track)> = Vec::new();
        for (i, j, track) in attempts {
            match track {
                Some(track) => joined.push((i, j, track)),
                None => {
                    failed.insert(pair_key(&members[i], &members[j]));
                }
            }
        }
        if joined.is_empty() {
            break;
        }
        // Best union first; each track joins at most one other per round.
        joined.sort_by(|a, b| {
            a.2.residual_arcsec
                .unwrap_or(f64::INFINITY)
                .partial_cmp(&b.2.residual_arcsec.unwrap_or(f64::INFINITY))
                .unwrap_or(std::cmp::Ordering::Equal)
                .then((a.0, a.1).cmp(&(b.0, b.1)))
        });
        let mut used = vec![false; tracks.len()];
        let mut merged = Vec::new();
        for (i, j, track) in joined {
            if used[i] || used[j] {
                continue;
            }
            used[i] = true;
            used[j] = true;
            merged.push(track);
        }
        tracks = tracks
            .into_iter()
            .zip(used)
            .filter(|(_, used)| !used)
            .map(|(track, _)| track)
            .chain(merged)
            .collect();
    }
    tracks
}

/// Whether two ascending lists share nothing.
fn disjoint<T: Ord>(a: &[T], b: &[T]) -> bool {
    let (mut i, mut j) = (0, 0);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => return false,
        }
    }
    true
}

/// One track from two, if a single orbit fits both within the residual gate,
/// run to convergence like every other track so it ranks against them on its
/// orbit's residual.
///
/// Seeded from the piece with the longer arc first, since its orbit is the
/// better constrained.
fn try_merge(
    a: &Track,
    b: &Track,
    tracklets: &[Tracklet],
    by_id: &HashMap<i64, &Detection>,
    cfg: &LinkConfig,
) -> Option<Track> {
    let arc = |t: &Track| {
        let jds = t.members.iter().map(|&m| tracklets[m].jd_ref);
        let (lo, hi) = jds.fold((f64::MAX, f64::MIN), |(lo, hi), j| (lo.min(j), hi.max(j)));
        hi - lo
    };
    let (first, second) = if arc(a) >= arc(b) { (a, b) } else { (b, a) };
    let mut members: Vec<usize> = first
        .members
        .iter()
        .chain(&second.members)
        .copied()
        .collect();
    members.sort_unstable();
    members.dedup();
    let nights = nights_of(&members, tracklets).len();
    let union = |seed: &Track| Track {
        members: members.clone(),
        hypothesis: seed.hypothesis,
        state: seed.state,
        nights,
        rms_au: seed.rms_au,
        residual_arcsec: None,
    };
    // Both seeds fit the same positions.
    let observations = observations_of(&union(first), tracklets, by_id, &cfg.site);
    let gate = gate_arcsec(&observations, cfg);
    let mut track = [first, second].into_iter().find_map(|seed| {
        let mut track = union(seed);
        score(&mut track, &observations, cfg, cfg.conics);
        track
            .residual_arcsec
            .is_some_and(|r| r <= gate)
            .then_some(track)
    })?;
    converge(&mut track, &observations, cfg, cfg.conics);
    if !is_bound(&track.state) {
        let seeds = [first, second]
            .into_iter()
            .filter(|seed| is_bound(&seed.state))
            .map(union)
            .chain([Track {
                state: bound_seed(&track.state),
                ..track.clone()
            }])
            .collect();
        let (bound, _) = settle(seeds, Vec::new(), &observations, cfg, Conics::Bound);
        track = choose_conic(track, bound, &observations, cfg)?;
    }
    photometry_agrees(&track, tracklets, by_id, cfg).then_some(track)
}

/// Link tracklets into tracks, sweeping every hypothesis in `cfg`.
///
/// Every hypothesis contributes its candidates, and the orbit fit decides
/// between those that overlap: a tracklet is reported in whichever surviving
/// track explains its astrometry best, not whichever hypothesis reached it
/// first.
pub fn link_tracklets(
    tracklets: &[Tracklet],
    detections: &[Detection],
    cfg: &LinkConfig,
) -> Vec<Track> {
    let by_id: HashMap<i64, &Detection> = detections.iter().map(|d| (d.id, d)).collect();
    let sets = candidate_sets(tracklets, cfg);
    let keys: Vec<Vec<usize>> = sets
        .iter()
        .map(|copies| sorted_members(&copies[0]))
        .collect();
    let mut sets: Vec<Option<Vec<Track>>> = sets.into_iter().map(Some).collect();

    // A set another set contains is only worth fitting when the larger one
    // fails: a passing track already reports those tracklets, and fitting the
    // subset too left a second, overlapping track for the same object. Sets
    // nothing contains are fitted first, then the rest the passing ones do not
    // already cover. Only sets whose orbit passes the gate come back: an orbit
    // nothing explains is not a track, whatever its states did.
    let contained = contained_sets(&keys);
    let mut tracks: Vec<Track> = sets
        .par_iter_mut()
        .enumerate()
        .filter_map(|(i, slot)| {
            if contained[i] {
                return None;
            }
            best_passing(slot.take()?, tracklets, &by_id, cfg)
        })
        .collect();
    let covering = SetIndex::new(tracks.iter().map(sorted_members).collect());
    let inner: Vec<Track> = sets
        .par_iter_mut()
        .enumerate()
        .filter_map(|(i, slot)| {
            let copies = slot.take()?;
            if covering.covers(&keys[i]) {
                return None;
            }
            best_passing(copies, tracklets, &by_id, cfg)
        })
        .collect();
    tracks.extend(inner);

    let mut tracks = merge_fragments(tracks, tracklets, &by_id, cfg);

    // Best-fitting first, then longest, so deduplication keeps the candidate
    // the astrometry supports rather than the one found earliest.
    tracks.sort_by(|a, b| {
        a.residual_arcsec
            .unwrap_or(f64::INFINITY)
            .partial_cmp(&b.residual_arcsec.unwrap_or(f64::INFINITY))
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(b.members.len().cmp(&a.members.len()))
            .then(b.nights.cmp(&a.nights))
    });
    deduplicate(tracks)
}

/// Drop tracks whose members are already covered by a kept track.
///
/// One object clusters under every hypothesis close enough to its true
/// distance, so the same track is found many times over; only the best-fitting
/// version is worth reporting.
pub fn deduplicate(tracks: Vec<Track>) -> Vec<Track> {
    let mut claimed: std::collections::HashSet<usize> = std::collections::HashSet::new();
    let mut kept: Vec<Track> = Vec::new();
    for track in tracks {
        // A track adds nothing when every tracklet in it is already reported.
        if track.members.iter().all(|m| claimed.contains(m)) {
            continue;
        }
        claimed.extend(track.members.iter().copied());
        kept.push(track);
    }
    kept
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::sso_geometry::{heliocentric_position, ROMAN, TT_MINUS_UTC_DAYS};

    /// Angular separation, degrees.
    fn angular_gap(ra1: f64, dec1: f64, ra2: f64, dec2: f64) -> f64 {
        crate::utils::linking::angular_separation_deg(ra1, dec1, ra2, dec2)
    }

    /// The near-Earth grid starts inside the belt and overlaps it, since an
    /// object's distance is not known before it is linked.
    #[test]
    fn neo_hypotheses_cover_the_near_earth_region() {
        let neo = neo_hypotheses();
        let closest = neo.iter().map(|h| h.r_au).fold(f64::INFINITY, f64::min);
        assert!(closest <= 1.1, "closest hypothesis is {closest} au");
        assert!(
            neo.iter().any(|h| h.r_au < 1.3),
            "nothing inside the NEO perihelion limit"
        );
    }

    /// Radial velocity is sampled to escape speed: anything faster is unbound
    /// and anything coarser lets a real object fall between hypotheses.
    #[test]
    fn rdot_spans_the_bound_range_at_each_distance() {
        let belt = main_belt_hypotheses();
        let inner = belt.iter().map(|h| h.r_au).fold(f64::INFINITY, f64::min);
        let widest = belt
            .iter()
            .filter(|h| h.r_au == inner)
            .map(|h| h.rdot_au_per_day.abs())
            .fold(0.0, f64::max);
        let escape = escape_speed(inner);
        assert!(
            widest > 0.9 * escape && widest <= escape,
            "rdot reaches {widest} against escape speed {escape} at {inner} au"
        );
    }

    /// The grid is fine enough to compete with the reference implementation,
    /// which searches a few thousand hypotheses rather than a few dozen.
    #[test]
    fn the_grid_is_densely_sampled() {
        let n = default_hypotheses().len();
        assert!(n > 2000, "only {n} hypotheses");
    }

    /// Both grids reach their stated edges, so nothing is lost to the
    /// accumulated error of a geometric progression.
    #[test]
    fn grids_reach_their_last_distance() {
        for (label, grid, first, last) in [
            ("belt", main_belt_hypotheses(), 1.5, 9.5),
            ("neo", neo_hypotheses(), 1.1, 5.6),
        ] {
            let lo = grid.iter().map(|h| h.r_au).fold(f64::INFINITY, f64::min);
            let hi = grid.iter().map(|h| h.r_au).fold(0.0, f64::max);
            assert!((lo - first).abs() < 1e-6, "{label} starts at {lo}");
            assert!((hi - last).abs() < 1e-6, "{label} stops at {hi}");
        }
    }

    /// The default search covers both populations, not the belt alone.
    #[test]
    fn default_hypotheses_span_both_populations() {
        let all = default_hypotheses();
        assert!(all.iter().any(|h| h.r_au < 1.3), "no near-Earth hypotheses");
        assert!(all.iter().any(|h| h.r_au > 3.0), "no outer-belt hypotheses");
        assert_eq!(
            all.len(),
            neo_hypotheses().len() + main_belt_hypotheses().len()
        );
    }

    /// States are grouped through chains, so a track spread over more than one
    /// tolerance width stays whole instead of splitting.
    #[test]
    fn a_chain_of_states_forms_one_group() {
        let cfg = LinkConfig {
            position_tol_au: 0.01,
            velocity_tol_au_per_day: 1.0,
            ..Default::default()
        };
        // Each neighbour is within tolerance; the ends are three times beyond it.
        let states: Vec<(usize, State)> = (0..4)
            .map(|i| {
                (
                    i,
                    State {
                        pos: [0.009 * i as f64, 0.0, 0.0],
                        vel: [0.0; 3],
                    },
                )
            })
            .collect();
        let mut grid: HashMap<(i64, i64, i64), Vec<usize>> = HashMap::new();
        for (k, (_, s)) in states.iter().enumerate() {
            grid.entry(cell(&s.pos, cfg.position_tol_au))
                .or_default()
                .push(k);
        }
        let used = vec![false; states.len()];
        let group = connected_group(0, &states, &grid, &used, &cfg);
        assert_eq!(group.len(), 4, "chain split into {:?}", group);
    }

    /// A cluster the astrometry does not support is rejected, however tightly
    /// its propagated states agreed.
    #[test]
    fn a_track_no_orbit_explains_is_rejected() {
        let good = ceres_like();
        let jds = [2460000.5, 2460002.5, 2460004.5];
        let mut tracklets: Vec<Tracklet> = jds
            .iter()
            .enumerate()
            .map(|(_, &jd)| tracklet_for(&good, jd))
            .collect();
        // Displace one member far off the orbit the others describe.
        tracklets[2].dec_ref += 0.5;

        let cfg = LinkConfig {
            reference_jd: 2460002.5,
            ..Default::default()
        };
        let strict = link_tracklets(&tracklets, &[], &cfg);
        assert!(
            strict.iter().all(|t| t.members.len() < 3),
            "a displaced member was kept in a track"
        );

        let loose = LinkConfig {
            max_residual_arcsec: 1e9,
            ..cfg.clone()
        };
        assert!(
            link_tracklets(&tracklets, &[], &loose).len() >= strict.len(),
            "the gate should only ever remove candidates"
        );
    }

    /// A trial orbit sits at the distance asked for and in the direction looked.
    #[test]
    fn test_orbits_are_placed_where_the_field_is() {
        let (ra, dec, jd) = (100.0, 20.0, 2460000.5);
        for (state, r_au) in test_orbits(ra, dec, jd, &[1.5, 2.5, 3.5]) {
            assert!(
                (norm(&state.pos) - r_au).abs() < 1e-6,
                "{r_au} au orbit sits at {}",
                norm(&state.pos)
            );
            // Seen from Earth it must lie in the direction that was searched.
            let e = earth_position_utc(jd);
            let (sra, sdec) = radec_from_ecliptic(&[
                state.pos[0] - e[0],
                state.pos[1] - e[1],
                state.pos[2] - e[2],
            ]);
            assert!(
                angular_gap(sra, sdec, ra, dec) < 1e-4,
                "points at {sra},{sdec}"
            );
        }
    }

    /// A trial orbit's sky track is continuous and moves like a real body.
    #[test]
    fn test_sky_track_follows_the_orbit() {
        let jds: Vec<f64> = (0..5).map(|k| 2460000.5 + k as f64).collect();
        let (state, _) = test_orbits(100.0, 20.0, 2460000.5, &[2.5]).remove(0);
        let (ras, decs) = sky_track(&state, 2460000.5, &jds, None).expect("a track");
        assert_eq!(ras.len(), jds.len());
        // A main-belt body moves under a degree a day near opposition.
        for k in 1..ras.len() {
            let step = angular_gap(ras[k - 1], decs[k - 1], ras[k], decs[k]);
            assert!(step > 0.0 && step < 1.0, "moved {step} deg in a day");
        }
    }

    /// A large component that fails the night test is walked once, not once per
    /// member: re-seeding into it is what made dense nights quadratic.
    #[test]
    fn a_rejected_component_is_not_rewalked() {
        use std::time::Instant;

        // One night only, so every group fails min_nights and none is kept.
        let n = 4000;
        let tracklets: Vec<Tracklet> = (0..n)
            .map(|i| {
                Tracklet::from_motion(
                    vec![i as i64],
                    2460000.5,
                    10.0 + 1e-6 * i as f64,
                    5.0,
                    0.2,
                    0.0,
                    0.1,
                )
            })
            .collect();
        let cfg = LinkConfig {
            hypotheses: vec![Hypothesis {
                r_au: 2.5,
                rdot_au_per_day: 0.0,
            }],
            reference_jd: 2460000.5,
            position_tol_au: 1.0,
            velocity_tol_au_per_day: 1.0,
            min_nights: 2,
            max_residual_arcsec: 2.0,
            site: ZTF,
            conics: Conics::Bound,
        };

        let started = Instant::now();
        let tracks = link_tracklets(&tracklets, &[], &cfg);
        let elapsed = started.elapsed();

        assert!(tracks.is_empty(), "one night cannot make a track");
        // Generous because the bound only has to separate linear from quadratic:
        // re-walking this 4000-state component runs past two minutes, while
        // walking it once is seconds even on a loaded machine.
        assert!(
            elapsed.as_secs() < 30,
            "linking took {elapsed:?}, suggesting the component is re-walked"
        );
    }

    /// A state already claimed by a kept track is not pulled into another.
    #[test]
    fn used_states_are_left_alone() {
        let cfg = LinkConfig {
            position_tol_au: 0.01,
            velocity_tol_au_per_day: 1.0,
            ..Default::default()
        };
        let states: Vec<(usize, State)> = (0..3)
            .map(|i| {
                (
                    i,
                    State {
                        pos: [0.005 * i as f64, 0.0, 0.0],
                        vel: [0.0; 3],
                    },
                )
            })
            .collect();
        let mut grid: HashMap<(i64, i64, i64), Vec<usize>> = HashMap::new();
        for (k, (_, s)) in states.iter().enumerate() {
            grid.entry(cell(&s.pos, cfg.position_tol_au))
                .or_default()
                .push(k);
        }
        let used = vec![false, true, false];
        let group = connected_group(0, &states, &grid, &used, &cfg);
        assert!(!group.contains(&1), "claimed state was taken: {group:?}");
    }

    /// Elements roughly those of a main-belt asteroid.
    fn ceres_like() -> OrbitalElements {
        OrbitalElements::elliptical(2460000.5, 2.7658, 0.0785, 10.588, 80.25, 73.6, 100.0)
    }

    /// The tracklet an object would produce at `jd`, from its true ephemeris.
    fn tracklet_for(elements: &OrbitalElements, jd: f64) -> Tracklet {
        tracklet_from(elements, jd, None)
    }

    fn tracklet_from(elements: &OrbitalElements, jd: f64, site: Option<Site>) -> Tracklet {
        let step = 0.02;
        let at = |t: f64| {
            let helio = heliocentric_position(elements, t + TT_MINUS_UTC_DAYS);
            let earth = viewpoint(t, site.as_ref());
            let topo = [
                helio[0] - earth[0],
                helio[1] - earth[1],
                helio[2] - earth[2],
            ];
            // Ecliptic back to equatorial, then to spherical.
            let (s, c) = OBLIQUITY_DEG.to_radians().sin_cos();
            let eq = [
                topo[0],
                c * topo[1] - s * topo[2],
                s * topo[1] + c * topo[2],
            ];
            let ra = eq[1].atan2(eq[0]).to_degrees().rem_euclid(360.0);
            let dec = (eq[2] / norm(&eq)).asin().to_degrees();
            (ra, dec)
        };
        let (ra, dec) = at(jd);
        let (ra_a, dec_a) = at(jd - step / 2.0);
        let (ra_b, dec_b) = at(jd + step / 2.0);
        let mut tracklet = Tracklet::from_motion(
            vec![jd as i64],
            jd,
            ra,
            dec,
            ((ra_b - ra_a + 540.0).rem_euclid(360.0) - 180.0) / step * dec.to_radians().cos(),
            (dec_b - dec_a) / step,
            0.0,
        );
        tracklet.site = site;
        tracklet
    }

    /// Every trial orbit THOR searches with can be propagated.
    ///
    /// They are circular by construction, and those that came out at exactly
    /// e = 0 used to propagate to NaN everywhere: a NaN sky track projects no
    /// detection, so the patch was searched at that distance for nothing.
    #[test]
    fn test_every_trial_orbit_propagates() {
        let jd = 2460000.5;
        let distances = [1.8, 2.2, 2.6, 3.0, 3.4];
        let mut checked = 0;
        for ra_step in 0..52 {
            for dec in [-30.0, -10.0, 0.0, 10.0, 30.0] {
                let ra = 7.0 * f64::from(ra_step);
                for (state, r_au) in test_orbits(ra, dec, jd, &distances) {
                    checked += 1;
                    let here = propagate_position(&state, jd, jd).unwrap_or_else(|| {
                        panic!("{r_au} au toward {ra},{dec} does not propagate")
                    });
                    let off = ((here[0] - state.pos[0]).powi(2)
                        + (here[1] - state.pos[1]).powi(2)
                        + (here[2] - state.pos[2]).powi(2))
                    .sqrt();
                    assert!(off < 1e-9, "{r_au} au toward {ra},{dec} moves {off} au");
                    let (ras, decs) = sky_track(&state, jd, &[jd - 3.0, jd, jd + 3.0], None)
                        .unwrap_or_else(|| panic!("{r_au} au toward {ra},{dec} has no track"));
                    assert!(ras.iter().chain(&decs).all(|c| c.is_finite()));
                }
            }
        }
        assert!(checked > 1000, "only {checked} trial orbits");
    }

    /// Circular orbits, which have no perihelion to measure angles from, move
    /// a quarter of the way round in a quarter period, whichever way they go.
    #[test]
    fn test_circular_orbits_propagate() {
        let r: f64 = 2.5;
        let speed = (MU / r).sqrt();
        let quarter = std::f64::consts::FRAC_PI_2 * r / speed;
        let jd = 2460000.5;
        let cases = [
            // Equatorial, prograde: +x then +y.
            ([r, 0.0, 0.0], [0.0, speed, 0.0], [0.0, r, 0.0]),
            // Equatorial, retrograde: +x then -y.
            ([r, 0.0, 0.0], [0.0, -speed, 0.0], [0.0, -r, 0.0]),
            // Inclined 90 degrees: +y then +z.
            ([0.0, r, 0.0], [0.0, 0.0, speed], [0.0, 0.0, r]),
        ];
        for (pos, vel, expected) in cases {
            let moved = propagate_position(&State { pos, vel }, jd, jd + quarter)
                .unwrap_or_else(|| panic!("{vel:?} does not propagate"));
            let off = ((moved[0] - expected[0]).powi(2)
                + (moved[1] - expected[1]).powi(2)
                + (moved[2] - expected[2]).powi(2))
            .sqrt();
            assert!(off < 1e-6, "{vel:?} lands at {moved:?}, not {expected:?}");
        }
    }

    #[test]
    fn test_state_to_elements_round_trips() {
        let el = ceres_like();
        let jd = 2460010.0;
        let pos = heliocentric_position(&el, jd);
        let step = 0.05;
        let a = heliocentric_position(&el, jd - step);
        let b = heliocentric_position(&el, jd + step);
        let vel = [
            (b[0] - a[0]) / (2.0 * step),
            (b[1] - a[1]) / (2.0 * step),
            (b[2] - a[2]) / (2.0 * step),
        ];
        let recovered = state_to_elements(&State { pos, vel }, jd).expect("bound orbit");
        assert!(
            (recovered.a - el.a).abs() < 1e-3,
            "a {} vs {}",
            recovered.a,
            el.a
        );
        assert!(
            (recovered.e - el.e).abs() < 1e-3,
            "e {} vs {}",
            recovered.e,
            el.e
        );
        assert!((recovered.incl - el.incl).abs() < 1e-2);
    }

    #[test]
    fn test_propagate_matches_the_ephemeris() {
        let el = ceres_like();
        let (from, to) = (2460010.0, 2460040.0);
        let pos = heliocentric_position(&el, from);
        let step = 0.05;
        let a = heliocentric_position(&el, from - step);
        let b = heliocentric_position(&el, from + step);
        let vel = [
            (b[0] - a[0]) / (2.0 * step),
            (b[1] - a[1]) / (2.0 * step),
            (b[2] - a[2]) / (2.0 * step),
        ];
        let moved = propagate(&State { pos, vel }, from, to).expect("propagates");
        let truth = heliocentric_position(&el, to);
        let err = norm(&[
            moved.pos[0] - truth[0],
            moved.pos[1] - truth[1],
            moved.pos[2] - truth[2],
        ]);
        assert!(err < 1e-4, "propagation error {err} au");
    }

    #[test]
    fn test_recovers_the_true_distance_for_a_real_orbit() {
        let el = ceres_like();
        let jd = 2460010.0;
        let t = tracklet_for(&el, jd);
        let truth = norm(&heliocentric_position(&el, jd));
        let h = Hypothesis {
            r_au: truth,
            rdot_au_per_day: 0.0,
        };
        let s = state_from_tracklet(&t, &h).expect("state");
        // The assumed distance is by construction the state's distance.
        assert!((norm(&s.pos) - truth).abs() < 1e-6);
    }

    #[test]
    fn test_links_tracklets_of_one_object_across_nights() {
        let el = ceres_like();
        let jds = [2460010.0, 2460013.0, 2460017.0];
        let tracklets: Vec<Tracklet> = jds.iter().map(|&jd| tracklet_for(&el, jd)).collect();
        let truth_r = norm(&heliocentric_position(&el, jds[1]));
        let cfg = LinkConfig {
            hypotheses: vec![Hypothesis {
                r_au: truth_r,
                rdot_au_per_day: 0.0,
            }],
            reference_jd: jds[1],
            position_tol_au: 0.05,
            velocity_tol_au_per_day: 0.01,
            min_nights: 2,
            max_residual_arcsec: 2.0,
            site: ZTF,
            conics: Conics::Bound,
        };
        let tracks = link_tracklets(&tracklets, &[], &cfg);
        assert!(!tracks.is_empty(), "no track recovered");
        assert_eq!(tracks[0].members.len(), 3);
        assert_eq!(tracks[0].nights, 3);
    }

    /// Objects in [`small_survey`].
    const SURVEY_OBJECTS: usize = 12;

    /// The `k`th main-belt object of the synthetic surveys below.
    fn survey_object(k: usize) -> OrbitalElements {
        OrbitalElements::elliptical(
            2460012.0,
            2.2 + 0.08 * k as f64,
            0.05 + 0.01 * (k % 5) as f64,
            3.0 + 1.5 * (k % 7) as f64,
            (30.0 * k as f64) % 360.0,
            (47.0 * k as f64) % 360.0,
            (97.0 * k as f64) % 360.0,
        )
    }

    /// Detections of `objects`, each seen twice a night on `nights` from the
    /// site the fit models, and the object each detection belongs to.
    fn survey(
        objects: &[OrbitalElements],
        nights: &[f64],
    ) -> (Vec<Detection>, HashMap<i64, usize>) {
        use crate::utils::identify::predict_radec_from;
        let mut detections = Vec::new();
        let mut owner = HashMap::new();
        for (k, el) in objects.iter().enumerate() {
            for (n, &start) in nights.iter().enumerate() {
                for visit in 0..2 {
                    let jd = start + 0.06 * visit as f64 + 0.001 * k as f64;
                    let (ra, dec) = predict_radec_from(el, jd, &ZTF);
                    let id = (k * 100 + n * 10 + visit) as i64;
                    owner.insert(id, k);
                    detections.push(Detection {
                        id,
                        jd,
                        ra,
                        dec,
                        mag: Some(19.0),
                        mag_err: Some(0.1),
                        band: Some('r'),
                        site: None,
                    });
                }
            }
        }
        (detections, owner)
    }

    /// Tracklets per night, as the finder builds them.
    #[test]
    fn test_a_night_far_brighter_than_the_others_is_another_object() {
        let el = OrbitalElements::elliptical(2460012.0, 2.5, 0.1, 5.0, 40.0, 60.0, 30.0);
        let nights = [2460009.70, 2460012.72, 2460016.68];
        let (mut detections, _) = survey(&[el], &nights);
        let epoch = nights[1];
        let at = |jd: f64| heliocentric_position(&el, jd);
        let (a, b) = (at(epoch - 0.05), at(epoch + 0.05));
        let state = State {
            pos: at(epoch),
            vel: [
                (b[0] - a[0]) / 0.1,
                (b[1] - a[1]) / 0.1,
                (b[2] - a[2]) / 0.1,
            ],
        };
        let spread = |dets: &[Detection]| {
            night_magnitude_spread(&state, epoch, &dets.iter().collect::<Vec<_>>())
                .expect("three nights with magnitudes")
        };
        assert!(spread(&detections) < 0.5);
        for d in detections.iter_mut().filter(|d| d.jd >= nights[2]) {
            d.mag = Some(15.5);
        }
        assert!(spread(&detections) > MAX_NIGHT_MAG_SPREAD);
    }

    fn survey_tracklets(detections: &[Detection], nights: &[f64]) -> Vec<Tracklet> {
        use crate::utils::linking::{find_tracklets, TrackletConfig};
        let mut tracklets = Vec::new();
        for &start in nights {
            let night: Vec<Detection> = detections
                .iter()
                .filter(|d| (d.jd - start).abs() < 0.5)
                .copied()
                .collect();
            tracklets.extend(find_tracklets(&night, &TrackletConfig::default()));
        }
        tracklets
    }

    /// The default search, referenced to the middle of `tracklets`.
    fn survey_config(tracklets: &[Tracklet]) -> LinkConfig {
        let jds: Vec<f64> = tracklets.iter().map(|t| t.jd_ref).collect();
        LinkConfig {
            reference_jd: (jds.iter().cloned().fold(f64::MAX, f64::min)
                + jds.iter().cloned().fold(f64::MIN, f64::max))
                / 2.0,
            ..LinkConfig::default()
        }
    }

    /// The objects a track draws its detections from.
    fn owners_of(
        track: &Track,
        tracklets: &[Tracklet],
        owner: &HashMap<i64, usize>,
    ) -> std::collections::HashSet<usize> {
        track
            .members
            .iter()
            .flat_map(|&m| tracklets[m].ids.iter())
            .map(|id| owner[id])
            .collect()
    }

    const SURVEY_NIGHTS: [f64; 3] = [2460010.70, 2460012.72, 2460015.68];

    /// A small survey seen from the site the fit models: [`SURVEY_OBJECTS`]
    /// main-belt objects, each visited twice a night on three nights. Returns
    /// the detections, the tracklets found in them, which object each
    /// detection belongs to, and a config referenced to the middle of the arc.
    fn small_survey() -> (
        Vec<Detection>,
        Vec<Tracklet>,
        HashMap<i64, usize>,
        LinkConfig,
    ) {
        let objects: Vec<OrbitalElements> = (0..SURVEY_OBJECTS).map(survey_object).collect();
        let (detections, owner) = survey(&objects, &SURVEY_NIGHTS);
        let tracklets = survey_tracklets(&detections, &SURVEY_NIGHTS);
        let cfg = survey_config(&tracklets);
        (detections, tracklets, owner, cfg)
    }

    /// Every object of [`small_survey`] that forms tracklets on two nights
    /// must come back, and no track may mix objects. This is the property the
    /// per-set early exit in `link_tracklets` must not trade away for speed.
    #[test]
    fn test_links_every_linkable_object_of_a_small_survey() {
        use std::collections::HashSet;

        let (detections, tracklets, owner, cfg) = small_survey();
        // What linking can reach: objects with a tracklet on two nights.
        let mut nights_of: HashMap<usize, HashSet<i64>> = HashMap::new();
        for t in &tracklets {
            for id in &t.ids {
                nights_of.entry(owner[id]).or_default().insert(t.night());
            }
        }
        let linkable: HashSet<usize> = nights_of
            .iter()
            .filter(|(_, n)| n.len() >= 2)
            .map(|(&k, _)| k)
            .collect();
        assert!(
            linkable.len() >= 8,
            "only {} objects formed tracklets on two nights",
            linkable.len()
        );

        let tracks = link_tracklets(&tracklets, &detections, &cfg);

        let mut recovered = HashSet::new();
        for track in &tracks {
            let objects = owners_of(track, &tracklets, &owner);
            assert_eq!(objects.len(), 1, "a track mixes objects {objects:?}");
            recovered.extend(objects);
        }
        let missed: Vec<&usize> = linkable.difference(&recovered).collect();
        assert!(missed.is_empty(), "linkable objects not linked: {missed:?}");
    }

    #[test]
    fn test_links_objects_whose_distance_changes_over_the_arc() {
        use std::collections::HashSet;

        let objects: Vec<OrbitalElements> = (0..36)
            .map(|k| {
                OrbitalElements::elliptical(
                    2460012.0,
                    [1.3, 1.7, 2.1][k / 12],
                    [0.4, 0.5, 0.6][(k / 4) % 3],
                    4.0 + 2.0 * (k % 5) as f64,
                    (37.0 * k as f64) % 360.0,
                    (53.0 * k as f64) % 360.0,
                    45.0 + 90.0 * (k % 4) as f64,
                )
            })
            .collect();
        let nights = [2460009.70, 2460012.72, 2460016.68];
        let (detections, owner) = survey(&objects, &nights);
        let tracklets = survey_tracklets(&detections, &nights);
        let cfg = survey_config(&tracklets);
        let mut nights_of: HashMap<usize, HashSet<i64>> = HashMap::new();
        for t in &tracklets {
            for id in &t.ids {
                nights_of.entry(owner[id]).or_default().insert(t.night());
            }
        }
        let linkable: HashSet<usize> = nights_of
            .iter()
            .filter(|(_, n)| n.len() >= 2)
            .map(|(&k, _)| k)
            .collect();

        let mut recovered = HashSet::new();
        for track in link_tracklets(&tracklets, &detections, &cfg) {
            let objects = owners_of(&track, &tracklets, &owner);
            assert_eq!(objects.len(), 1, "a track mixes objects {objects:?}");
            recovered.extend(objects);
        }
        let missed: Vec<&usize> = linkable.difference(&recovered).collect();
        assert!(missed.is_empty(), "linkable objects not linked: {missed:?}");
    }

    /// Each object comes back once: a subset of a passing track is not fitted
    /// on its own, and overlapping versions of one object are joined.
    #[test]
    fn test_each_object_is_reported_as_one_track() {
        let (detections, tracklets, owner, cfg) = small_survey();
        let tracks = link_tracklets(&tracklets, &detections, &cfg);
        let mut per_object: HashMap<usize, usize> = HashMap::new();
        for track in &tracks {
            for k in owners_of(track, &tracklets, &owner) {
                *per_object.entry(k).or_default() += 1;
            }
        }
        let repeated: Vec<(&usize, &usize)> = per_object.iter().filter(|(_, &n)| n > 1).collect();
        assert!(
            repeated.is_empty(),
            "objects reported more than once: {repeated:?}"
        );
    }

    /// A fitted track for `members` of `tracklets`, seeded from the true state.
    fn fitted_piece(
        el: &OrbitalElements,
        members: Vec<usize>,
        tracklets: &[Tracklet],
        by_id: &HashMap<i64, &Detection>,
        cfg: &LinkConfig,
    ) -> Track {
        let at = |jd: f64| heliocentric_position(el, jd);
        let pos = at(cfg.reference_jd);
        let (a, b) = (at(cfg.reference_jd - 0.05), at(cfg.reference_jd + 0.05));
        let vel = [
            (b[0] - a[0]) / 0.1,
            (b[1] - a[1]) / 0.1,
            (b[2] - a[2]) / 0.1,
        ];
        let nights = nights_of(&members, tracklets).len();
        let mut track = Track {
            members,
            hypothesis: Hypothesis {
                r_au: norm(&pos),
                rdot_au_per_day: 0.0,
            },
            state: State { pos, vel },
            nights,
            rms_au: 0.0,
            residual_arcsec: None,
        };
        let observations = observations_of(&track, tracklets, by_id, &cfg.site);
        score(&mut track, &observations, cfg, cfg.conics);
        track
    }

    const FOUR_NIGHTS: [f64; 4] = [2460010.70, 2460012.72, 2460015.68, 2460017.71];

    /// Two pieces of one object on different nights are joined into one track
    /// once a single orbit fits both.
    #[test]
    fn test_disjoint_pieces_of_one_object_are_joined() {
        let el = survey_object(3);
        let (detections, _) = survey(std::slice::from_ref(&el), &FOUR_NIGHTS);
        let tracklets = survey_tracklets(&detections, &FOUR_NIGHTS);
        assert_eq!(tracklets.len(), 4, "one tracklet a night");
        let cfg = survey_config(&tracklets);
        let by_id: HashMap<i64, &Detection> = detections.iter().map(|d| (d.id, d)).collect();

        let early = fitted_piece(&el, vec![0, 1], &tracklets, &by_id, &cfg);
        let late = fitted_piece(&el, vec![2, 3], &tracklets, &by_id, &cfg);
        for piece in [&early, &late] {
            assert!(
                piece
                    .residual_arcsec
                    .is_some_and(|r| r <= cfg.max_residual_arcsec),
                "piece does not fit on its own: {:?}",
                piece.residual_arcsec
            );
        }

        let merged = merge_fragments(vec![early, late], &tracklets, &by_id, &cfg);
        assert_eq!(merged.len(), 1, "pieces were not joined");
        let mut members = merged[0].members.clone();
        members.sort_unstable();
        assert_eq!(members, vec![0, 1, 2, 3]);
        assert_eq!(merged[0].nights, 4);
    }

    /// Every point within the merge radius of another lies in an adjacent cell,
    /// including near a band's poleward edge, where the RA a radius covers is
    /// widest.
    #[test]
    fn test_neighbors_on_the_sky_share_adjacent_cells() {
        let size = MERGE_RADIUS_DEG;
        let reach = size * 0.999;
        let mut dec = -89.95;
        while dec < 90.0 {
            for ra in [0.0, 0.7, 123.4, 359.9] {
                let band = (dec / size).floor() as i64;
                for bearing in 0..72 {
                    let theta = (bearing as f64 * 5.0).to_radians();
                    // A point `reach` away along `theta`.
                    let (d0, r) = (dec.to_radians(), reach.to_radians());
                    let d1 = (d0.sin() * r.cos() + d0.cos() * r.sin() * theta.cos()).asin();
                    let dra = (theta.sin() * r.sin() * d0.cos())
                        .atan2(r.cos() - d0.sin() * d1.sin())
                        .to_degrees();
                    let (ra_j, dec_j) = ((ra + dra).rem_euclid(360.0), d1.to_degrees());
                    assert!(angular_separation_deg(ra, dec, ra_j, dec_j) <= size);
                    let band_j = (dec_j / size).floor() as i64;
                    assert!((band_j - band).abs() <= 1, "dec {dec} -> {dec_j}");
                    let (x_j, bins) = sky_cell(ra_j, band_j, size);
                    let (x, _) = sky_cell(ra, band_j, size);
                    let gap = (x_j - x).rem_euclid(bins).min((x - x_j).rem_euclid(bins));
                    assert!(
                        gap <= 1,
                        "({ra}, {dec}) and ({ra_j}, {dec_j}) are {gap} bins apart"
                    );
                }
            }
            dec += 0.05;
        }
    }

    /// An object split into more overlapping pieces than a few rounds of
    /// pairwise joins can assemble still comes back as one track.
    #[test]
    fn test_a_long_chain_of_pieces_becomes_one_track() {
        let el = survey_object(3);
        let nights: Vec<f64> = (0..10).map(|k| 2460010.70 + 2.0 * k as f64).collect();
        let (detections, _) = survey(std::slice::from_ref(&el), &nights);
        let tracklets = survey_tracklets(&detections, &nights);
        assert_eq!(tracklets.len(), nights.len(), "one tracklet a night");
        let cfg = survey_config(&tracklets);
        let by_id: HashMap<i64, &Detection> = detections.iter().map(|d| (d.id, d)).collect();

        // Nine pieces, each sharing a night with the next: three rounds of
        // pairwise joins assemble at most eight.
        let pieces: Vec<Track> = (0..nights.len() - 1)
            .map(|k| fitted_piece(&el, vec![k, k + 1], &tracklets, &by_id, &cfg))
            .collect();
        let merged = merge_fragments(pieces, &tracklets, &by_id, &cfg);
        assert_eq!(merged.len(), 1, "pieces left apart: {}", merged.len());
        assert_eq!(
            sorted_members(&merged[0]),
            (0..nights.len()).collect::<Vec<_>>()
        );
    }

    /// Pieces of two different objects stay apart even when both fit alone.
    #[test]
    fn test_pieces_of_different_objects_are_not_joined() {
        let near = survey_object(3);
        let twin = OrbitalElements::elliptical(
            near.epoch_jd,
            near.a,
            near.e,
            near.incl,
            near.node,
            near.peri,
            near.mean_anomaly + 0.02,
        );
        let objects = [near, twin];
        let first_night = crate::utils::linking::night_of(FOUR_NIGHTS[0]);
        let (all, owner) = survey(&objects, &FOUR_NIGHTS);
        let detections: Vec<Detection> = all
            .into_iter()
            .filter(|d| {
                let early = d.night() - first_night < 3;
                early == (owner[&d.id] == 0)
            })
            .collect();
        let tracklets = survey_tracklets(&detections, &FOUR_NIGHTS);
        let cfg = survey_config(&tracklets);
        let by_id: HashMap<i64, &Detection> = detections.iter().map(|d| (d.id, d)).collect();
        let piece_of = |k: usize| -> Vec<usize> {
            (0..tracklets.len())
                .filter(|&m| owner[&tracklets[m].ids[0]] == k)
                .collect()
        };
        let pieces = vec![
            fitted_piece(&objects[0], piece_of(0), &tracklets, &by_id, &cfg),
            fitted_piece(&objects[1], piece_of(1), &tracklets, &by_id, &cfg),
        ];
        let members: Vec<Vec<usize>> = pieces.iter().map(sorted_members).collect();
        let nights: Vec<Vec<i64>> = members.iter().map(|m| nights_of(m, &tracklets)).collect();
        assert_eq!(
            merge_candidates(&pieces, &members, &nights, &tracklets, &cfg),
            vec![(0, 1)],
            "the neighbors should reach the joint fit"
        );
        let merged = merge_fragments(pieces, &tracklets, &by_id, &cfg);
        assert_eq!(merged.len(), 2, "different objects were joined");
    }

    #[test]
    fn test_does_not_link_unrelated_directions() {
        let el = ceres_like();
        let mut tracklets = vec![tracklet_for(&el, 2460010.0)];
        // Same night structure, opposite side of the sky.
        let mut other = tracklet_for(&el, 2460013.0);
        other.ra_ref = (other.ra_ref + 120.0).rem_euclid(360.0);
        tracklets.push(other);
        let cfg = LinkConfig {
            hypotheses: vec![Hypothesis {
                r_au: 2.7,
                rdot_au_per_day: 0.0,
            }],
            reference_jd: 2460011.5,
            ..LinkConfig::default()
        };
        assert!(link_tracklets(&tracklets, &[], &cfg).is_empty());
    }

    #[test]
    fn test_one_object_is_reported_once_across_a_hypothesis_grid() {
        let el = ceres_like();
        let jds = [2460010.0, 2460013.0, 2460017.0];
        let tracklets: Vec<Tracklet> = jds.iter().map(|&jd| tracklet_for(&el, jd)).collect();
        let truth_r = norm(&heliocentric_position(&el, jds[1]));
        // Several neighbouring distances all cluster this object.
        let hypotheses = (-2..=2)
            .map(|k| Hypothesis {
                r_au: truth_r + 0.02 * f64::from(k),
                rdot_au_per_day: 0.0,
            })
            .collect();
        let cfg = LinkConfig {
            hypotheses,
            reference_jd: jds[1],
            position_tol_au: 0.05,
            velocity_tol_au_per_day: 0.01,
            min_nights: 2,
            max_residual_arcsec: 2.0,
            site: ZTF,
            conics: Conics::Bound,
        };
        let tracks = link_tracklets(&tracklets, &[], &cfg);
        assert_eq!(tracks.len(), 1, "one object should yield one track");
        assert_eq!(tracks[0].members.len(), 3);
    }

    /// Where the give-up line sits against the fits it must spare.
    ///
    /// Every copy in [`small_survey`] whose fit passes the gate within the
    /// screening budget is run to [`GiveUp::for_gate`]'s check and must be
    /// comfortably below its line by then. The worst such fit sits near 22
    /// arcsec at the default 2 arcsec gate, against a line at 36; the margin
    /// asserted here is what stops the line being tightened until it abandons
    /// fits that would have passed.
    #[test]
    fn test_give_up_spares_every_fit_that_would_pass() {
        use crate::utils::orbit_fit::fit_orbit;

        let (detections, tracklets, _, cfg) = small_survey();
        let by_id: HashMap<i64, &Detection> = detections.iter().map(|d| (d.id, d)).collect();
        let give_up = GiveUp::for_gate(cfg.max_residual_arcsec);
        let line = give_up.above_arcsec;
        let mut passing = 0;
        let mut worst: f64 = 0.0;
        for copies in candidate_sets(&tracklets, &cfg) {
            let observations = observations_of(&copies[0], &tracklets, &by_id, &cfg.site);
            for copy in &copies {
                let fit = |iterations| {
                    fit_orbit(&observations, &copy.state, cfg.reference_jd, iterations)
                };
                let Some(full) = fit(SCREEN_ITERATIONS) else {
                    continue;
                };
                if full.rms_arcsec > cfg.max_residual_arcsec {
                    continue;
                }
                passing += 1;
                worst = worst.max(fit(give_up.after_iterations).unwrap().rms_arcsec);
            }
        }
        assert!(passing > 1000, "only {passing} passing fits to check");
        assert!(
            worst * 1.5 <= line,
            "a passing fit was at {worst:.1} arcsec after {} iterations, too \
             close to the give-up line at {line:.1}",
            give_up.after_iterations
        );
    }

    /// A set's reported residual is as good as fitting every copy of it would
    /// give, which is what linking did before it stopped fitting them all.
    ///
    /// Taking the first copy to pass, tightest cluster first, reported up to
    /// 1.8 arcsec where another copy of the same set fitted to 0.02: the
    /// tightest cluster is often at the wrong distance, and a short arc's fit
    /// keeps its seed's distance. That residual is persisted and ranks sets
    /// against each other, so it has to be the best the set supports.
    #[test]
    fn test_reported_residual_matches_fitting_every_copy() {
        use crate::utils::orbit_fit::fit_orbit;

        let (detections, tracklets, _, cfg) = small_survey();
        let by_id: HashMap<i64, &Detection> = detections.iter().map(|d| (d.id, d)).collect();
        let mut checked = 0;
        for copies in candidate_sets(&tracklets, &cfg) {
            let observations = observations_of(&copies[0], &tracklets, &by_id, &cfg.site);
            let every_copy = copies
                .iter()
                .filter_map(|copy| {
                    fit_orbit(
                        &observations,
                        &copy.state,
                        cfg.reference_jd,
                        SCREEN_ITERATIONS,
                    )
                })
                .map(|fit| fit.rms_arcsec)
                .filter(|&r| r <= cfg.max_residual_arcsec)
                .fold(f64::INFINITY, f64::min);
            let Some(track) = best_passing(copies, &tracklets, &by_id, &cfg) else {
                assert!(every_copy.is_infinite(), "a set some copy passes was lost");
                continue;
            };
            checked += 1;
            let reported = track.residual_arcsec.expect("fitted");
            assert!(
                reported <= every_copy + 0.1,
                "track {:?} reports {reported:.3} arcsec where fitting every copy \
                 gives {every_copy:.3}",
                track.members
            );
        }
        assert!(checked >= 8, "only {checked} sets passed");
    }

    /// THOR's fit gate, seeded as `find_tracklets` seeds it, with the give-up
    /// line at its looser poor-fit gate.
    ///
    /// THOR fits each cluster from the test orbit it formed around, a circular
    /// orbit at one of a few distances through the patch center, and keeps an
    /// object's best-fitting cluster. A seed at the wrong distance can still be
    /// hundreds of arcseconds out at the give-up check and pass by the end, so
    /// the line abandons some such fits; what must not change is the verdict on
    /// any object, which here holds with the line at half its height. Running
    /// passing fits on to convergence can only improve a verdict.
    #[test]
    fn test_thor_give_up_keeps_every_object_verdict() {
        use crate::utils::identify::predict_radec_from;
        use crate::utils::orbit_fit::{fit_orbit, fit_orbit_with, fit_within};

        // `find_tracklets` defaults: --max-residual, --max-poor-residual,
        // --thor-distances.
        let (good, poor) = (2.0, 10.0);
        let distances = [1.8, 2.2, 2.6, 3.0, 3.4];
        let verdict = |rms: f64| match rms {
            r if r <= good => 0,
            r if r <= poor => 1,
            _ => 2,
        };
        let half_line = GiveUp {
            above_arcsec: GiveUp::for_gate(poor).above_arcsec / 2.0,
            ..GiveUp::for_gate(poor)
        };

        let (detections, _, owner, cfg) = small_survey();
        let epoch = cfg.reference_jd;
        let mut judged = 0;
        for k in 0..SURVEY_OBJECTS {
            let observations: Vec<Observation> = detections
                .iter()
                .filter(|d| owner[&d.id] == k)
                .map(|d| Observation {
                    jd: d.jd,
                    ra: d.ra,
                    dec: d.dec,
                    site: ZTF,
                })
                .collect();
            let (ra, dec) = predict_radec_from(&survey_object(k), epoch, &ZTF);
            // The patch center is near the object, not on it.
            for offset in [0.0, 0.5, 1.0] {
                let seeds = test_orbits(ra + offset, dec + offset, epoch, &distances);
                let best = |fit: &dyn Fn(&State) -> Option<f64>| {
                    seeds
                        .iter()
                        .filter_map(|(seed, _)| fit(seed))
                        .map(verdict)
                        .min()
                        .unwrap_or(2)
                };
                let plain = best(&|seed| {
                    fit_orbit(&observations, seed, epoch, SCREEN_ITERATIONS).map(|f| f.rms_arcsec)
                });
                let tight = best(&|seed| {
                    fit_orbit_with(
                        &observations,
                        seed,
                        epoch,
                        SCREEN_ITERATIONS,
                        Some(half_line),
                        Conics::Bound,
                    )
                    .map(|f| f.rms_arcsec)
                });
                let gated = best(&|seed| {
                    fit_within(&observations, seed, epoch, poor, Conics::Bound)
                        .map(|f| f.rms_arcsec)
                });
                assert_eq!(
                    tight, plain,
                    "object {k} at offset {offset}: half the give-up line changes its verdict"
                );
                assert!(
                    gated <= plain,
                    "object {k} at offset {offset}: fit_within does worse than a plain fit"
                );
                judged += usize::from(plain < 2);
            }
        }
        assert!(judged >= 30, "only {judged} object fits passed a gate");
    }

    /// 2I/Borisov's orbit, JPL's elements: q 2.007 au, e 3.357, v_inf 32 km/s.
    fn borisov() -> OrbitalElements {
        let (q, e) = (2.006_548, 3.356_633);
        OrbitalElements {
            epoch_jd: 2458826.0536,
            a: q / (1.0 - e),
            e,
            incl: 44.0526,
            node: 308.1489,
            peri: 209.1243,
            mean_anomaly: 0.0,
            q,
            tp: 2458826.0536,
        }
    }

    /// Tracklets a week either side of the reference epoch propagate back to the hypothesis state.
    #[test]
    fn test_a_hypothesis_holds_at_the_reference_epoch() {
        for (el, mid, site) in [
            (
                OrbitalElements::elliptical(2460012.0, 2.5, 0.1, 5.0, 40.0, 60.0, 30.0),
                2460012.0,
                None,
            ),
            (
                OrbitalElements::elliptical(2460012.0, 1.3, 0.4, 8.0, 40.0, 60.0, 45.0),
                2460012.0,
                None,
            ),
            (
                OrbitalElements::elliptical(2461320.0, 2.5, 0.1, 5.0, 40.0, 60.0, 30.0),
                2461320.0,
                Some(ROMAN),
            ),
            (borisov(), 2458753.5, None),
        ] {
            let at = |jd: f64| heliocentric_position(&el, jd + TT_MINUS_UTC_DAYS);
            let (pos, a, b) = (at(mid), at(mid - 0.01), at(mid + 0.01));
            let vel = [
                (b[0] - a[0]) / 0.02,
                (b[1] - a[1]) / 0.02,
                (b[2] - a[2]) / 0.02,
            ];
            let h = Hypothesis {
                r_au: norm(&pos),
                rdot_au_per_day: dot(&pos, &vel) / norm(&pos),
            };
            for dt in [-7.0, -3.0, 3.0, 7.0] {
                let sight = Sight::of(&tracklet_from(&el, mid + dt, site));
                let back = sight
                    .state_under(&h, dt)
                    .and_then(|s| propagate(&s, mid + dt, mid))
                    .expect("a state");
                let off = norm(&[
                    back.pos[0] - pos[0],
                    back.pos[1] - pos[1],
                    back.pos[2] - pos[2],
                ]);
                assert!(off < 1e-4, "e = {} at {dt} days: {off:.1e} au off", el.e);
            }
        }
    }

    /// A Borisov-like object is linked whole only once unbound orbits are searched.
    #[test]
    fn test_an_interstellar_object_is_linked_on_a_hyperbola() {
        let nights = [2458746.70, 2458749.72, 2458753.68, 2458756.71, 2458760.69];
        let belt = OrbitalElements::elliptical(2458753.5, 2.6, 0.12, 8.0, 150.0, 70.0, 40.0);
        let (mut detections, mut owner) = survey(&[borisov(), belt], &nights);
        let mut seed: u64 = 7;
        let mut uniform = || {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (seed >> 11) as f64 / (1u64 << 53) as f64
        };
        // Movers seen on one night only, around where the interstellar object is.
        let around: Vec<(f64, f64)> = detections
            .iter()
            .filter(|d| owner[&d.id] == 0)
            .map(|d| (d.ra, d.dec))
            .collect();
        for (n, &start) in nights.iter().enumerate() {
            let (ra0, dec0) = around[2 * n];
            for k in 0..20 {
                let (ra, dec) = (
                    ra0 + 4.0 * (uniform() - 0.5),
                    dec0 + 4.0 * (uniform() - 0.5),
                );
                let (rate, angle) = (0.05 + 0.75 * uniform(), std::f64::consts::TAU * uniform());
                let jd = start + 0.02 * uniform();
                for visit in 0..2 {
                    let dt = 0.06 * visit as f64;
                    let id = 100_000 + (n * 1000 + k * 10 + visit) as i64;
                    owner.insert(id, 2 + n * 100 + k);
                    detections.push(Detection {
                        id,
                        jd: jd + dt,
                        ra: ra + rate * dt * angle.cos() / dec.to_radians().cos(),
                        dec: dec + rate * dt * angle.sin(),
                        mag: Some(19.0),
                        mag_err: Some(0.1),
                        band: Some('r'),
                        site: None,
                    });
                }
            }
        }
        let tracklets = survey_tracklets(&detections, &nights);
        let of = |k: usize| -> Vec<usize> {
            (0..tracklets.len())
                .filter(|&m| tracklets[m].ids.iter().all(|id| owner[id] == k))
                .collect()
        };
        assert_eq!(of(0).len(), nights.len(), "one tracklet a night");
        assert_eq!(of(1).len(), nights.len(), "one tracklet a night");
        assert!(
            tracklets.len() > 50,
            "the movers made {} tracklets",
            tracklets.len()
        );
        let whole = |tracks: &[Track], k: usize| -> Option<Track> {
            tracks.iter().find(|t| sorted_members(t) == of(k)).cloned()
        };

        let bound = survey_config(&tracklets);
        let tracks = link_tracklets(&tracklets, &detections, &bound);
        assert!(
            whole(&tracks, 0).is_none(),
            "a bound orbit fitted the whole interstellar arc"
        );
        assert!(tracks.iter().all(|t| is_bound(&t.state)));
        let belt_bound = whole(&tracks, 1).expect("the main-belt object is linked");

        let unbound =
            survey_config(&tracklets).with_conics(Conics::up_to(40.0 / KM_S_PER_AU_DAY, 0.5));
        let tracks = link_tracklets(&tracklets, &detections, &unbound);
        for track in &tracks {
            let objects = owners_of(track, &tracklets, &owner);
            assert_eq!(objects.len(), 1, "a track mixes objects {objects:?}");
        }
        let iso = whole(&tracks, 0).expect("the interstellar object is linked whole");
        let residual = iso.residual_arcsec.expect("fitted");
        let el = state_to_elements(&iso.state, unbound.reference_jd).expect("an orbit");
        assert!(residual < 0.1, "residual {residual}\"");
        assert!(
            el.e > 1.0 && (el.e - borisov().e).abs() < 0.1,
            "fitted e = {}",
            el.e
        );
        let belt_unbound = whole(&tracks, 1).expect("the main-belt object is still linked");
        assert!(is_bound(&belt_unbound.state));
        assert!(
            (belt_unbound.residual_arcsec.unwrap() - belt_bound.residual_arcsec.unwrap()).abs()
                < 0.01
        );
    }

    /// An unbound search keeps main-belt tracks on ellipses, even one a hyperbola fits as well.
    #[test]
    fn test_an_unbound_search_keeps_main_belt_objects_bound() {
        let nights = [2460005.70, 2460008.72, 2460012.68, 2460015.71, 2460018.69];
        let objects: Vec<OrbitalElements> = (0..SURVEY_OBJECTS).map(survey_object).collect();
        let (detections, _) = survey(&objects, &nights);
        let tracklets = survey_tracklets(&detections, &nights);
        let cfg = survey_config(&tracklets).with_conics(Conics::up_to(40.0 / KM_S_PER_AU_DAY, 0.5));
        let tracks = link_tracklets(&tracklets, &detections, &cfg);
        assert!(
            tracks.len() >= SURVEY_OBJECTS - 1,
            "only {} tracks",
            tracks.len()
        );
        for track in &tracks {
            assert!(
                is_bound(&track.state),
                "{:?} kept unbound at {:?}\"",
                track.members,
                track.residual_arcsec
            );
        }
    }

    /// One object seen in turn from Palomar and from Roman is one cluster.
    #[test]
    fn test_thor_joins_what_roman_and_the_ground_saw() {
        use crate::utils::discovery::{thor_clusters, ThorSearch};
        use crate::utils::identify::predict_radec_from;

        let el = OrbitalElements::elliptical(2461320.0, 2.6, 0.02, 3.0, 40.0, 60.0, 280.0);
        let detections: Vec<Detection> = (0..6)
            .map(|n| {
                let site = if n % 2 == 0 { ZTF } else { ROMAN };
                let jd = 2461317.75 + n as f64;
                let (ra, dec) = predict_radec_from(&el, jd, &site);
                Detection {
                    id: n,
                    jd,
                    ra,
                    dec,
                    mag: Some(19.0),
                    mag_err: Some(0.1),
                    band: Some('r'),
                    site: (n % 2 == 1).then_some(ROMAN),
                }
            })
            .collect();
        let found = thor_clusters(&detections, &ThorSearch::default());
        assert!(
            found
                .iter()
                .any(|(c, v)| c.ids.len() == 6 && v.residual().is_some_and(|r| r < 0.5)),
            "{found:?}"
        );
    }

    #[test]
    fn test_thor_recovers_an_interstellar_object_seen_once_a_night() {
        use crate::utils::discovery::{thor_clusters, ThorSearch};
        use crate::utils::identify::predict_radec_from;
        use crate::utils::tracks::BoundFit;

        let nights = [2458945.70, 2458946.71, 2458947.69, 2458948.72, 2458949.70];
        let mut detections: Vec<Detection> = nights
            .iter()
            .enumerate()
            .map(|(n, &jd)| {
                let (ra, dec) = predict_radec_from(&borisov(), jd, &ZTF);
                Detection {
                    id: n as i64,
                    jd,
                    ra,
                    dec,
                    mag: Some(19.0),
                    mag_err: Some(0.1),
                    band: Some('r'),
                    site: None,
                }
            })
            .collect();
        let iso: Vec<i64> = detections.iter().map(|d| d.id).collect();
        let (ra0, dec0) = (detections[2].ra, detections[2].dec);
        let mut seed: u64 = 7;
        let mut uniform = || {
            seed = seed
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (seed >> 11) as f64 / (1u64 << 53) as f64
        };
        for (n, &jd) in nights.iter().enumerate() {
            for k in 0..6 {
                let dec = dec0 + 2.0 * (uniform() - 0.5);
                detections.push(Detection {
                    id: 1000 + (10 * n + k) as i64,
                    jd: jd + 0.02 * uniform(),
                    ra: ra0 + 2.0 * (uniform() - 0.5) / dec.to_radians().cos(),
                    dec,
                    mag: Some(19.0),
                    mag_err: Some(0.1),
                    band: Some('r'),
                    site: None,
                });
            }
        }

        let bound = thor_clusters(&detections, &ThorSearch::default());
        assert!(
            bound
                .iter()
                .all(|(c, v)| v.0 != BoundFit::Good || c.ids.iter().all(|id| !iso.contains(id))),
            "a bound orbit fitted the interstellar object: {bound:?}"
        );

        let unbound = thor_clusters(
            &detections,
            &ThorSearch {
                conics: Conics::up_to(40.0 / KM_S_PER_AU_DAY, 0.5),
                ..ThorSearch::default()
            },
        );
        for (c, _) in &unbound {
            let ours = c.ids.iter().filter(|id| iso.contains(id)).count();
            assert!(
                ours == 0 || ours == c.ids.len(),
                "a cluster mixes objects {c:?}"
            );
        }
        let (_, verdict) = unbound
            .iter()
            .find(|(c, _)| c.ids == iso)
            .expect("the interstellar object is recovered whole");
        assert_eq!(verdict.0, BoundFit::Good, "{verdict:?}");
        let orbit = verdict.2.expect("an orbit is stored");
        let el = state_to_elements(
            &State {
                pos: orbit.pos,
                vel: orbit.vel,
            },
            orbit.epoch_jd,
        )
        .expect("elements");
        assert!(
            el.e > 1.0 && (el.e - borisov().e).abs() < 0.1,
            "fitted e = {}",
            el.e
        );
    }

    #[test]
    fn test_hypothesis_grid_spans_the_belt() {
        let grid = main_belt_hypotheses();
        assert!(grid.iter().any(|h| (h.r_au - 2.0).abs() < 0.11));
        assert!(grid.iter().any(|h| (h.r_au - 3.2).abs() < 0.11));
        assert!(grid.iter().any(|h| h.rdot_au_per_day > 0.0));
        assert!(grid.iter().any(|h| h.rdot_au_per_day < 0.0));
    }
}
