//! Where telescopes that orbit the Sun with the Earth were, from JPL Horizons.
//!
//! `scripts/update_spacecraft_orbits.py` writes the tables.

use crate::utils::sso_geometry::{Site, JWST, ROMAN, TT_MINUS_UTC_DAYS};
use std::sync::LazyLock;

const AU_KM: f64 = 149_597_870.7;

struct Epoch {
    jd: f64,
    /// Equatorial, au from the center of the Earth.
    position: [f64; 3],
    /// au per day.
    velocity: [f64; 3],
}

struct Orbit {
    mpc_code: &'static str,
    /// Between epochs, except where the table skips some.
    step_days: f64,
    epochs: Vec<Epoch>,
}

static ORBITS: LazyLock<[Orbit; 2]> = LazyLock::new(|| {
    [
        orbit(ROMAN.mpc_code, include_str!("roman_orbit.txt")),
        orbit(JWST.mpc_code, include_str!("jwst_orbit.txt")),
    ]
});

fn orbit(mpc_code: &'static str, table: &str) -> Orbit {
    let epochs: Vec<Epoch> = table
        .lines()
        .filter(|line| !line.starts_with('#'))
        .filter_map(|line| {
            let row: Vec<f64> = line.split(',').map_while(|v| v.parse().ok()).collect();
            let [jd, x, y, z, vx, vy, vz] = row[..] else {
                return None;
            };
            Some(Epoch {
                jd,
                position: [x, y, z].map(|v| v / AU_KM),
                velocity: [vx, vy, vz].map(|v| v * 86_400.0 / AU_KM),
            })
        })
        .collect();
    Orbit {
        mpc_code,
        step_days: epochs
            .windows(2)
            .map(|rows| rows[1].jd - rows[0].jd)
            .fold(f64::INFINITY, f64::min),
        epochs,
    }
}

/// The MPC code of `site` if it is a telescope in space.
pub fn code(site: Option<&Site>) -> Option<&'static str> {
    let site = site?;
    ORBITS
        .iter()
        .map(|orbit| orbit.mpc_code)
        .find(|code| *code == site.mpc_code)
}

/// Equatorial position from the center of the Earth at `jd` (UTC), au.
/// `None` for a site on the ground, outside the table and where it skips epochs.
pub fn geocentric(mpc_code: &str, jd: f64) -> Option<[f64; 3]> {
    let orbit = ORBITS.iter().find(|orbit| orbit.mpc_code == mpc_code)?;
    let jd = jd + TT_MINUS_UTC_DAYS;
    let next = orbit.epochs.partition_point(|epoch| epoch.jd <= jd);
    let (a, b) = (
        orbit.epochs.get(next.checked_sub(1)?)?,
        orbit.epochs.get(next)?,
    );
    let step = b.jd - a.jd;
    if step > orbit.step_days {
        return None;
    }
    let s = (jd - a.jd) / step;
    let r = 1.0 - s;
    Some(std::array::from_fn(|k| {
        r * r * ((1.0 + 2.0 * s) * a.position[k] + s * step * a.velocity[k])
            + s * s * ((1.0 + 2.0 * r) * b.position[k] - r * step * b.velocity[k])
    }))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::utils::sso_geometry::norm;

    /// The position in the header of r0108301001001001001_0001_wfi01_f146, less
    /// that of the Earth from ERFA.
    #[test]
    fn agrees_with_the_position_in_an_image() {
        let image = [1_329_759.2, -299_514.6, -342_128.9];
        let table = geocentric(ROMAN.mpc_code, 2_461_314.181_944_44).unwrap();
        for (table, image) in table.iter().zip(image) {
            assert!((table * AU_KM - image).abs() < 10.0, "{table} {image}");
        }
    }

    #[test]
    fn stays_near_the_second_lagrange_point() {
        for orbit in ORBITS.iter() {
            let (code, epochs) = (orbit.mpc_code, &orbit.epochs);
            let (first, last) = (epochs[0].jd, epochs[epochs.len() - 1].jd);
            for rows in epochs.windows(2).filter(|rows| rows[0].jd > first + 30.0) {
                let jd = (rows[0].jd + rows[1].jd) / 2.0;
                let position = geocentric(code, jd);
                if rows[1].jd - rows[0].jd > orbit.step_days {
                    assert_eq!(position, None, "{jd} is in a gap");
                    continue;
                }
                let distance = norm(&position.unwrap()) * AU_KM;
                assert!((1.0e6..2.0e6).contains(&distance), "{distance} km at {jd}");
            }
            assert_eq!(geocentric(code, first - 1.0), None);
            assert_eq!(geocentric(code, last + 1.0), None);
        }
    }
}
