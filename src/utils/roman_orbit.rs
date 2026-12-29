//! Where the Roman Space Telescope was, from JPL Horizons.
//!
//! `scripts/update_roman_orbit.py` writes the table.

use crate::utils::sso_geometry::TT_MINUS_UTC_DAYS;
use std::sync::LazyLock;

const AU_KM: f64 = 149_597_870.7;
/// As in `scripts/update_roman_orbit.py`.
const STEP_DAYS: f64 = 2.0;

struct Epoch {
    jd: f64,
    /// Equatorial, au from the center of the Earth.
    position: [f64; 3],
    /// au per day.
    velocity: [f64; 3],
}

static ORBIT: LazyLock<Vec<Epoch>> = LazyLock::new(|| {
    include_str!("roman_orbit.txt")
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
        .collect()
});

/// Equatorial position from the center of the Earth at `jd` (UTC), au.
/// `None` outside the table and where it skips epochs.
pub fn geocentric(jd: f64) -> Option<[f64; 3]> {
    let jd = jd + TT_MINUS_UTC_DAYS;
    let next = ORBIT.partition_point(|epoch| epoch.jd <= jd);
    let (a, b) = (ORBIT.get(next.checked_sub(1)?)?, ORBIT.get(next)?);
    let step = b.jd - a.jd;
    if step > STEP_DAYS {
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
        let table = geocentric(2_461_314.181_944_44).unwrap();
        for (table, image) in table.iter().zip(image) {
            assert!((table * AU_KM - image).abs() < 10.0, "{table} {image}");
        }
    }

    #[test]
    fn stays_near_the_second_lagrange_point() {
        let (first, last) = (ORBIT[0].jd, ORBIT[ORBIT.len() - 1].jd);
        for rows in ORBIT.windows(2).filter(|rows| rows[0].jd > first + 30.0) {
            let jd = (rows[0].jd + rows[1].jd) / 2.0;
            let position = geocentric(jd);
            if rows[1].jd - rows[0].jd > STEP_DAYS {
                assert_eq!(position, None, "{jd} is in a gap");
                continue;
            }
            let distance = norm(&position.unwrap()) * AU_KM;
            assert!((1.0e6..2.0e6).contains(&distance), "{distance} km at {jd}");
        }
        assert_eq!(geocentric(first - 1.0), None);
        assert_eq!(geocentric(last + 1.0), None);
    }
}
