/// Gamma(0.75), the normalisation of the offset likelihood.
const GAMMA_0_75: f64 = 1.2254167024651776;

/// Value at a fractional offset of exactly zero, where the Gamma(a < 1) density
/// diverges. Large but finite, so the posterior total stays finite.
const OFFSET_LIKELIHOOD_AT_ZERO: f64 = 1e6;

/// Default exponent of the offset likelihood, x^(-alpha).
pub const OFFSET_ALPHA: f64 = 0.25;
/// Default scale of the offset likelihood, in units of the directional light radius.
pub const OFFSET_SCALE: f64 = 1.0;

/// Gamma(a = 0.75) density of the fractional offset: x^(-0.25) exp(-x) / Γ(0.75).
pub fn offset_likelihood(fractional_offset: f64) -> f64 {
    offset_likelihood_with(fractional_offset, OFFSET_ALPHA, OFFSET_SCALE)
}

/// Gamma density of the fractional offset with shape `1 - alpha` and the given
/// scale: x^(-alpha) exp(-x / scale) / (Γ(1 - alpha) scale^(1 - alpha)).
/// `alpha = 0.25`, `scale = 1.0` is `offset_likelihood`. `alpha` must be below 1
/// and `scale` positive; anything else gives 0.
pub fn offset_likelihood_with(fractional_offset: f64, alpha: f64, scale: f64) -> f64 {
    let shape = 1.0 - alpha;
    if !fractional_offset.is_finite()
        || fractional_offset < 0.0
        || !shape.is_finite()
        || shape <= 0.0
        || !scale.is_finite()
        || scale <= 0.0
    {
        return 0.0;
    }
    if fractional_offset == 0.0 {
        // The density diverges for shape < 1, is 1/scale for shape = 1 and vanishes above.
        return if shape < 1.0 {
            OFFSET_LIKELIHOOD_AT_ZERO
        } else if shape == 1.0 {
            1.0 / scale
        } else {
            0.0
        };
    }
    fractional_offset.powf(-alpha) * (-fractional_offset / scale).exp()
        / (gamma(shape) * scale.powf(shape))
}

/// Γ(x) for x > 0. Exact for the default shape, Lanczos (g = 7) otherwise.
fn gamma(x: f64) -> f64 {
    if x == 0.75 {
        return GAMMA_0_75;
    }
    ln_gamma(x).exp()
}

fn ln_gamma(x: f64) -> f64 {
    const G: f64 = 7.0;
    const COEF: [f64; 9] = [
        0.999_999_999_999_809_9,
        676.520_368_121_885_1,
        -1_259.139_216_722_402_8,
        771.323_428_777_653_1,
        -176.615_029_162_140_6,
        12.507_343_278_686_905,
        -0.138_571_095_265_720_12,
        9.984_369_578_019_572e-6,
        1.505_632_735_149_311_6e-7,
    ];
    if x < 0.5 {
        // Reflection: Γ(x) Γ(1 - x) = π / sin(π x).
        return (std::f64::consts::PI / (std::f64::consts::PI * x).sin()).ln() - ln_gamma(1.0 - x);
    }
    let x = x - 1.0;
    let mut a = COEF[0];
    let t = x + G + 0.5;
    for (i, c) in COEF.iter().enumerate().skip(1) {
        a += c / (x + i as f64);
    }
    0.5 * (2.0 * std::f64::consts::PI).ln() + (x + 0.5) * t.ln() - t + a.ln()
}

/// Not implemented: returns 1.0, so `use_absmag` does not affect ranking.
pub fn absmag_likelihood(_mag: Option<f64>, _mag_err: Option<f64>, _redshift: Option<f64>) -> f64 {
    1.0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_offset_likelihood_zero() {
        assert_close!(offset_likelihood(0.0), OFFSET_LIKELIHOOD_AT_ZERO);
    }

    #[test]
    fn test_offset_likelihood_decreasing() {
        let l1 = offset_likelihood(0.1);
        let l2 = offset_likelihood(1.0);
        let l3 = offset_likelihood(5.0);
        assert!(l1 > l2);
        assert!(l2 > l3);
    }

    #[test]
    fn test_offset_likelihood_at_one() {
        let expected = (-1.0_f64).exp() / GAMMA_0_75;
        assert_close!(offset_likelihood(1.0), expected, epsilon = 1e-10);
    }

    #[test]
    fn test_gamma_matches_known_values() {
        assert_close!(gamma(0.75), GAMMA_0_75);
        assert_close!(ln_gamma(0.75).exp(), GAMMA_0_75, epsilon = 1e-12);
        assert_close!(gamma(1.0), 1.0, epsilon = 1e-12);
        assert_close!(gamma(5.0), 24.0, epsilon = 1e-9);
        assert_close!(gamma(0.5), std::f64::consts::PI.sqrt(), epsilon = 1e-12);
        assert_close!(
            gamma(1.5),
            0.5 * std::f64::consts::PI.sqrt(),
            epsilon = 1e-12
        );
    }

    #[test]
    fn test_offset_likelihood_with_defaults_is_the_default() {
        for x in [0.0, 0.01, 0.3, 1.0, 4.0, 9.9] {
            assert_eq!(
                offset_likelihood_with(x, OFFSET_ALPHA, OFFSET_SCALE),
                offset_likelihood(x)
            );
        }
    }

    #[test]
    fn test_offset_likelihood_with_is_a_density() {
        for (alpha, scale) in [(0.25, 1.0), (0.05, 2.0), (-0.1, 3.5), (0.0, 1.0)] {
            // Midpoint rule from 0, where the x^(-alpha) singularity is integrable.
            let n = 400_000;
            let top = 60.0 * scale;
            let dx = top / n as f64;
            let total: f64 = (0..n)
                .map(|i| offset_likelihood_with((i as f64 + 0.5) * dx, alpha, scale) * dx)
                .sum();
            assert_close!(total, 1.0, epsilon = 2e-3);
        }
    }

    #[test]
    fn test_offset_likelihood_with_scale_widens_the_tail() {
        assert!(offset_likelihood_with(3.0, 0.25, 2.0) > offset_likelihood_with(3.0, 0.25, 1.0));
    }

    #[test]
    fn test_offset_likelihood_with_rejects_bad_parameters() {
        assert_close!(offset_likelihood_with(1.0, 1.0, 1.0), 0.0);
        assert_close!(offset_likelihood_with(1.0, 0.25, 0.0), 0.0);
        assert_close!(offset_likelihood_with(1.0, f64::NAN, 1.0), 0.0);
    }

    #[test]
    fn test_offset_likelihood_with_at_zero_by_shape() {
        assert_close!(
            offset_likelihood_with(0.0, 0.25, 1.0),
            OFFSET_LIKELIHOOD_AT_ZERO
        );
        assert_close!(offset_likelihood_with(0.0, 0.0, 2.0), 0.5);
        assert_close!(offset_likelihood_with(0.0, -0.5, 1.0), 0.0);
    }

    #[test]
    fn test_offset_likelihood_rejects_bad_input() {
        assert_close!(offset_likelihood(-1.0), 0.0);
        assert_close!(offset_likelihood(f64::NAN), 0.0);
        assert_close!(offset_likelihood(f64::INFINITY), 0.0);
    }
}
