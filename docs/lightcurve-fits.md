# Arnett, temperature and kilonova fits

Every ZTF alert that BOOM enriches gets three light-curve fits computed on the
CPU with [`lightcurve-fitting`](https://github.com/boom-astro/lightcurve-fitting):
an Arnett model per band under `arnett_fit`, a blackbody temperature evolution
under `thermal_fit`, and a kilonova model under `kilonova_fit`. Like
[`villar_fit`](villar-fit.md), they are stored per alert, from the light curve
as it stood at that alert's epoch, and filters can use them.

The fits use the light curve the Villar fit uses (the alert's ZTF detections
and forced photometry up to its epoch, without negative-flux detections or
LSST points). The Arnett and temperature fits keep the points from 50 days
before to 100 days after its brightest point; the kilonova fit keeps the points
from the object's first alert on. Known asteroids and comets
(`properties.rock`) are not fitted, and their fields are `null`. Alerts
enriched before a fit was added lack its key.

## `arnett_fit`

One sub-document per band, `g`, `r` and `i`, each fitted on its own in flux:

```
s    = softplus(t - t0)
F(t) = A * (f * exp(-s / 8.8) + (1 - f) * exp(-s / 111.3)) * (1 - exp(-(s / tau_m)^2))
```

The first factor is the heating from ⁵⁶Ni (8.8 day e-folding) and ⁵⁶Co
(111.3 days) decay, the second the photon diffusion out of the ejecta.

| Field | Meaning | Unit |
| --- | --- | --- |
| `t0` / `t0_err` | Explosion time | JD / days |
| `tau_m` / `tau_m_err` | Diffusion timescale | days |
| `ni_fraction` / `ni_fraction_err` | `f`, the share of the heating from ⁵⁶Ni | |
| `mag_chi2` | χ² per point, in magnitude | |
| `n_points` | Points fitted in that band | |

Errors come from a Laplace approximation at the best fit. A band with fewer
than 5 points in the window, or whose fit did not converge, is `null`.

## `thermal_fit`

The colors of every band against a Gaussian process of a reference band (the
bluest of `u`, `g` and `r` with at least 5 points) are fitted with a blackbody
whose temperature evolves as

```
log10 T(t) = log_temp_start + cooling_rate * (t - t_start)
```

where `t_start` is the first point in the window.

| Field | Meaning | Unit |
| --- | --- | --- |
| `log_temp_start` / `log_temp_start_err` | Temperature at `t_start` | log10 K |
| `log_temp_latest` | Temperature at the last color point | log10 K |
| `cooling_rate` / `cooling_rate_err` | Slope of `log10 T` | dex per day |
| `chi2` | χ² per color point | |
| `n_color_obs` | Color points fitted | |
| `n_bands_used` | Bands besides the reference one | |

The errors are the spread of two optimizer restarts, so only a rough guide.
Every field but the two counts is `null` without a reference band or with
fewer than 3 color points.

## `kilonova_fit`

A single blackbody fitted to the `g`, `r` and `i` magnitudes together, with
luminosity and temperature evolving as

```
x        = log10(t - t_exp)
log10 L  = log_l1 + a1 * x + a2 * x^2
log10 T  = log_t1 - beta * x
```

so `log_t1` is the temperature one day after the explosion. Each band also
carries a fixed offset from a blackbody, learned from POSSIS kilonova models
(Bulla 2019), which also give a Gaussian prior on `a1`, `a2`, `log_t1` and
`beta`. The light curve is fitted twice, once held to the prior and once free;
`prior_cost` is how much the prior raises χ². It is near 0 for a light curve a
kilonova could produce and grows as the light curve departs from the models, as
it does for a supernova rising over a week.

The explosion time is free within 3 days before the first alert, and after the
last non-detection before it that is deeper than the first detection.

| Field | Meaning | Unit |
| --- | --- | --- |
| `prior_cost` | χ² increase from holding the fit to the prior | |
| `chi2` / `free_chi2` | χ² per point, with and without the prior | |
| `t_exp` | Explosion time | JD |
| `a1`, `a2` | Luminosity evolution | |
| `log_t1` / `free_log_t1` | Temperature one day after `t_exp`, with and without the prior | log10 K |
| `beta` / `free_beta` | Cooling index, T ∝ (t − t_exp)^−beta, with and without the prior | |
| `t_peak_bol` | Peak of the bolometric luminosity after `t_exp`, `null` if it has none | days |
| `last_nondetection` | The non-detection that bounds `t_exp`, if any | JD |
| `n_points` | Points fitted | |
| `n_bands` | Bands fitted | |

Every field but `t_peak_bol` and `last_nondetection` is the prior-held fit's
unless marked free. A kilonova fades below ZTF's limits within about 10 days, so
`kilonova_fit` is `null` for an alert more than 10 days after the object's first
alert, and for a light curve with fewer than 3 points. The luminosity scale
`log_l1` is left out: without a distance it only restates how bright the source
appears.

## In a filter

A `null` field matches no comparison, so alerts without a fit drop out:

```js
{ "$match": {
    "arnett_fit.r.tau_m": { "$gt": 10, "$lt": 30 },
    "arnett_fit.r.mag_chi2": { "$lt": 5 },
    "thermal_fit.log_temp_latest": { "$gt": 4 }
} }
```

and for kilonova candidates:

```js
{ "$match": {
    "kilonova_fit.prior_cost": { "$lt": 5 },
    "kilonova_fit.n_bands": { "$gte": 2 },
    "kilonova_fit.n_points": { "$gte": 4 }
} }
```
