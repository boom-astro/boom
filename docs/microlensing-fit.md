# Microlensing fits

Roman, JWST and ZTFSKYDIFF alerts in the Galactic plane get a point-source point-lens
microlensing fit under `microlensing_fit`, computed on the CPU with
[`lightcurve-fitting`](https://github.com/boom-astro/lightcurve-fitting)'s
`fit_pspl`. It is stored per alert, from the light curve as it stood at that
alert's epoch, and filters can use it. ZTF and LSST alerts are not fit.

The parameters follow [BAGLE](https://github.com/MovingUniverseLab/BAGLE_Microlensing)'s
`PSPL_Phot_Par_Param1` ([Lu et al. 2025](https://arxiv.org/abs/2512.03364)),
including its Solar System barycentric frame for `t0` and the parallax vector,
so a fit can seed BAGLE or another sampler with the same model.

## What is fitted

The alert's signed difference fluxes (`psfFlux`, nJy): its detections, then
its forced photometry, up to its epoch, one point per exposure. Each band is a separate data set with its own source and blend
flux:

```
u(t) = |u0| û0 + τ π̂E − |πE| P(t),   τ = (t − t0) / tE
A(u) = (u² + 2) / (u √(u² + 4))
F(t) = source_flux · A(t) + blend_flux
```

`P(t)` is the observer's barycentric position from JPL DE440s, negated and
projected onto East and North at the alert, in AU. The observer is the
Sun–Earth L2 point, taken as Earth plus 0.01 AU away from the Sun; Roman's
halo orbit about L2 is ignored. The kernel is the one the
orbit tasks use (`utils::nbody::load_planets`): workers download it on first
start, and fit without parallax if it is unavailable.

An alert is fit only if:

- it lies within 20° of the Galactic plane,
- it has at least 10 difference-flux points, and
- at least 3 of them are 5σ detections.

Otherwise the field is `null`. Parallax is fit only when the fit without it
beats a flat light curve by Δχ² ≥ 25, and kept only when it lowers χ² by a
further 13.8 (99.9% confidence for its two parameters), times the reduced χ² when that
exceeds 1.

With parallax, `t0` and `u0_amp` describe the closest approach as seen from the
barycenter, so they can differ widely from the peak the observer sees;
`peak_magnification` is the observed one. Without parallax there is no such
difference.

## `microlensing_fit`

| Field | Meaning | Unit |
| --- | --- | --- |
| `t0` / `t0_err` | Closest approach, barycentric frame with parallax | JD (BAGLE uses MJD) / days |
| `u0_amp` / `u0_amp_err` | Impact parameter; its sign follows BAGLE only with parallax | Einstein radii |
| `tE` / `tE_err` | Einstein crossing time | days |
| `piE_E`, `piE_N` / `_err` | Microlensing parallax, East and North; 0 without parallax | |
| `parallax` | Whether πE was kept | |
| `observer` | `L2`, BAGLE's `obsLocation` | |
| `peak_magnification` | At closest approach as the observer sees it; A(\|`u0_amp`\|) only without parallax | |
| `chi2`, `reduced_chi2` | Of the fit | |
| `chi2_no_parallax` | Of the fit without parallax; equal to `chi2` when `parallax` is false | |
| `chi2_flat` / `delta_chi2` | Of a constant flux per band / its excess over `chi2` | |
| `n_points` | Points fitted | |
| `max_outlier_run` | Longest run in time of same-sign residuals beyond 3σ | points |
| `bands` | One entry per band, below | |

Each `bands` entry has `band`, `source_flux` / `source_flux_err` (nJy),
`source_mag` (AB, BAGLE's `mag_src`), `blend_flux` / `blend_flux_err` (nJy,
relative to the reference image) and `n_points`. BAGLE's
`b_sff = source_flux / (source_flux + blend_flux + reference flux)` needs the
reference flux, which difference photometry does not carry.

Errors come from the Fisher matrix, scaled up by the reduced χ² when it exceeds
1. Near the ecliptic, where the bulge is, the solution with the other sign of
`u0_amp` and of the parallax component perpendicular to the ecliptic fits
about as well. The fit keeps whichever is lower in χ², so sample both before
reading the sign.

## In a filter

```js
{ "$match": {
    "microlensing_fit.delta_chi2": { "$gt": 200 },
    "microlensing_fit.reduced_chi2": { "$lt": 2 },
    "microlensing_fit.tE": { "$gt": 100 },
    "microlensing_fit.max_outlier_run": { "$lt": 3 }
} }
```

finds long, clean events (black-hole candidates), and
`"microlensing_fit.max_outlier_run": { "$gte": 4 }` picks events deviating from
a point lens, such as planetary or binary-lens anomalies.

The fit takes about 13 ms without parallax and 33 ms with it on 1,700 points
(M1 Max), with its seeds spread over the Rayon pool.
