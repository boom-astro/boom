# Gaussian-process light-curve fits

Every ZTF alert that BOOM enriches gets a multi-band Gaussian-process (GP) fit
of its light curve, stored under the `gp_fit` key. Where the
[Villar fit](villar-fit.md) assumes a supernova-shaped model, the GP assumes
almost no shape at all. It reports what the smoothed light curve actually did,
per band: when and how bright it peaked, how fast it rose and faded, and how
wide it was at half maximum, each with an uncertainty.

The fit is made with [`rust-gp`](https://github.com/frenbox/rust-gp). It runs on
the CPU, so unlike `villar_fit` it is present on every deployment, GPU or not.

## Quick reference

Keys are flat, one per field and band, suffixed `_g`, `_r` or `_i`:
`gp_fit.peak_mag_r`, `gp_fit.fwhm_err_g`.

| Field | Meaning | Unit |
| --- | --- | --- |
| `peak_jd_<band>`, `peak_jd_err_<band>` | Time of maximum flux | JD, days |
| `peak_mag_<band>`, `peak_mag_err_<band>` | Brightness at maximum | AB mag |
| `fwhm_<band>`, `fwhm_err_<band>` | Width at half maximum flux | days |
| `rise_rate_<band>`, `rise_rate_err_<band>` | Mean brightening rate from half maximum to peak | mag/day |
| `fade_rate_<band>`, `fade_rate_err_<band>` | Mean fading rate from peak to half maximum | mag/day |
| `n_detections_<band>` | Detections in this band the fit used | count |

And for the fit as a whole:

| Field | Meaning | Unit |
| --- | --- | --- |
| `reduced_chi2` | χ² of the detections about the fitted curve, per degree of freedom. Null unless at least one band has features | dimensionless |

That is 11 keys for each of the three bands plus 1 for the fit, 34 in all.
Every key is always written, as null where it has no value.

Half maximum is 0.753 mag (`2.5 log10 2`) below the peak, so
`rise_rate = 0.753 / t_rise`, where `t_rise` is the time from half maximum to
the peak, and likewise for `fade_rate`. `fwhm` is the sum of the two times.
Each `_err` is a robust 1σ, (p84 − p16) / 2, over 100 posterior draws of the
curve.

Fits are stored **per alert**, not per object, each computed from the light
curve as it stood at that alert's epoch. Use the latest `candid` for the most
complete one.

### Goodness of fit

`reduced_chi2` is defined as in `villar-pso`, over the detections left after
outlier clipping. Only the ratio is stored:

```
chi2         = Σ (y_i − f_i)² / (σ_i² + jitter²)
dof          = n_detections − Σ H_ii        (at least 1)
reduced_chi2 = chi2 / dof
```

`f_i` is the fitted curve at each detection, and `jitter` is a fitted white
noise that plays the part of Villar's `extra_sigma`. A GP has no fixed number
of parameters, since the curve itself bends to the data, so `dof` subtracts
its effective number, the trace of the smoother `H` that maps data to curve.
That trace is typically 4 to 12, so `dof` is not an integer.

Expect values below 1. Every detection's error is floored at 0.1 mag, and ZTF
points scatter less about a smooth curve than that. On the `rust-gp` reference
sources the median `reduced_chi2` is 0.47 (16–84%: 0.31–0.96), and few exceed
2; those that do are light curves with a feature the curve cannot follow, such
as a 2 mag drop in two days. Use it to rank fits, as with `villar_fit`, rather
than as a calibrated probability.

## The model

A zero-mean GP over flux, with a Matérn-3/2 kernel in time multiplied by a
squared-exponential kernel in wavelength, so the bands share information
without being forced into one shape. Time is warped so that the time scale can
grow after the rise: the rise keeps its detail while the slower decline and
sparse late points stay smooth. The features are read off the posterior mean
curve. The [rust-gp README](https://github.com/frenbox/rust-gp#readme) has the
kernel, priors and validation.

## What goes into the fit

The alert's `prv_candidates`, `prv_nondetections` and `fp_hists`, up to the
alert's own `jd`. Only ZTF photometry is fitted: a matched LSST object's
photometry is left out, and LSST alerts get no GP fit. The same cleaning
`rust-gp` applies when it loads a CSV is applied here:

- One point per exposure (time and band). Alert photometry wins over forced
  photometry for an exposure both report.
- Detections from difference images shallower than 19.0 mag (`diffmaglim`) are
  dropped.
- No detection is trusted to better than 0.1 mag.
- Non-detections enter as `flux = 0 ± f_lim/5`, the 1σ noise at that epoch,
  and only before the first or after the last detection. Inside that window
  they are usually failed subtractions. They are what pins down an unobserved
  rise.
- Detections more than 5σ from the leave-one-out prediction are clipped and
  the fit is redone, up to three times.

`rust-gp`'s other image-quality cuts, on `rb`, `fwhm` and `nbad`, are not
applied because the enrichment worker does not load those columns. A fit of
the same photometry made offline with those cuts can therefore differ slightly.

## When fields are null

- **`gp_fit` absent**: the alert was enriched before GP fits existed, or
  fitting failed for its whole batch.
- **Every key null**, `reduced_chi2` and `n_detections_<band>` included: the
  light curve was evaluated and not fitted, because it has fewer than five
  usable detections (the common case) or its detections span 500 days or more.
  Light curves that long are mostly persistent variables, which a zero-mean GP
  models poorly and which cost far more to fit. All 34 keys are still written,
  so the schema is the same whether or not a fit was made.
- **Every value in a band null**: `n_detections_<band>` is below three, or
  the brightest point of the band's curve is its first or last data point, so
  the true peak may lie outside the data. The second is the usual case for a
  source still brightening at its latest alert.
- **Everything null except `n_detections_<band>`**: the light curve was fitted,
  but no band has features, so `reduced_chi2` is withheld as well: a goodness
  of fit is only reported next to values it describes.
- **`rise_rate` or `fade_rate` null on its own**, with `fwhm`: the curve was
  not observed down to half maximum on that side. Nothing is extrapolated past
  a band's first or last data point.
- **An `_err` null with its value set**: too few posterior draws had a defined
  value to estimate a spread.

In a MongoDB query a range predicate never matches null, so
`{"gp_fit.fade_rate_r": {"$gt": 0.1}}` already excludes alerts without that
value. Inside `$expr` the opposite holds: null sorts below every number, so
`$lt` comparisons match it. Guard every field an `$expr` reads with
`{"$type": "double"}`, as the examples below do.
`{"gp_fit.reduced_chi2": {"$type": "double"}}` selects alerts with features in
at least one band, `{"gp_fit.n_detections_r": {"$type": "int"}}` every fitted
alert, and `{"gp_fit": {"$exists": false}}` alerts never evaluated.

## Querying

Fast faders, more than 0.1 mag/day in *r* (half maximum within 7.5 days of
peak), among fits the curve follows well:

```js
db.ZTF_alerts.find({
  "gp_fit.reduced_chi2": { $lt: 2 },
  "gp_fit.fade_rate_r":  { $gt: 0.1 }
})
```

Fast risers with a well-measured rise, more than 0.2 mag/day at 3σ:

```js
db.ZTF_alerts.find({
  "gp_fit.rise_rate_g":     { $type: "double" },
  "gp_fit.rise_rate_err_g": { $type: "double" },
  $expr: { $gt: [
    "$gp_fit.rise_rate_g",
    { $add: [0.2, { $multiply: [3, "$gp_fit.rise_rate_err_g"] }] }
  ] }
})
```

Blue at peak, *g − r* < −0.2:

```js
db.ZTF_alerts.find({
  "gp_fit.peak_mag_g": { $type: "double" },
  "gp_fit.peak_mag_r": { $type: "double" },
  $expr: { $lt: [
    { $subtract: ["$gp_fit.peak_mag_g", "$gp_fit.peak_mag_r"] },
    -0.2
  ] }
})
```

## Caveats

**Errors are conditional on the fitted GP parameters.** The time scale is
fitted, not marginalized over, so uncertainties are somewhat optimistic for
sparse light curves.

**Non-detections are approximate.** Entering a limit as `0 ± f_lim/5` ignores
that the flux was only *below* the limit. A source just under it pulls the
curve slightly low, so rises inferred from limits come out a little fast.

**Bumps toward clusters.** With no parametric shape, the curve can bend toward
a group of points sitting above or below their neighbors, which a Villar fit
would smooth over.

## Source

| What | Where |
| --- | --- |
| Model, fitting, features | [`rust-gp`](https://github.com/frenbox/rust-gp) |
| Cleaning and stored keys | [`src/utils/gp_fit.rs`](https://github.com/boom-astro/boom/blob/main/src/utils/gp_fit.rs) |
| Input assembly and Mongo writes | [`src/enrichment/ztf.rs`](https://github.com/boom-astro/boom/blob/main/src/enrichment/ztf.rs) |
