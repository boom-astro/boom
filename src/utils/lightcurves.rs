use crate::utils::enums::Survey;
use crate::utils::outburst::{
    outburst_statistic, same_band_statistic, window_scatter, Point, DEFAULT_G12,
};
use crate::utils::phase_curve::{deviation, PhaseCurve};
use apache_avro_derive::AvroSchema;
use apache_avro_macros::serdavro;
use mongodb::bson::doc;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

pub const ZP_AB: f32 = 8.90; // Zero point for AB magnitude
pub const SNT: f32 = 3.0; // Signal-to-noise threshold for detection
const FACTOR: f32 = 1.0857362047581294; // where 1.0857362047581294 = 2.5 / np.log(10)

// now survey-specific values:
pub const ZTF_ZP: f32 = ZP_AB + 22.5;
pub const LSST_ZP_AB_NJY: f32 = ZP_AB + 22.5; // ZP + nJy to Jy conversion factor, as 2.5 * log10(1e9) = 22.5
pub const ROMAN_ZP_AB_NJY: f32 = ZP_AB + 22.5;

pub fn flux2mag(flux: f32, flux_err: f32, zp: f32) -> (f32, f32) {
    let mag = -2.5 * (flux).log10() + zp;
    let sigma = (2.5 / 10.0_f32.ln()) * (flux_err / flux);

    (mag, sigma)
}

pub fn fluxerr2diffmaglim(flux_err: f32, zp: f32) -> f32 {
    -2.5 * (5.0 * flux_err).log10() + zp
}

pub fn mag2flux(mag: f32, mag_err: f32, zp: f32) -> (f32, f32) {
    let flux = 10.0_f32.powf(-0.4 * (mag - zp));
    let fluxerr = mag_err / FACTOR * flux;
    (flux, fluxerr)
}

pub fn diffmaglim2fluxerr(diffmaglim: f32, zp: f32) -> f32 {
    10.0_f32.powf((diffmaglim - zp) / -2.5) / 5.0
}

#[apache_avro_macros::serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, Eq, Hash, PartialOrd, Ord, ToSchema)]
pub enum Band {
    #[serde(rename = "g", alias = "ZTF_g")]
    G,
    #[serde(rename = "r", alias = "ZTF_r")]
    R,
    #[serde(rename = "i", alias = "ZTF_i")]
    I,
    #[serde(rename = "z")]
    Z,
    #[serde(rename = "y")]
    Y,
    #[serde(rename = "u")]
    U,
    // Near-infrared bands (e.g. WINTER: fid 1=Y, 2=J, 3=H)
    #[serde(rename = "j")]
    J,
    #[serde(rename = "h")]
    H,
    #[serde(rename = "k")]
    K,
    #[serde(rename = "F062")]
    F062,
    #[serde(rename = "F087")]
    F087,
    #[serde(rename = "F106")]
    F106,
    #[serde(rename = "F129")]
    F129,
    #[serde(rename = "F146", alias = "W146")]
    F146,
    #[serde(rename = "F158")]
    F158,
    #[serde(rename = "F184")]
    F184,
    #[serde(rename = "F213")]
    F213,
    // JWST: NIRCam, then MIRI
    F070W,
    F090W,
    F115W,
    F140M,
    F150W,
    F150W2,
    F162M,
    F164N,
    F182M,
    F187N,
    F200W,
    F210M,
    F212N,
    F250M,
    F277W,
    F300M,
    F322W2,
    F323N,
    F335M,
    F356W,
    F360M,
    F405N,
    F410M,
    F430M,
    F444W,
    F460M,
    F466N,
    F470N,
    F480M,
    F560W,
    F770W,
    F1000W,
    F1130W,
    F1280W,
    F1500W,
    F1800W,
    F2100W,
    F2550W,
}

impl std::fmt::Display for Band {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Band::G => write!(f, "g"),
            Band::R => write!(f, "r"),
            Band::I => write!(f, "i"),
            Band::Z => write!(f, "z"),
            Band::Y => write!(f, "y"),
            Band::U => write!(f, "u"),
            Band::J => write!(f, "j"),
            Band::H => write!(f, "h"),
            Band::K => write!(f, "k"),
            Band::F062 => write!(f, "F062"),
            Band::F087 => write!(f, "F087"),
            Band::F106 => write!(f, "F106"),
            Band::F129 => write!(f, "F129"),
            Band::F146 => write!(f, "F146"),
            Band::F158 => write!(f, "F158"),
            Band::F184 => write!(f, "F184"),
            Band::F213 => write!(f, "F213"),
            // JWST bands are written like their variants.
            jwst => write!(f, "{jwst:?}"),
        }
    }
}

#[derive(Debug, Clone, serde::Deserialize, serde::Serialize, AvroSchema)]
pub struct PhotometryMag {
    #[serde(alias = "jd")]
    pub time: f64,
    #[serde(alias = "magpsf")]
    pub mag: f32,
    #[serde(alias = "sigmapsf")]
    pub mag_err: f32,
    pub band: Band,
}

/// Quiescent gap separating detection episodes, days.
///
/// Set to favour recall: at 30 days 80% of known recurrers reach two episodes
/// against 10% of one-off transients, where 90 days gives 75% and 3%. Recorded
/// on every result, since a filter reading `n_episodes` cannot otherwise tell
/// which grouping produced it.
pub const EPISODE_GAP_DAYS: f64 = 30.0;

/// Both light-curve summaries from a single pass over the detections.
///
/// `forced` carries the JD and signed SNR of each forced epoch that reached the
/// detection threshold; the caller applies that test, since only it knows how its
/// survey records one.
///
/// The two are derived from the same points and are always wanted together, so
/// iterating once keeps the enrichment worker from walking a long light curve
/// twice.
pub fn summarise_detections<I, F>(
    points: I,
    forced: F,
    ref_jd: f64,
    gap_days: f64,
) -> (DetectionHistory, EpisodeHistory)
where
    I: IntoIterator<Item = (f64, Option<bool>)>,
    F: IntoIterator<Item = (f64, Option<f64>)>,
{
    let cutoff = ref_jd - 30.0;
    let mut detections = DetectionHistory::default();
    let mut positives: Vec<f64> = Vec::new();

    // Positive forced epochs widen the activity span and are counted, but are kept
    // out of the counts and episodes below, which filters already read.
    for (jd, snr) in forced {
        if jd > ref_jd || snr.is_some_and(|s| s < 0.0) {
            continue;
        }
        detections.n_forced_detections += 1;
        detections.span(jd);
        if snr.is_some_and(|s| s >= STATIONARY_MIN_FORCED_SNR) {
            detections.first_forced_jd = Some(detections.first_forced_jd.map_or(jd, |j| j.min(jd)));
        }
    }

    for (jd, is_negative) in points {
        if jd > ref_jd {
            continue;
        }
        let Some(is_negative) = is_negative else {
            continue;
        };
        detections.span(jd);
        detections.n_det += 1;
        let recent = jd >= cutoff;
        if is_negative {
            detections.n_neg += 1;
            if recent {
                detections.n_neg_30d += 1;
            }
            detections.first_neg_jd = Some(detections.first_neg_jd.map_or(jd, |j| j.min(jd)));
            detections.last_neg_jd = Some(detections.last_neg_jd.map_or(jd, |j| j.max(jd)));
        } else {
            detections.n_pos += 1;
            if recent {
                detections.n_pos_30d += 1;
            }
            positives.push(jd);
        }
    }

    detections.first_pos_jd = positives.iter().copied().reduce(f64::min);
    let mut nights: Vec<i64> = positives.iter().map(|jd| night_of(*jd)).collect();
    nights.sort_unstable();
    nights.dedup();
    detections.n_nights = nights.len() as i32;

    (
        detections,
        EpisodeHistory::from_positive_epochs(positives, gap_days),
    )
}

/// Nights split at 18:00 UTC, daytime at Palomar and in Chile.
fn night_of(jd: f64) -> i64 {
    (jd - 0.25).floor() as i64
}

/// Detection episodes in an object's light curve, for finding sources that
/// outburst more than once.
///
/// An episode is a run of positive detections separated from the next run by
/// more than [`EPISODE_GAP_DAYS`]. Recurrence is a statement about a whole
/// light curve, and filter pipelines are strictly per-alert, so it is computed
/// here alongside [`DetectionHistory`].
///
/// `n_episodes` measures when the object alerted, not when it was observed: a
/// night the survey skipped is indistinguishable from one it was quiet, so a
/// survey-wide outage adds an episode boundary to every densely sampled object
/// at once. It separates recurrence from one-off transients well, and does not
/// separate it from ordinary variability -- on 276 classified CVs, 80% of
/// recurrers and 10% of one-off transients pass `n_episodes >= 2`, against 93%
/// of variable stars, which a catalogue cross-match is what removes.
///
/// Gaps are quiescent intervals -- the end of one episode to the start of the
/// next -- which is the same quantity `gap_days` thresholds on. An orbital
/// period is that plus the episode's own duration, so comparing successive
/// gaps tracks a lengthening period only while episode durations are similar.
#[serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, Default, ToSchema)]
pub struct EpisodeHistory {
    /// Distinct detection episodes in the light curve.
    pub n_episodes: i32,
    /// The gap used to separate them, days.
    pub gap_days: f64,
    /// Quiescent gap between the two most recent episodes.
    pub last_gap_days: Option<f64>,
    /// Quiescent gap between the two episodes before those.
    pub prev_gap_days: Option<f64>,
    /// Longest quiescent gap between consecutive episodes.
    pub longest_quiet_days: Option<f64>,
    /// First detection of the earliest episode.
    pub first_episode_jd: Option<f64>,
    /// First detection of the most recent episode.
    pub last_episode_jd: Option<f64>,
}

impl EpisodeHistory {
    /// Group positive detections into episodes separated by more than `gap_days`.
    ///
    /// Takes the same `(jd, is_negative)` points as [`DetectionHistory`].
    /// Negative detections are excluded: a source that goes negative against its
    /// reference would otherwise manufacture episodes.
    pub fn from_points<I>(points: I, ref_jd: f64, gap_days: f64) -> Self
    where
        I: IntoIterator<Item = (f64, Option<bool>)>,
    {
        let jds: Vec<f64> = points
            .into_iter()
            .filter(|&(jd, is_negative)| jd <= ref_jd && is_negative == Some(false))
            .map(|(jd, _)| jd)
            .collect();
        Self::from_positive_epochs(jds, gap_days)
    }

    /// Group already-selected positive epochs, which need not be sorted.
    fn from_positive_epochs(mut jds: Vec<f64>, gap_days: f64) -> Self {
        jds.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));

        let mut out = EpisodeHistory {
            gap_days,
            ..Default::default()
        };
        let Some(&first) = jds.first() else {
            return out;
        };

        // Each episode as (start, end); a gap longer than `gap_days` starts a new one.
        let mut episodes: Vec<(f64, f64)> = vec![(first, first)];
        for &jd in jds.iter().skip(1) {
            let last = episodes.last_mut().expect("seeded above");
            if jd - last.1 > gap_days {
                episodes.push((jd, jd));
            } else {
                last.1 = jd;
            }
        }

        let gaps: Vec<f64> = episodes.windows(2).map(|w| w[1].0 - w[0].1).collect();

        out.n_episodes = episodes.len() as i32;
        out.first_episode_jd = Some(episodes[0].0);
        out.last_episode_jd = Some(episodes[episodes.len() - 1].0);
        out.last_gap_days = gaps.last().copied();
        out.prev_gap_days = (gaps.len() >= 2).then(|| gaps[gaps.len() - 2]);
        out.longest_quiet_days = gaps.iter().copied().fold(None, |acc: Option<f64>, g| {
            Some(acc.map_or(g, |a| a.max(g)))
        });
        out
    }
}

// TODO: avro serialization fail when we use skip_serializing_none,
// since the optional fields are not just None but simply missing
// (this needs to be fixed in the apache_avro-related crates)
// #[serde_as]
// #[skip_serializing_none]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, AvroSchema, ToSchema)]
pub struct BandRateProperties {
    /// Magnitudes per day, signed: `fading` positive, `rising` negative. An
    /// afterglow fades at one to two a day; a supernova near peak is flat.
    pub rate: f32,
    /// One-sigma uncertainty on `rate`, magnitudes per day.
    pub rate_error: f32,
    /// Chi-square of the fit. Exactly zero for a two-point fit, where the line
    /// passes through both points.
    ///
    /// `None` only on alerts enriched before this was reported; every fit
    /// computed since defines it. It is not defaulted to zero, because zero is a
    /// value a real two-point fit takes and the two must stay distinguishable.
    pub chi2: Option<f32>,
    /// Degrees of freedom, `nb_data - 2`. Zero for a two-point fit, which is
    /// what makes `red_chi2` undefined there. `None` on the same alerts `chi2`
    /// is, and for the same reason.
    pub dof: Option<i32>,
    /// Chi-square per degree of freedom, null when `dof` is zero: a two-point
    /// fit leaves nothing to test goodness of fit against. Null means "unknown",
    /// not "good" or "bad", and a range cut matches neither null nor absent --
    /// cut on `chi2`/`dof` to include sparse bands.
    pub red_chi2: Option<f32>,
    /// Points the fit used.
    pub nb_data: i32,
    /// Time those points span, days.
    pub dt: f32,
}

/// Window, in days before the object's latest detection, that `recent` covers.
///
/// The unbounded fit spans the whole light curve -- a median of ~1400 days in
/// production -- so its rate describes a line drawn across years rather than
/// what the object is doing now. Measured against real cadence, 7, 30 and 60 day
/// windows all yield a fittable band for about a tenth of alerts, so the exact
/// value matters far less than having a bound at all.
pub const RECENT_WINDOW_DAYS: f64 = 30.0;

pub const LAST_DAY_WINDOW_DAYS: f64 = 1.0;

/// The stored SNR is unsigned; the flux carries the sign.
pub fn signed_snr(snr: Option<f64>, flux: Option<f64>) -> Option<f64> {
    snr.map(|s| if flux.is_some_and(|f| f < 0.0) { -s } else { s })
}

fn window_properties(mags: &[&PhotometryMag], last_jd: f64, days: f64) -> Option<RecentProperties> {
    let cutoff = last_jd - days;
    let window: Vec<&PhotometryMag> = mags.iter().copied().filter(|m| m.time >= cutoff).collect();
    brightest_index(&window).map(|peak| {
        let (rising, fading) = fit_rising_and_fading(&window);
        RecentProperties {
            window_days: days as f32,
            nb_data: window.len() as i32,
            peak_jd: window[peak].time,
            peak_mag: window[peak].mag,
            rising,
            fading,
        }
    })
}

/// Fit one monotonic segment, returning `None` when it cannot support a line.
///
/// Rejects a segment whose spread sits inside its own error bars: a fit through
/// noise produces a confident-looking rate that means nothing.
fn fit_segment(segment: &[&PhotometryMag]) -> Option<BandRateProperties> {
    if segment.len() < 2 {
        return None;
    }
    let t0 = segment[0].time;
    if segment.last()?.time - t0 <= 0.01 {
        return None;
    }

    let mut time = Vec::with_capacity(segment.len());
    let mut mag = Vec::with_capacity(segment.len());
    let mut mag_err = Vec::with_capacity(segment.len());
    let (mut min_mag, mut min_mag_err) = (f32::INFINITY, f32::INFINITY);
    let (mut max_mag, mut max_mag_err) = (f32::NEG_INFINITY, f32::NEG_INFINITY);

    for m in segment {
        time.push((m.time - t0) as f32);
        mag.push(m.mag);
        mag_err.push(m.mag_err);
        if m.mag < min_mag {
            min_mag = m.mag;
            min_mag_err = m.mag_err;
        }
        if m.mag > max_mag {
            max_mag = m.mag;
            max_mag_err = m.mag_err;
        }
    }

    if min_mag + min_mag_err >= max_mag - max_mag_err {
        return None;
    }
    weighted_least_squares_centered(&time, &mag, &mag_err)
}

/// Index of the brightest (numerically smallest magnitude) point.
fn brightest_index(mags: &[&PhotometryMag]) -> Option<usize> {
    (!mags.is_empty()).then(|| {
        mags.iter().enumerate().fold(
            0,
            |best, (i, m)| if m.mag < mags[best].mag { i } else { best },
        )
    })
}

/// Split a band's points at its brightest and fit each side.
fn fit_rising_and_fading(
    mags: &[&PhotometryMag],
) -> (Option<BandRateProperties>, Option<BandRateProperties>) {
    let Some(peak) = brightest_index(mags) else {
        return (None, None);
    };
    (fit_segment(&mags[0..=peak]), fit_segment(&mags[peak..]))
}

/// Fits over the last 30 days ([`RECENT_WINDOW_DAYS`]) only.
///
/// Present whenever the window holds any detection, so "no recent data" (null)
/// stays distinguishable from "recent data that cannot be fit" (present, with
/// `rising` and `fading` null). Most objects in the alert stream are sampled too
/// sparsely for a windowed fit; that is a fact about the cadence, and reporting
/// it as absent is the honest outcome rather than a defect.
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, AvroSchema, ToSchema)]
pub struct RecentProperties {
    /// Width of the window in days, so a consumer need not assume the constant.
    pub window_days: f32,
    /// Detections inside the window.
    pub nb_data: i32,
    pub peak_jd: f64,
    pub peak_mag: f32,
    pub rising: Option<BandRateProperties>,
    pub fading: Option<BandRateProperties>,
}
// TODO: avro serialization fail when we use skip_serializing_none,
// since the optional fields are not just None but simply missing
// (this needs to be fixed in the apache_avro-related crates)
// #[serde_as]
// #[skip_serializing_none]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, AvroSchema, ToSchema)]
pub struct BandProperties {
    pub peak_jd: f64,
    /// Brightest magnitude seen, so a brighter peak is a smaller value.
    pub peak_mag: f32,
    pub peak_mag_err: f32,
    pub dt: f32,
    /// Fits over the whole light curve. The window is unbounded, so on an object
    /// with years of history these describe a line across all of it rather than
    /// current behaviour -- see `recent` for that.
    pub rising: Option<BandRateProperties>,
    pub fading: Option<BandRateProperties>,
    /// The same fits restricted to the last 30 days ([`RECENT_WINDOW_DAYS`]), or
    /// null when the window holds no detection in this band.
    pub recent: Option<RecentProperties>,
    /// Like `recent`, over the last day ([`LAST_DAY_WINDOW_DAYS`]).
    #[serde(default)]
    pub last_day: Option<RecentProperties>,
    #[serde(default)]
    pub nb_data: i32,
}

/// Morphological indicators of cometary activity, computed per survey but expressed
/// on one scale so a filter reads identically on ZTF and LSST.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    serde::Deserialize,
    serde::Serialize,
    AvroSchema,
    utoipa::ToSchema,
)]
#[serde(default)]
pub struct ActivityMetrics {
    /// Flux in the aperture beyond what a point source would put there, in
    /// magnitudes. Positive means extended. Cross-survey comparable because both
    /// sides reduce to a magnitude difference.
    ///
    /// Confounded by trailing: a fast mover smears during the exposure and looks
    /// extended. Use alongside `sso.sky_motion` rather than alone.
    ///
    /// Computed here only because the degenerate cases are batch-fatal in an
    /// aggregation: `$divide` by a zero flux and `$log10` of a negative one both
    /// abort the whole pipeline, and difference imaging produces such fluxes
    /// routinely. No threshold is applied — filters choose their own cut.
    pub aperture_excess: Option<f32>,
    /// Photometric outburst statistic for a moving object, `None` for anything
    /// else and for a mover with no usable earlier detection of its own.
    pub outburst: Option<Outburst>,
    pub morphology: Option<Morphology>,
}

/// How much brighter a moving object is than its own recent history, in sigma.
///
/// Every value compares the detection under test against an earlier detection of
/// the same object, both scaled to the test epoch's observing geometry with an
/// HG12 phase function. Positive means brighter than history.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    serde::Deserialize,
    serde::Serialize,
    AvroSchema,
    utoipa::ToSchema,
)]
#[serde(default)]
pub struct Outburst {
    /// Median over a 7 day window, colour corrected across bands.
    pub d7: Option<f32>,
    /// Median over 14 days.
    pub d14: Option<f32>,
    /// Median over 30 days.
    pub d30: Option<f32>,
    /// Per-point sigma against every earlier detection in the test point's own
    /// band, over the longest window above.
    ///
    /// Deliberately not the same quantity as the medians: with one band there is
    /// no colour term, which is what lets a value stand alone. Take a median of
    /// these to score any window that suits, and expect it to sit near but not on
    /// `d14` -- the medians carry a colour correction these do not.
    pub points: Vec<OutburstPoint>,
    /// Intrinsic variability used in every denominator above, magnitudes.
    ///
    /// From the object's fitted phase curve where it has one, otherwise from the
    /// window itself. Without it a bright, well measured asteroid reports its own
    /// rotation as a detection.
    pub scatter: Option<f32>,
    /// Sigma above the object's fitted phase curve, `None` without one.
    ///
    /// Unlike the medians this has no window: it compares against a baseline fitted
    /// over the whole archive, so it keeps registering activity that outlasts a
    /// month and would otherwise become the object's new normal. The medians catch
    /// the onset; this catches the state.
    pub baseline: Option<f32>,
}

impl Outburst {
    /// Score `test` against earlier detections of the same object.
    ///
    /// `history` pairs each earlier detection's epoch with its point, ascending,
    /// and must already be cut to the longest window. `None` when nothing in it
    /// is usable, which is the common case: most objects are seen once.
    pub fn from_history(
        history: &[(f64, Point)],
        test: Point,
        test_jd: f64,
        curve: Option<&PhaseCurve>,
    ) -> Option<Self> {
        let baseline = curve
            .and_then(|c| deviation(c, &test))
            .filter(|s| s.is_finite())
            .map(|s| s as f32);

        // A fitted slope describes this object; the default is the population
        // average standing in for one, so prefer the fit wherever there is one.
        let g12 = curve.map_or(DEFAULT_G12, |c| c.g12);

        if history.is_empty() {
            // A phase curve alone still scores the point, which is the whole
            // reason for having one: a first detection has no window.
            return baseline.map(|baseline| Outburst {
                baseline: Some(baseline),
                scatter: curve.map(|c| c.scatter as f32),
                ..Default::default()
            });
        }

        let mut all: Vec<Point> = history.iter().map(|(_, p)| *p).collect();
        all.push(test);

        // A fitted curve sees the whole archive; the window sees a month and
        // rarely a full rotation, so it is only a fallback.
        let scatter = match curve {
            Some(c) => c.scatter,
            None => window_scatter(&all, g12).unwrap_or(0.0),
        };

        let median_within = |days: f64| -> Option<f32> {
            let mut window: Vec<Point> = history
                .iter()
                .filter(|(jd, _)| *jd >= test_jd - days)
                .map(|(_, p)| *p)
                .collect();
            if window.is_empty() {
                return None;
            }
            window.push(test);
            let (_, median) = outburst_statistic(&window, g12, scatter).ok()?;
            (median as f32).is_finite().then_some(median as f32)
        };

        let points = same_band_statistic(&all, g12, scatter)
            .unwrap_or_default()
            .into_iter()
            .filter(|(_, sigma)| sigma.is_finite())
            .map(|(i, sigma)| OutburstPoint {
                jd: history[i].0,
                sigma: sigma as f32,
            })
            .collect::<Vec<_>>();

        let outburst = Outburst {
            d7: median_within(7.0),
            d14: median_within(14.0),
            d30: median_within(30.0),
            points,
            scatter: Some(scatter as f32),
            baseline,
        };
        (outburst.d30.is_some() || !outburst.points.is_empty() || outburst.baseline.is_some())
            .then_some(outburst)
    }
}

/// One entry of `Outburst::points`.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    serde::Deserialize,
    serde::Serialize,
    AvroSchema,
    utoipa::ToSchema,
)]
#[serde(default)]
pub struct OutburstPoint {
    /// Epoch of the earlier detection being compared against.
    pub jd: f64,
    /// Sigma of the test point relative to it.
    pub sigma: f32,
}

/// Nights judged on untrailed detection medians; `seeratio`/`classtar` are the alert's night.
#[derive(
    Debug,
    Clone,
    Default,
    PartialEq,
    serde::Deserialize,
    serde::Serialize,
    AvroSchema,
    utoipa::ToSchema,
)]
#[serde(default)]
pub struct Morphology {
    pub nights: i32,
    pub extended_nights: i32,
    pub seeratio: Option<f32>,
    pub classtar: Option<f32>,
}

impl ActivityMetrics {
    /// ZTF: aperture and PSF magnitudes directly. Brighter aperture => positive.
    pub fn from_magnitudes(magpsf: Option<f32>, magap: Option<f32>) -> Self {
        let aperture_excess = match (magpsf, magap) {
            (Some(psf), Some(ap)) if psf.is_finite() && ap.is_finite() => Some(psf - ap),
            _ => None,
        };
        Self::from_excess(aperture_excess)
    }

    /// LSST: signed fluxes rather than magnitudes.
    ///
    /// Same sign rather than positive: a negative source has a well defined
    /// aperture excess. Mixed signs are rejected -- relating a positive residual to
    /// a negative one is not one.
    pub fn from_fluxes(psf_flux: Option<f32>, ap_flux: Option<f32>) -> Self {
        let aperture_excess = match (psf_flux, ap_flux) {
            (Some(psf), Some(ap)) if psf != 0.0 && ap != 0.0 && psf.signum() == ap.signum() => {
                Some(2.5 * (ap / psf).log10())
            }
            _ => None,
        };
        Self::from_excess(aperture_excess)
    }

    /// Single point where the value is admitted, so the finiteness check cannot
    /// be forgotten by a future constructor.
    ///
    /// Guarding the inputs is not sufficient on the flux path: a ratio of two
    /// perfectly finite fluxes overflows f32 once they differ by more than ~1e38,
    /// which difference imaging reaches with a near-zero PSF flux. A non-finite
    /// value stored here would serialize as a BSON double the filters then
    /// compare against, so it is dropped rather than passed on.
    fn from_excess(aperture_excess: Option<f32>) -> Self {
        ActivityMetrics {
            aperture_excess: aperture_excess.filter(|e| e.is_finite()),
            outburst: None,
            morphology: None,
        }
    }
}

/// Per-object detection-history summary, computed at enrichment from the object's
/// accumulated light curve and written onto every alert so filters can make
/// history-aware cuts (e.g. "steady star that just started going negative") with a
/// plain `$match`. BOOM filter pipelines are strictly per-alert and reject
/// `$group`/`$unwind`/`$lookup`, so the history has to be precomputed here.
///
/// Each survey feeds `(jd, is_negative)` points from its own light curve — sign
/// from the psfFlux sign (ZTF/LSST), `isdiffpos` (WINTER), or the signed SNR
/// (DECam). Windows are measured back from the alert epoch, keeping the values
/// deterministic per alert rather than dependent on wall-clock time at enrichment.
#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize, AvroSchema, ToSchema)]
#[serde(default)]
pub struct DetectionHistory {
    /// Detections with a known sign in the object's history (`n_pos + n_neg`).
    pub n_det: i32,
    /// Positive-difference detections (source brighter than the reference).
    pub n_pos: i32,
    /// Negative-difference detections (source fainter than the reference).
    pub n_neg: i32,
    /// JD of the object's first-ever negative detection; `None` if it has none.
    pub first_neg_jd: Option<f64>,
    /// JD of the object's most recent negative detection; `None` if it has none.
    pub last_neg_jd: Option<f64>,
    /// Positive detections in the 30 days ending at the alert epoch.
    pub n_pos_30d: i32,
    /// Negative detections in the 30 days ending at the alert epoch.
    pub n_neg_30d: i32,
    /// JD the position first reached the detection threshold in any band, from
    /// alert-level detections of either sign and positive forced epochs.
    /// `jdstarthist` counts alert-level detections only, so a position already
    /// varying below that threshold looks new. Older alerts also counted negative
    /// forced epochs: check the sign in `fp_hists`.
    pub first_activity_jd: Option<f64>,
    /// JD of the latest such epoch, giving the span when paired with the first.
    /// Older alerts also counted negative forced epochs.
    pub last_detection_jd: Option<f64>,
    /// Positive forced epochs that reached the threshold, alongside `ndethist`.
    /// Older alerts also counted negative ones.
    pub n_forced_detections: i32,
    /// JD of the first positive alert-level detection.
    pub first_pos_jd: Option<f64>,
    /// JD of the first positive forced epoch at or above [`STATIONARY_MIN_FORCED_SNR`].
    pub first_forced_jd: Option<f64>,
    /// Distinct nights with a positive alert-level detection.
    pub n_nights: i32,
    /// Latest non-detection up to the alert epoch.
    pub last_nondet_jd: Option<f64>,
    pub last_nondet_maglim: Option<f32>,
    /// Latest non-detection before `first_pos_jd`.
    pub prediscovery_nondet_jd: Option<f64>,
    pub prediscovery_nondet_maglim: Option<f32>,
}

impl DetectionHistory {
    /// Widen the activity span to include `jd`.
    fn span(&mut self, jd: f64) {
        self.first_activity_jd = Some(self.first_activity_jd.map_or(jd, |j| j.min(jd)));
        self.last_detection_jd = Some(self.last_detection_jd.map_or(jd, |j| j.max(jd)));
    }

    pub fn add_nondetections<I>(&mut self, nondetections: I, ref_jd: f64)
    where
        I: IntoIterator<Item = (f64, f32)>,
    {
        for (jd, maglim) in nondetections {
            if jd > ref_jd || !maglim.is_finite() {
                continue;
            }
            if self.last_nondet_jd.is_none_or(|j| jd > j) {
                self.last_nondet_jd = Some(jd);
                self.last_nondet_maglim = Some(maglim);
            }
            let before_first = self.first_pos_jd.is_some_and(|first| jd < first);
            if before_first && self.prediscovery_nondet_jd.is_none_or(|j| jd > j) {
                self.prediscovery_nondet_jd = Some(jd);
                self.prediscovery_nondet_maglim = Some(maglim);
            }
        }
    }

    /// Summarise detection history from `(jd, is_negative)` points, with windows
    /// measured back from the alert epoch `ref_jd`. Points after `ref_jd` (a
    /// concurrently-ingested newer alert) and points whose sign is unknown (`None`,
    /// e.g. pre-migration) are skipped, so `n_det == n_pos + n_neg`.
    pub fn from_points<I>(points: I, ref_jd: f64) -> Self
    where
        I: IntoIterator<Item = (f64, Option<bool>)>,
    {
        summarise_detections(
            points,
            std::iter::empty::<(f64, Option<f64>)>(),
            ref_jd,
            EPISODE_GAP_DAYS,
        )
        .0
    }
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize, AvroSchema, ToSchema)]
#[serde(default)]
pub struct MultisurveyDetectionHistory {
    pub first_pos_jd: Option<f64>,
    pub first_pos_survey: Option<Survey>,
    pub first_pos_band: Option<Band>,
    pub prediscovery_nondet_jd: Option<f64>,
    pub prediscovery_nondet_maglim: Option<f32>,
    pub prediscovery_nondet_survey: Option<Survey>,
    pub prediscovery_nondet_band: Option<Band>,
}

impl MultisurveyDetectionHistory {
    pub fn from_points<'a, D, N>(detections: D, nondetections: N, ref_jd: f64) -> Self
    where
        D: IntoIterator<Item = (f64, Survey, &'a Band)>,
        N: IntoIterator<Item = (f64, f32, Survey, &'a Band)>,
    {
        let mut history = MultisurveyDetectionHistory::default();
        for (jd, survey, band) in detections {
            if jd <= ref_jd && history.first_pos_jd.is_none_or(|first| jd < first) {
                history.first_pos_jd = Some(jd);
                history.first_pos_survey = Some(survey);
                history.first_pos_band = Some(band.clone());
            }
        }
        let Some(first) = history.first_pos_jd else {
            return history;
        };
        for (jd, maglim, survey, band) in nondetections {
            if jd < first
                && maglim.is_finite()
                && history.prediscovery_nondet_jd.is_none_or(|j| jd > j)
            {
                history.prediscovery_nondet_jd = Some(jd);
                history.prediscovery_nondet_maglim = Some(maglim);
                history.prediscovery_nondet_survey = Some(survey);
                history.prediscovery_nondet_band = Some(band.clone());
            }
        }
        history
    }
}

// TODO: avro serialization fail when we use skip_serializing_none,
// since the optional fields are not just None but simply missing
// (this needs to be fixed in the apache_avro-related crates)
// #[serde_as]
// #[skip_serializing_none]
#[serdavro]
#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, Default, ToSchema)]
/// Per-band light-curve fits, reached at `properties.photstats.<band>` -- so a
/// decline rate is `properties.photstats.r.fading.rate`. Null for a band the
/// object has no detections in.
pub struct PerBandProperties {
    pub g: Option<BandProperties>,
    pub r: Option<BandProperties>,
    pub i: Option<BandProperties>,
    pub z: Option<BandProperties>,
    pub y: Option<BandProperties>,
    pub u: Option<BandProperties>,
    pub j: Option<BandProperties>,
    pub h: Option<BandProperties>,
    pub k: Option<BandProperties>,
    pub f062: Option<BandProperties>,
    pub f087: Option<BandProperties>,
    pub f106: Option<BandProperties>,
    pub f129: Option<BandProperties>,
    pub f146: Option<BandProperties>,
    pub f158: Option<BandProperties>,
    pub f184: Option<BandProperties>,
    pub f213: Option<BandProperties>,
}

#[derive(Debug, PartialEq, Clone, Deserialize, Serialize, AvroSchema)]
pub struct AllBandsProperties {
    pub peak_jd: f64,
    pub peak_mag: f32,
    pub peak_mag_err: f32,
    pub peak_band: Band,
    pub faintest_jd: f64,
    pub faintest_mag: f32,
    pub faintest_mag_err: f32,
    pub faintest_band: Band,
    pub first_jd: f64,
    pub last_jd: f64,
    pub days_since_peak_g: Option<f32>, // last_jd - peak_jd_g
    pub days_to_peak_g: Option<f32>,    // peak_jd_g - first_jd_g
    pub peakmag_g: Option<f32>,         // brightest (lowest) g-band mag
    pub maxmag_g: Option<f32>,          // faintest (highest) g-band mag
    pub days_since_peak_r: Option<f32>,
    pub days_to_peak_r: Option<f32>,
    pub peakmag_r: Option<f32>,
    pub maxmag_r: Option<f32>,
    pub n_photometry_total: f32,
    pub n_photometry_g: f32,
    pub n_photometry_r: f32,
}

/// Performs weighted least squares fit for y = a*x + b (centered for numerical stability)
/// Returns None if the fit cannot be performed (e.g., not enough data points)
/// or if the matrix is singular
fn weighted_least_squares_centered(
    x: &[f32],
    y: &[f32],
    sigma: &[f32],
) -> Option<BandRateProperties> {
    let n = x.len();

    if n < 2 || y.len() != n || sigma.len() != n {
        return None;
    }

    let mut sum_w = 0.0;
    let mut sum_wx = 0.0;
    let mut sum_wy = 0.0;

    for i in 0..n {
        if sigma[i] <= 0.0 || !sigma[i].is_finite() {
            return None;
        }
        let w = 1.0 / (sigma[i] * sigma[i]);
        if !w.is_finite() {
            return None;
        }

        sum_w += w;
        sum_wx += w * x[i];
        sum_wy += w * y[i];
    }

    let x_mean = sum_wx / sum_w;
    let y_mean = sum_wy / sum_w;

    let mut sxx = 0.0;
    let mut sxy = 0.0;

    for i in 0..n {
        let w = 1.0 / (sigma[i] * sigma[i]);
        let dx = x[i] - x_mean;
        let dy = y[i] - y_mean;

        sxx += w * dx * dx;
        sxy += w * dx * dy;
    }

    if sxx.abs() < 1e-10 {
        return None;
    }

    let a = sxy / sxx;
    let b = y_mean - a * x_mean;
    let a_err = (1.0 / sxx).sqrt();

    let mut chi2 = 0.0;
    for i in 0..n {
        let residual = y[i] - (a * x[i] + b);
        chi2 += (residual / sigma[i]).powi(2);
    }

    let dof = n.saturating_sub(2);
    let reduced_chi2 = (dof > 0).then(|| chi2 / dof as f32);

    Some(BandRateProperties {
        rate: a,
        rate_error: a_err,
        chi2: Some(chi2),
        dof: Some(dof as i32),
        red_chi2: reduced_chi2,
        nb_data: n as i32,
        dt: x[n - 1] - x[0],
    })
}

/// Prepares photometry data by sorting and removing duplicates
pub fn prepare_photometry(photometry: &mut Vec<PhotometryMag>) {
    photometry.sort_by(|a, b| {
        a.time
            .partial_cmp(&b.time)
            .unwrap()
            .then_with(|| a.band.cmp(&b.band))
            .then_with(|| a.mag_err.total_cmp(&b.mag_err))
    });
    photometry.dedup_by(|a, b| a.time == b.time && a.band == b.band);
}

pub const STATIONARY_MIN_FORCED_SNR: f64 = 5.0;

const MOTION_MAX_SPAN_DAYS: f64 = 0.5;
const MOTION_MIN_SIGMA: f64 = 4.0;
const MOTION_MIN_ARC_ARCSEC: f64 = 0.4;

fn time_span(times: impl IntoIterator<Item = f64>) -> f64 {
    let (first, last) = times
        .into_iter()
        .fold((f64::MAX, f64::MIN), |(lo, hi), t| (lo.min(t), hi.max(t)));
    last - first
}

pub fn is_stationary(times: impl IntoIterator<Item = f64>) -> bool {
    time_span(times) > 0.01
}

pub fn moves_within_night(
    times: impl IntoIterator<Item = f64>,
    positions: &[(f64, f64, f64)],
    sigma_arcsec: f64,
) -> bool {
    let n = positions.len();
    if n < 2 || time_span(times) >= MOTION_MAX_SPAN_DAYS {
        return false;
    }
    let (jd0, ra0, dec0) = positions[0];
    let hours: Vec<f64> = positions.iter().map(|p| (p.0 - jd0) * 24.0).collect();
    let mean_hours = hours.iter().sum::<f64>() / n as f64;
    let spread: f64 = hours.iter().map(|t| (t - mean_hours).powi(2)).sum();
    if spread <= 0.0 {
        return false;
    }
    let cos_dec = dec0.to_radians().cos();
    let fit = |offsets: Vec<f64>| {
        let mean = offsets.iter().sum::<f64>() / n as f64;
        let rate = hours
            .iter()
            .zip(&offsets)
            .map(|(t, x)| (t - mean_hours) * (x - mean))
            .sum::<f64>()
            / spread;
        let scatter = if n > 2 {
            let residuals: f64 = hours
                .iter()
                .zip(&offsets)
                .map(|(t, x)| (x - mean - rate * (t - mean_hours)).powi(2))
                .sum();
            (residuals / (n - 2) as f64).sqrt().max(sigma_arcsec)
        } else {
            sigma_arcsec
        };
        (rate, scatter / spread.sqrt())
    };
    let (ra_rate, ra_err) = fit(positions
        .iter()
        .map(|p| ((p.1 - ra0 + 180.0).rem_euclid(360.0) - 180.0) * cos_dec * 3600.0)
        .collect());
    let (dec_rate, dec_err) = fit(positions.iter().map(|p| (p.2 - dec0) * 3600.0).collect());
    let rate = ra_rate.hypot(dec_rate);
    let arc = rate * time_span(hours.iter().copied());
    rate >= MOTION_MIN_SIGMA * ra_err.hypot(dec_err) && arc >= MOTION_MIN_ARC_ARCSEC
}

/// `mags` in order of time, with the index of the brightest; `last_jd` is the object's newest detection in any band.
fn band_properties(mags: &[&PhotometryMag], peak_index: usize, last_jd: f64) -> BandProperties {
    let peak = mags[peak_index];
    let (rising, fading) = fit_rising_and_fading(mags);
    BandProperties {
        peak_jd: peak.time,
        peak_mag: peak.mag,
        peak_mag_err: peak.mag_err,
        dt: (mags.last().unwrap().time - mags.first().unwrap().time) as f32,
        rising,
        fading,
        // Anchored to the object's newest detection in any band, so every band
        // covers the same interval and a colour comparison stays meaningful.
        recent: window_properties(mags, last_jd, RECENT_WINDOW_DAYS),
        last_day: window_properties(mags, last_jd, LAST_DAY_WINDOW_DAYS),
        nb_data: mags.len() as i32,
    }
}

/// The fits of every band by its lowercase name, for JWST: a field per band in
/// `PerBandProperties` would be stored, mostly empty, with the alerts of every survey.
pub fn photstats_by_band(
    sorted_photometry: &[PhotometryMag],
) -> std::collections::HashMap<String, BandProperties> {
    let mut bands: std::collections::HashMap<&Band, Vec<&PhotometryMag>> = Default::default();
    for mag in sorted_photometry {
        bands.entry(&mag.band).or_default().push(mag);
    }
    let last_jd = sorted_photometry.last().map_or(0.0, |p| p.time);
    bands
        .into_iter()
        .map(|(band, mags)| {
            let peak = (0..mags.len())
                .min_by(|&a, &b| mags[a].mag.total_cmp(&mags[b].mag))
                .unwrap_or(0);
            let properties = band_properties(&mags, peak, last_jd);
            (band.to_string().to_lowercase(), properties)
        })
        .collect()
}

// we want a function that takes a Vec of PhotometryMag and:
// - sort by time (ascending)
// - divide it by band
// - identifies the index of the peak (minimum magnitude) for each band
// - for each band, do a linear fit of the data before the peak and after the peak independently
// - return a vec of PhotometryProperties
pub fn analyze_photometry(
    sorted_photometry: &[PhotometryMag],
) -> (PerBandProperties, AllBandsProperties, bool) {
    // Defensive guard: an empty lightcurve has no peak/faintest point to
    // reference, and the code below unconditionally indexes `[0]`. Callers can
    // legitimately produce empty lightcurves (e.g. reprocessing historical
    // alerts whose photometry was entirely filtered out), so return neutral
    // defaults instead of panicking. Callers that need to treat "no photometry"
    // specially should check emptiness before calling.
    if sorted_photometry.is_empty() {
        return (
            PerBandProperties::default(),
            AllBandsProperties {
                peak_jd: 0.0,
                peak_mag: 0.0,
                peak_mag_err: 0.0,
                peak_band: Band::G,
                faintest_jd: 0.0,
                faintest_mag: 0.0,
                faintest_mag_err: 0.0,
                faintest_band: Band::G,
                first_jd: 0.0,
                last_jd: 0.0,
                days_since_peak_g: None,
                days_to_peak_g: None,
                peakmag_g: None,
                maxmag_g: None,
                days_since_peak_r: None,
                days_to_peak_r: None,
                peakmag_r: None,
                maxmag_r: None,
                n_photometry_total: 0.0,
                n_photometry_g: 0.0,
                n_photometry_r: 0.0,
            },
            false,
        );
    }

    // The empty case returned early above, so the slice is non-empty here.
    let stationary = is_stationary(sorted_photometry.iter().map(|p| p.time));

    let mut global_peak_jd = sorted_photometry[0].time;
    let mut global_peak_mag = sorted_photometry[0].mag;
    let mut global_peak_mag_err = sorted_photometry[0].mag_err;
    let mut global_peak_band = sorted_photometry[0].band.clone();
    let mut global_faintest_jd = sorted_photometry[0].time;
    let mut global_faintest_mag = sorted_photometry[0].mag;
    let mut global_faintest_mag_err = sorted_photometry[0].mag_err;
    let mut global_faintest_band = sorted_photometry[0].band.clone();
    let first_jd = sorted_photometry[0].time;
    let last_jd = sorted_photometry.last().unwrap().time;

    // group by band
    let mut bands: std::collections::HashMap<Band, Vec<&PhotometryMag>> =
        std::collections::HashMap::new();
    for mag in sorted_photometry {
        bands
            .entry(mag.band.clone())
            .or_insert_with(Vec::new)
            .push(mag);
    }

    let mut g_peak_jd: Option<f64> = None;
    let mut g_first_jd: Option<f64> = None;
    let mut g_peakmag: Option<f32> = None;
    let mut g_maxmag: Option<f32> = None;
    let mut r_peak_jd: Option<f64> = None;
    let mut r_first_jd: Option<f64> = None;
    let mut r_peakmag: Option<f32> = None;
    let mut r_maxmag: Option<f32> = None;

    // let mut results = HashMap::new();
    let mut results = PerBandProperties::default();
    for (band, mags) in &bands {
        if mags.is_empty() {
            continue;
        }
        // find the peak index (minimum magnitude) and faintest index (maximum magnitude)
        let (peak_index, faintest_index) =
            mags.iter()
                .enumerate()
                .fold((0, 0), |(peak, faintest), (i, mag)| {
                    if mag.mag < mags[peak].mag {
                        (i, faintest)
                    } else if mag.mag > mags[faintest].mag {
                        (peak, i)
                    } else {
                        (peak, faintest)
                    }
                });

        let band_properties = band_properties(mags, peak_index, last_jd);
        let peak_jd = band_properties.peak_jd;
        let peak_mag = band_properties.peak_mag;
        let peak_mag_err = band_properties.peak_mag_err;

        if peak_mag < global_peak_mag {
            global_peak_jd = peak_jd;
            global_peak_mag = peak_mag;
            global_peak_mag_err = peak_mag_err;
            global_peak_band = band.clone();
        }

        let faintest_jd = mags[faintest_index].time;
        let faintest_mag = mags[faintest_index].mag;
        let faintest_mag_err = mags[faintest_index].mag_err;

        if faintest_mag > global_faintest_mag {
            global_faintest_jd = faintest_jd;
            global_faintest_mag = faintest_mag;
            global_faintest_mag_err = faintest_mag_err;
            global_faintest_band = band.clone();
        }

        match band {
            Band::G => {
                g_peak_jd = Some(peak_jd);
                g_first_jd = Some(mags.first().unwrap().time);
                g_peakmag = Some(peak_mag);
                g_maxmag = Some(faintest_mag);
                results.g = Some(band_properties);
            }
            Band::R => {
                r_peak_jd = Some(peak_jd);
                r_first_jd = Some(mags.first().unwrap().time);
                r_peakmag = Some(peak_mag);
                r_maxmag = Some(faintest_mag);
                results.r = Some(band_properties);
            }
            Band::I => results.i = Some(band_properties),
            Band::Z => results.z = Some(band_properties),
            Band::Y => results.y = Some(band_properties),
            Band::U => results.u = Some(band_properties),
            Band::J => results.j = Some(band_properties),
            Band::H => results.h = Some(band_properties),
            Band::K => results.k = Some(band_properties),
            Band::F062 => results.f062 = Some(band_properties),
            Band::F087 => results.f087 = Some(band_properties),
            Band::F106 => results.f106 = Some(band_properties),
            Band::F129 => results.f129 = Some(band_properties),
            Band::F146 => results.f146 = Some(band_properties),
            Band::F158 => results.f158 = Some(band_properties),
            Band::F184 => results.f184 = Some(band_properties),
            Band::F213 => results.f213 = Some(band_properties),
            // See `photstats_by_band` for JWST.
            _ => {}
        }
    }

    let all_bands_properties = AllBandsProperties {
        peak_jd: global_peak_jd,
        peak_mag: global_peak_mag,
        peak_mag_err: global_peak_mag_err,
        peak_band: global_peak_band,
        faintest_jd: global_faintest_jd,
        faintest_mag: global_faintest_mag,
        faintest_mag_err: global_faintest_mag_err,
        faintest_band: global_faintest_band,
        first_jd,
        last_jd,
        days_since_peak_g: g_peak_jd.map(|p| (last_jd - p) as f32),
        days_to_peak_g: g_peak_jd.zip(g_first_jd).map(|(p, f)| (p - f) as f32),
        peakmag_g: g_peakmag,
        maxmag_g: g_maxmag,
        days_since_peak_r: r_peak_jd.map(|p| (last_jd - p) as f32),
        days_to_peak_r: r_peak_jd.zip(r_first_jd).map(|(p, f)| (p - f) as f32),
        peakmag_r: r_peakmag,
        maxmag_r: r_maxmag,
        n_photometry_total: sorted_photometry.len() as f32,
        n_photometry_g: bands.get(&Band::G).map_or(0, |v| v.len()) as f32,
        n_photometry_r: bands.get(&Band::R).map_or(0, |v| v.len()) as f32,
    };

    (results, all_bands_properties, stationary)
}

#[cfg(test)]
mod tests {
    use super::{is_stationary, EpisodeHistory, EPISODE_GAP_DAYS};

    #[test]
    fn test_is_stationary_needs_a_span_beyond_0_01_day() {
        assert!(!is_stationary([]));
        assert!(!is_stationary([2460000.5]));
        assert!(!is_stationary([2460000.5, 2460000.505]));
        assert!(is_stationary([2460000.5, 2460000.52]));
        assert!(is_stationary([2460000.52, 2460000.5, 2460000.51]));
    }

    /// Positive detections at the given epochs, as `from_points` takes them.
    fn pos(jds: &[f64]) -> Vec<(f64, Option<bool>)> {
        jds.iter().map(|&jd| (jd, Some(false))).collect()
    }

    const REF: f64 = 3000.0;

    /// A position with forced flux before the alert is not new, which is what
    /// `jdstarthist` cannot say: it counts alert-level detections only.
    #[test]
    fn test_forced_epochs_predate_the_first_alert_detection() {
        use super::summarise_detections;
        let alerts = vec![(2500.0, Some(false))];
        let forced = vec![
            (2470.0, Some(-6.0)),
            (2486.45, Some(6.0)),
            (2494.37, Some(4.0)),
        ];
        let (d, _) = summarise_detections(alerts, forced, REF, EPISODE_GAP_DAYS);

        assert_eq!(d.first_activity_jd, Some(2486.45));
        assert_eq!(d.last_detection_jd, Some(2500.0));
        assert_eq!(d.n_forced_detections, 2);
        // The alert-level counts and episodes are untouched by forced epochs.
        assert_eq!(d.n_det, 1);
        assert_eq!(d.n_pos, 1);
    }

    /// Without forced photometry the span still covers the alert detections.
    #[test]
    fn test_span_falls_back_to_the_alert_detections() {
        use super::summarise_detections;
        let alerts = vec![(2500.0, Some(false)), (2400.0, Some(true))];
        let (d, _) = summarise_detections(
            alerts,
            std::iter::empty::<(f64, Option<f64>)>(),
            REF,
            EPISODE_GAP_DAYS,
        );

        assert_eq!(d.first_activity_jd, Some(2400.0));
        assert_eq!(d.last_detection_jd, Some(2500.0));
        assert_eq!(d.n_forced_detections, 0);
    }

    /// Nothing after the alert epoch counts, forced epochs included, or a
    /// concurrently-ingested newer alert would move the span.
    #[test]
    fn test_forced_epochs_after_the_alert_epoch_are_ignored() {
        use super::summarise_detections;
        let alerts = vec![(2900.0, Some(false))];
        let forced = vec![(REF + 50.0, Some(6.0))];
        let (d, _) = summarise_detections(alerts, forced, REF, EPISODE_GAP_DAYS);

        assert_eq!(d.n_forced_detections, 0);
        assert_eq!(d.last_detection_jd, Some(2900.0));
    }

    #[test]
    fn test_prediscovery_limit_precedes_the_first_detection_in_any_survey() {
        use super::{Band, MultisurveyDetectionHistory};
        use crate::utils::enums::Survey;
        let (g, r, i) = (Band::G, Band::R, Band::I);
        let detections = vec![
            (2500.0, Survey::Ztf, &r),
            (2498.0, Survey::Lsst, &g),
            (REF + 1.0, Survey::Decam, &i),
        ];
        let nondetections = vec![
            (2495.0, 20.5, Survey::Ztf, &r),
            (2497.0, 24.0, Survey::Decam, &i),
            (2497.5, f32::NAN, Survey::Lsst, &g),
            (2499.0, 20.8, Survey::Ztf, &r),
        ];
        let h = MultisurveyDetectionHistory::from_points(detections, nondetections, REF);

        assert_eq!(h.first_pos_jd, Some(2498.0));
        assert_eq!(h.first_pos_survey, Some(Survey::Lsst));
        assert_eq!(h.first_pos_band, Some(Band::G));
        assert_eq!(h.prediscovery_nondet_jd, Some(2497.0));
        assert_eq!(h.prediscovery_nondet_maglim, Some(24.0));
        assert_eq!(h.prediscovery_nondet_survey, Some(Survey::Decam));
        assert_eq!(h.prediscovery_nondet_band, Some(Band::I));
    }

    /// The sign says which way the object is going, which is what a filter
    /// cutting on a decline rate depends on.
    #[test]
    fn test_rate_is_signed_magnitudes_per_day() {
        use super::{analyze_photometry, Band, PhotometryMag};
        // One magnitude per day up to a peak, then one back down.
        let mags: Vec<PhotometryMag> = [
            (0.0, 20.0),
            (1.0, 19.0),
            (2.0, 18.0),
            (3.0, 19.0),
            (4.0, 20.0),
        ]
        .iter()
        .map(|&(t, m)| PhotometryMag {
            time: 2_461_000.0 + t,
            mag: m,
            mag_err: 0.05,
            band: Band::R,
        })
        .collect();
        let r = analyze_photometry(&mags).0.r.expect("r band");

        let rising = r.rising.expect("a rising fit");
        let fading = r.fading.expect("a fading fit");
        assert!(
            rising.rate < 0.0,
            "rising rate {} is not negative",
            rising.rate
        );
        assert!(
            fading.rate > 0.0,
            "fading rate {} is not positive",
            fading.rate
        );
        // One magnitude per day either side, as constructed.
        assert!((rising.rate + 1.0).abs() < 1e-3, "rising {}", rising.rate);
        assert!((fading.rate - 1.0).abs() < 1e-3, "fading {}", fading.rate);
    }

    #[test]
    fn test_one_pass_matches_summarising_separately() {
        use super::{summarise_detections, DetectionHistory};
        // Positives, a negative, and a point past the alert epoch.
        let points = vec![
            (100.0, Some(false)),
            (101.0, Some(false)),
            (500.0, Some(false)),
            (505.0, Some(true)),
            (REF + 10.0, Some(false)),
            (300.0, None),
        ];
        let (detections, episodes) = summarise_detections(
            points.clone(),
            std::iter::empty::<(f64, Option<f64>)>(),
            REF,
            EPISODE_GAP_DAYS,
        );
        assert_eq!(
            detections,
            DetectionHistory::from_points(points.clone(), REF)
        );
        assert_eq!(
            episodes,
            EpisodeHistory::from_points(points, REF, EPISODE_GAP_DAYS)
        );
    }

    #[test]
    fn test_one_run_of_detections_is_one_episode() {
        let h = EpisodeHistory::from_points(pos(&[100.0, 101.0, 130.0]), REF, EPISODE_GAP_DAYS);
        assert_eq!(h.n_episodes, 1);
        assert_eq!(h.last_gap_days, None);
        assert_eq!(h.first_episode_jd, Some(100.0));
        assert_eq!(h.last_episode_jd, Some(100.0));
    }

    #[test]
    fn test_a_long_quiet_interval_splits_episodes() {
        // 100..101, then 500 -- a 399 day gap, far beyond the 30 day threshold.
        let h = EpisodeHistory::from_points(pos(&[100.0, 101.0, 500.0]), REF, EPISODE_GAP_DAYS);
        assert_eq!(h.n_episodes, 2);
        assert_eq!(h.last_gap_days, Some(399.0));
        assert_eq!(h.longest_quiet_days, Some(399.0));
        assert_eq!(h.last_episode_jd, Some(500.0));
    }

    #[test]
    fn test_lengthening_period_is_visible_in_successive_gaps() {
        // Episodes at 100, 400, 900: gaps of 300 then 500.
        let h = EpisodeHistory::from_points(pos(&[100.0, 400.0, 900.0]), REF, EPISODE_GAP_DAYS);
        assert_eq!(h.n_episodes, 3);
        assert_eq!(h.prev_gap_days, Some(300.0));
        assert_eq!(h.last_gap_days, Some(500.0));
        assert!(
            h.last_gap_days > h.prev_gap_days,
            "the signature the search wants"
        );
    }

    #[test]
    fn test_negative_detections_do_not_make_episodes() {
        let mut pts = pos(&[100.0]);
        pts.push((600.0, Some(true)));
        pts.push((1200.0, Some(true)));
        let h = EpisodeHistory::from_points(pts, REF, EPISODE_GAP_DAYS);
        assert_eq!(h.n_episodes, 1, "only the positive detection counts");
    }

    #[test]
    fn test_points_after_the_alert_are_ignored() {
        let h = EpisodeHistory::from_points(pos(&[100.0, REF + 500.0]), REF, EPISODE_GAP_DAYS);
        assert_eq!(h.n_episodes, 1);
    }

    #[test]
    fn test_unordered_input_gives_the_same_answer() {
        let ordered =
            EpisodeHistory::from_points(pos(&[100.0, 400.0, 900.0]), REF, EPISODE_GAP_DAYS);
        let shuffled =
            EpisodeHistory::from_points(pos(&[900.0, 100.0, 400.0]), REF, EPISODE_GAP_DAYS);
        assert_eq!(ordered, shuffled);
    }

    #[test]
    fn test_no_detections_reports_nothing_but_records_the_gap() {
        let h = EpisodeHistory::from_points(pos(&[]), REF, EPISODE_GAP_DAYS);
        assert_eq!(h.n_episodes, 0);
        assert_eq!(h.first_episode_jd, None);
        assert_eq!(h.gap_days, EPISODE_GAP_DAYS);
    }

    #[test]
    fn test_the_gap_parameter_changes_the_grouping() {
        // A 120 day separation is one episode at 180, two at 90.
        let pts = pos(&[100.0, 220.0]);
        assert_eq!(
            EpisodeHistory::from_points(pts.clone(), REF, 180.0).n_episodes,
            1
        );
        assert_eq!(EpisodeHistory::from_points(pts, REF, 90.0).n_episodes, 2);
    }

    use super::*;

    // pos/neg counts, first/last-neg epochs, and the 30-day windows measured back
    // from the alert epoch. A point after the epoch (concurrent newer alert) and a
    // sign-unknown point (`None`) are both excluded, so n_det == n_pos + n_neg.
    #[test]
    fn test_detection_history_counts_and_windows() {
        let ref_jd = 2_461_300.0;
        let points = vec![
            (ref_jd - 200.0, Some(false)), // old positive
            (ref_jd - 100.0, Some(true)),  // old negative (first neg)
            (ref_jd - 20.0, Some(false)),  // recent positive
            (ref_jd - 10.0, Some(true)),   // recent negative
            (ref_jd - 2.0, Some(true)),    // recent negative (last neg)
            (ref_jd - 5.0, None),          // unknown sign -> skipped
            (ref_jd + 5.0, Some(true)),    // after epoch -> skipped
        ];

        let h = DetectionHistory::from_points(points, ref_jd);
        assert_eq!(h.n_det, 5);
        assert_eq!(h.n_pos, 2);
        assert_eq!(h.n_neg, 3);
        assert_eq!(h.first_neg_jd, Some(ref_jd - 100.0));
        assert_eq!(h.last_neg_jd, Some(ref_jd - 2.0));
        assert_eq!(h.n_pos_30d, 1);
        assert_eq!(h.n_neg_30d, 2);
    }

    #[test]
    fn test_detection_history_empty_when_never_negative() {
        let ref_jd = 2_461_300.0;
        let h = DetectionHistory::from_points(vec![(ref_jd - 3.0, Some(false))], ref_jd);
        assert_eq!(h.n_pos, 1);
        assert_eq!(h.n_neg, 0);
        assert!(h.first_neg_jd.is_none());
        assert!(h.last_neg_jd.is_none());
    }

    #[test]
    fn test_flux2mag() {
        let flux = 200.0;
        let flux_err = 20.0;
        let zp = 23.9;
        let (mag, mag_err) = flux2mag(flux, flux_err, zp);
        assert!((mag - 18.147425).abs() < 1e-5);
        assert!((mag_err - 0.108574).abs() < 1e-5);

        // let's change the zp to make sure that it is being used correctly
        let zp = 25.0;
        let (mag, mag_err) = flux2mag(flux, flux_err, zp);
        assert!((mag - 19.247425).abs() < 1e-5);
        assert!((mag_err - 0.108574).abs() < 1e-5);

        // test with flux = 0, should return inf
        let flux = 0.0;
        let (mag, mag_err) = flux2mag(flux, flux_err, zp);
        assert!(mag.is_infinite());
        assert!(mag_err.is_infinite());
    }

    #[test]
    fn test_fluxerr2diffmaglim() {
        let zp = 23.9;
        let flux_err = 20.0;
        let diffmaglim = fluxerr2diffmaglim(flux_err, zp);
        assert!((diffmaglim - 18.9).abs() < 1e-5);
    }

    #[test]
    fn test_weighted_least_squares_centered() {
        // Test case 1: simple linear data (approximately y = 2x) with small errors
        // => expecting a good fit
        let x = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let y = vec![2.0, 4.1, 6.0, 8.1, 10.2];
        let sigma = vec![0.1, 0.1, 0.1, 0.1, 0.1];

        let result = weighted_least_squares_centered(&x, &y, &sigma).unwrap();
        assert!((result.rate - 2.04).abs() < 1e-2);
        assert!((result.rate_error - 0.031623).abs() < 1e-6);
        assert!((result.red_chi2.unwrap() - 0.400001).abs() < 1e-6);
        assert_eq!(result.nb_data, 5);
        assert!((result.dt - 4.0).abs() < 1e-5);

        // Test case 2: insufficient data points
        // => should return None
        let x = vec![1.0];
        let y = vec![2.0];
        let sigma = vec![0.1];
        let result = weighted_least_squares_centered(&x, &y, &sigma);
        assert!(result.is_none());

        // Test case 3: singular matrix (all x values are the same)
        // => should return None
        let x = vec![1.0, 1.0, 1.0];
        let y = vec![2.0, 2.1, 1.9];
        let sigma = vec![0.1, 0.1, 0.1];
        let result = weighted_least_squares_centered(&x, &y, &sigma);
        assert!(result.is_none());

        // Test case 4: mismatched input lengths
        // => should return None
        let x = vec![1.0, 2.0];
        let y = vec![2.0, 4.0, 6.0];
        let sigma = vec![0.1, 0.1];
        let result = weighted_least_squares_centered(&x, &y, &sigma);
        assert!(result.is_none());

        // Test case 5: zero or negative sigma values
        // => should return None
        let x = vec![1.0, 2.0, 3.0];
        let y = vec![2.0, 4.0, 6.0];
        let sigma = vec![0.1, 0.0, -0.1];
        let result = weighted_least_squares_centered(&x, &y, &sigma);
        assert!(result.is_none());

        // Test case 6: non-finite sigma values
        let x = vec![1.0, 2.0, 3.0];
        let y = vec![2.0, 4.0, 6.0];
        let sigma = vec![0.1, f32::NAN, 0.1];
        let result = weighted_least_squares_centered(&x, &y, &sigma);
        assert!(result.is_none());

        // Test case 7: non-finite weights due to very small sigma
        let x = vec![1.0, 2.0, 3.0];
        let y = vec![2.0, 4.0, 6.0];
        let sigma = vec![1e-40, 1e-40, 1e-40];
        let result = weighted_least_squares_centered(&x, &y, &sigma);
        assert!(result.is_none());

        // Test case 8: bad fit due to large scatter
        let x = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let y = vec![2.0, 8.0, 1.0, 7.0, 3.0];
        let sigma = vec![0.1, 0.1, 0.1, 0.1, 0.1];
        let result = weighted_least_squares_centered(&x, &y, &sigma).unwrap();
        assert!((result.red_chi2.unwrap() - 1290.0).abs() < 1e-1);

        // Test case 9: exactly two data points
        let x = vec![1.0, 2.0];
        let y = vec![2.0, 4.0];
        let sigma = vec![0.1, 0.1];
        let result = weighted_least_squares_centered(&x, &y, &sigma).unwrap();
        assert!((result.rate - 2.0).abs() < 1e-6);
        assert!((result.rate_error - 0.141421).abs() < 1e-6);
        // Two points define the line exactly: chi2 is 0 with no degrees of
        // freedom left, so there is no reduced chi2 to report.
        assert!(result.red_chi2.is_none());
        assert_eq!(result.dof, Some(0));
        assert!(result.chi2.expect("chi2").abs() < 1e-9);
        assert_eq!(result.nb_data, 2);
        assert!((result.dt - 1.0).abs() < 1e-6);
    }

    #[test]
    fn test_prepare_photometry() {
        let mut photometry = vec![
            PhotometryMag {
                time: 2459001.5,
                mag: 19.5,
                mag_err: 0.1,
                band: Band::R,
            }, // later point that should be sorted down
            PhotometryMag {
                time: 2459000.5,
                mag: 20.0,
                mag_err: 0.1,
                band: Band::R,
            }, // less precise duplicate that should be removed
            PhotometryMag {
                time: 2459000.5,
                mag: 19.9,
                mag_err: 0.02,
                band: Band::R,
            }, // earlier point that should be sorted up
        ];
        prepare_photometry(&mut photometry);
        assert_eq!(photometry.len(), 2);
        assert_eq!(photometry[0].time, 2459000.5);
        assert_eq!(photometry[0].mag_err, 0.02);
        assert_eq!(photometry[1].time, 2459001.5);
    }

    #[test]
    fn test_analyze_photometry_empty_lightcurve() {
        // Regression: an empty lightcurve must not panic (it previously indexed
        // `[0]` unconditionally). It should return neutral defaults with no
        // per-band properties and stationary = false.
        let data: Vec<PhotometryMag> = Vec::new();
        let (results, all_bands_props, stationary) = analyze_photometry(&data);

        assert_eq!(stationary, false);
        assert!(results.g.is_none());
        assert!(results.r.is_none());
        assert!(results.i.is_none());
        assert!(results.z.is_none());
        assert!(results.y.is_none());
        assert!(results.u.is_none());
        assert!(results.j.is_none());
        assert!(results.h.is_none());
        assert!(results.k.is_none());
        assert_eq!(all_bands_props.peak_jd, 0.0);
        assert_eq!(all_bands_props.peak_mag, 0.0);
        assert_eq!(all_bands_props.first_jd, 0.0);
        assert_eq!(all_bands_props.last_jd, 0.0);
    }

    #[test]
    fn test_analyze_photometry() {
        // Test case 1: only one data point
        let mut data = vec![PhotometryMag {
            time: 2459000.5,
            mag: 20.0,
            mag_err: 0.1,
            band: Band::R,
        }];
        prepare_photometry(&mut data);
        let (results, all_bands_props, stationary) = analyze_photometry(&data);

        // Verify results
        assert_eq!(stationary, false);
        let r_stats = results.r.unwrap();
        let r_peak_jd = r_stats.peak_jd;
        let r_peak_mag = r_stats.peak_mag;
        let r_peak_mag_err = r_stats.peak_mag_err;
        let r_dt = r_stats.dt;
        assert!((data[0].time - r_peak_jd).abs() < 1e-6);
        assert!((data[0].mag - r_peak_mag).abs() < 1e-6);
        assert!((data[0].mag_err - r_peak_mag_err).abs() < 1e-6);
        assert!((r_dt - 0.0).abs() < 1e-6);
        assert_eq!(r_stats.rising.is_some(), false);
        assert_eq!(r_stats.fading.is_some(), false);

        // the all band properties should also just match the one data point we have
        let peak_jd = all_bands_props.peak_jd;
        let peak_mag = all_bands_props.peak_mag;
        let peak_mag_err = all_bands_props.peak_mag_err;
        let peak_band = all_bands_props.peak_band;
        assert!((data[0].time - peak_jd).abs() < 1e-6);
        assert!((data[0].mag - peak_mag).abs() < 1e-6);
        assert!((data[0].mag_err - peak_mag_err).abs() < 1e-6);
        assert_eq!(data[0].band, peak_band);

        // Test case 2: 2 data points in the same band, rising
        let mut data = vec![
            PhotometryMag {
                time: 2459000.5,
                mag: 20.0,
                mag_err: 0.1,
                band: Band::R,
            },
            PhotometryMag {
                time: 2459001.5,
                mag: 19.0,
                mag_err: 0.1,
                band: Band::R,
            },
        ];
        prepare_photometry(&mut data);
        let (results, all_bands_props, stationary) = analyze_photometry(&data);

        // Verify results
        assert_eq!(stationary, true);
        let r_stats = results.r.unwrap();
        let r_peak_jd = r_stats.peak_jd;
        let r_peak_mag = r_stats.peak_mag;
        let r_peak_mag_err = r_stats.peak_mag_err;
        let r_dt = r_stats.dt;
        assert!((data[1].time - r_peak_jd).abs() < 1e-6);
        assert!((data[1].mag - r_peak_mag).abs() < 1e-6);
        assert!((data[1].mag_err - r_peak_mag_err).abs() < 1e-6);
        assert!((r_dt - 1.0).abs() < 1e-6);
        assert_eq!(r_stats.rising.is_some(), true);
        assert_eq!(r_stats.fading.is_none(), true);

        let rising_stats = r_stats.rising.clone().unwrap();
        let rising_rate = rising_stats.rate;
        let rising_red_chi2 = rising_stats.red_chi2;
        let rising_nb_data = rising_stats.nb_data;
        let rising_dt = rising_stats.dt;
        assert!((rising_rate + 1.0).abs() < 1e-6); // should be -1 mag/day
        assert!(rising_red_chi2.is_none()); // 2 points: exact line, no degrees of freedom
        assert_eq!(rising_nb_data, 2);
        assert!((rising_dt - 1.0).abs() < 1e-6);

        // the all band properties should also just match the one data point we have
        let peak_jd = all_bands_props.peak_jd;
        let peak_mag = all_bands_props.peak_mag;
        let peak_mag_err = all_bands_props.peak_mag_err;
        let peak_band = all_bands_props.peak_band;
        assert!((data[1].time - peak_jd).abs() < 1e-6);
        assert!((data[1].mag - peak_mag).abs() < 1e-6);
        assert!((data[1].mag_err - peak_mag_err).abs() < 1e-6);
        assert_eq!(data[1].band, peak_band);

        // Test case 3: 2 data points in the same band, fading
        let mut data = vec![
            PhotometryMag {
                time: 2459000.5,
                mag: 19.0,
                mag_err: 0.1,
                band: Band::R,
            },
            PhotometryMag {
                time: 2459001.5,
                mag: 20.0,
                mag_err: 0.1,
                band: Band::R,
            },
        ];
        prepare_photometry(&mut data);
        let (results, all_bands_props, stationary) = analyze_photometry(&data);

        // Verify results
        assert_eq!(stationary, true);
        let r_stats = results.r.unwrap();
        let r_peak_jd = r_stats.peak_jd;
        let r_peak_mag = r_stats.peak_mag;
        let r_peak_mag_err = r_stats.peak_mag_err;
        let r_dt = r_stats.dt;
        assert!((data[0].time - r_peak_jd).abs() < 1e-6);
        assert!((data[0].mag - r_peak_mag).abs() < 1e-6);
        assert!((data[0].mag_err - r_peak_mag_err).abs() < 1e-6);
        assert!((r_dt - 1.0).abs() < 1e-6);
        assert_eq!(r_stats.rising.is_none(), true);
        assert_eq!(r_stats.fading.is_some(), true);
        let fading_stats = r_stats.fading.clone().unwrap();
        let fading_rate = fading_stats.rate;
        let red_chi2 = fading_stats.red_chi2;
        let fading_nb_data = fading_stats.nb_data;
        let fading_dt = fading_stats.dt;
        assert!((fading_rate - 1.0).abs() < 1e-6); // should be 1 mag/day
        assert!(red_chi2.is_none()); // 2 points: exact line, no degrees of freedom
        assert_eq!(fading_nb_data, 2);
        assert!((fading_dt - 1.0).abs() < 1e-6);
        // the all band properties should also just match the one data point we have
        let peak_jd = all_bands_props.peak_jd;
        let peak_mag = all_bands_props.peak_mag;
        let peak_mag_err = all_bands_props.peak_mag_err;
        let peak_band = all_bands_props.peak_band;
        assert!((data[0].time - peak_jd).abs() < 1e-6);
        assert!((data[0].mag - peak_mag).abs() < 1e-6);
        assert!((data[0].mag_err - peak_mag_err).abs() < 1e-6);
        assert_eq!(data[0].band, peak_band);

        // Test case 4: 3 data points in the same band, rising then fading
        let mut data = vec![
            PhotometryMag {
                time: 2459000.5,
                mag: 20.0,
                mag_err: 0.1,
                band: Band::R,
            },
            PhotometryMag {
                time: 2459001.5,
                mag: 19.0,
                mag_err: 0.1,
                band: Band::R,
            },
            PhotometryMag {
                time: 2459002.5,
                mag: 20.0,
                mag_err: 0.1,
                band: Band::R,
            },
        ];
        prepare_photometry(&mut data);
        let (results, all_bands_props, stationary) = analyze_photometry(&data);

        // Verify results
        assert_eq!(stationary, true);
        let r_stats = results.r.unwrap();
        let r_peak_jd = r_stats.peak_jd;
        let r_peak_mag = r_stats.peak_mag;
        let r_peak_mag_err = r_stats.peak_mag_err;
        let r_dt = r_stats.dt;
        assert!((data[1].time - r_peak_jd).abs() < 1e-6);
        assert!((data[1].mag - r_peak_mag).abs() < 1e-6);
        assert!((data[1].mag_err - r_peak_mag_err).abs() < 1e-6);
        assert!((r_dt - 2.0).abs() < 1e-6);
        assert_eq!(r_stats.rising.is_some(), true);
        assert_eq!(r_stats.fading.is_some(), true);
        let rising_stats = r_stats.rising.clone().unwrap();
        let rising_rate = rising_stats.rate;
        let rising_red_chi2 = rising_stats.red_chi2;
        let rising_nb_data = rising_stats.nb_data;
        let rising_dt = rising_stats.dt;
        assert!((rising_rate + 1.0).abs() < 1e-6); // should be -1 mag/day
        assert!(rising_red_chi2.is_none()); // 2 points: exact line, no degrees of freedom
        assert_eq!(rising_nb_data, 2);
        assert!((rising_dt - 1.0).abs() < 1e-6);

        let fading_stats = r_stats.fading.clone().unwrap();
        let fading_rate = fading_stats.rate;
        let fading_red_chi2 = fading_stats.red_chi2;
        let fading_nb_data = fading_stats.nb_data;
        let fading_dt = fading_stats.dt;
        assert!((fading_rate - 1.0).abs() < 1e-6); // should be 1 mag/day
        assert!(fading_red_chi2.is_none()); // 2 points: exact line, no degrees of freedom
        assert_eq!(fading_nb_data, 2);
        assert!((fading_dt - 1.0).abs() < 1e-6);

        // the all band properties should also just match the one data point we have
        let peak_jd = all_bands_props.peak_jd;
        let peak_mag = all_bands_props.peak_mag;
        let peak_mag_err = all_bands_props.peak_mag_err;
        let peak_band = all_bands_props.peak_band;
        assert!((data[1].time - peak_jd).abs() < 1e-6);
        assert!((data[1].mag - peak_mag).abs() < 1e-6);
        assert!((data[1].mag_err - peak_mag_err).abs() < 1e-6);
        assert_eq!(data[1].band, peak_band);

        // Test case 5: multiple bands
        // - rising and fading in r band (3 points)
        // - only rising in g band (2 points)
        let mut data = vec![
            PhotometryMag {
                time: 2459000.5,
                mag: 20.0,
                mag_err: 0.1,
                band: Band::R,
            },
            PhotometryMag {
                time: 2459001.5,
                mag: 19.0,
                mag_err: 0.1,
                band: Band::R,
            },
            PhotometryMag {
                time: 2459002.5,
                mag: 18.0,
                mag_err: 0.1,
                band: Band::R,
            },
            PhotometryMag {
                time: 2459000.5,
                mag: 20.0,
                mag_err: 0.1,
                band: Band::G,
            },
            PhotometryMag {
                time: 2459001.5,
                mag: 21.0,
                mag_err: 0.1,
                band: Band::G,
            },
        ];
        prepare_photometry(&mut data);
        let (results, all_bands_props, stationary) = analyze_photometry(&data);

        // Verify results
        assert_eq!(stationary, true);
        // r band
        let r_stats = results.r.unwrap();
        let r_peak_jd = r_stats.peak_jd;
        let r_peak_mag = r_stats.peak_mag;
        let r_peak_mag_err = r_stats.peak_mag_err;
        let r_dt = r_stats.dt;
        // the original array was sorted and deduplicated,
        // so the r-band peak is now at index 2 (not 1)
        assert!((data[4].time - r_peak_jd).abs() < 1e-6);
        assert!((data[4].mag - r_peak_mag).abs() < 1e-6);
        assert!((data[4].mag_err - r_peak_mag_err).abs() < 1e-6);
        assert!((r_dt - 2.0).abs() < 1e-6);
        assert_eq!(r_stats.rising.is_some(), true);
        assert_eq!(r_stats.fading.is_none(), true);

        // check the rising stats in r band
        let rising_stats = r_stats.rising.clone().unwrap();
        let rising_rate = rising_stats.rate;
        let rising_red_chi2 = rising_stats.red_chi2;
        let rising_nb_data = rising_stats.nb_data;
        let rising_dt = rising_stats.dt;
        assert!((rising_rate + 1.0).abs() < 1e-6); // should be -1 mag/day
        assert!(rising_red_chi2.unwrap().abs() < 1e-6); // perfect fit
        assert_eq!(rising_nb_data, 3);
        assert!((rising_dt - 2.0).abs() < 1e-6);

        // g band
        let g_stats = results.g.unwrap();
        let g_peak_jd = g_stats.peak_jd;
        let g_peak_mag = g_stats.peak_mag;
        let g_peak_mag_err = g_stats.peak_mag_err;
        let g_dt = g_stats.dt;
        // the original array was sorted and deduplicated,
        // so the g-band peak is now at index 3 (not 4)
        assert!((data[1].time - g_peak_jd).abs() < 1e-6);
        assert!((data[1].mag - g_peak_mag).abs() < 1e-6);
        assert!((data[1].mag_err - g_peak_mag_err).abs() < 1e-6);
        assert!((g_dt - 1.0).abs() < 1e-6);
        assert_eq!(g_stats.rising.is_some(), false);
        assert_eq!(g_stats.fading.is_some(), true);
        // check the fading stats in g band
        let fading_stats = g_stats.fading.clone().unwrap();
        let fading_rate = fading_stats.rate;
        let fading_red_chi2 = fading_stats.red_chi2;
        let fading_nb_data = fading_stats.nb_data;
        let fading_dt = fading_stats.dt;
        assert!((fading_rate - 1.0).abs() < 1e-6); // should be 1 mag/day
        assert!(fading_red_chi2.is_none()); // 2 points: exact line, no degrees of freedom
        assert_eq!(fading_nb_data, 2);
        assert!((fading_dt - 1.0).abs() < 1e-6);

        // the all band properties should match the peak in r band
        let peak_jd = all_bands_props.peak_jd;
        let peak_mag = all_bands_props.peak_mag;
        let peak_mag_err = all_bands_props.peak_mag_err;
        let peak_band = all_bands_props.peak_band;
        assert!((data[4].time - peak_jd).abs() < 1e-6);
        assert!((data[4].mag - peak_mag).abs() < 1e-6);
        assert!((data[4].mag_err - peak_mag_err).abs() < 1e-6);
        assert_eq!(data[4].band, peak_band);

        // Edge case 1: duplicated points (same time and band, different mag)
        let mut data = vec![
            PhotometryMag {
                time: 2459000.5,
                mag: 20.0,
                mag_err: 0.1,
                band: Band::R,
            },
            // duplicate of the first point
            PhotometryMag {
                time: 2459000.5,
                mag: 20.5,
                mag_err: 0.1,
                band: Band::R,
            },
            PhotometryMag {
                time: 2459001.5,
                mag: 19.0,
                mag_err: 0.1,
                band: Band::R,
            },
        ];
        prepare_photometry(&mut data);
        let (results, _, stationary) = analyze_photometry(&data);
        // make sure that only 2 points were used (the duplicate should be removed)
        assert_eq!(stationary, true);
        let r_stats = results.r.unwrap();
        let r_peak_jd = r_stats.peak_jd;
        let r_peak_mag = r_stats.peak_mag;
        let r_peak_mag_err = r_stats.peak_mag_err;
        let r_dt = r_stats.dt;
        // the original array was sorted and deduplicated,
        // so the r-band peak is now at index 1 (not 2)
        assert!((data[1].time - r_peak_jd).abs() < 1e-6);
        assert!((data[1].mag - r_peak_mag).abs() < 1e-6);
        assert!((data[1].mag_err - r_peak_mag_err).abs() < 1e-6);
        assert!((r_dt - 1.0).abs() < 1e-6);
        assert_eq!(r_stats.rising.is_some(), true);
        assert_eq!(r_stats.fading.is_none(), true);
        let rising_stats = r_stats.rising.clone().unwrap();
        let rising_nb_data = rising_stats.nb_data;
        let rising_dt = rising_stats.dt;
        assert_eq!(rising_nb_data, 2);
        assert!((rising_dt - 1.0).abs() < 1e-6);
    }

    #[test]
    fn test_per_band_properties_both_bands() {
        let mut data = vec![
            PhotometryMag {
                time: 2459000.5,
                mag: 20.5,
                mag_err: 0.1,
                band: Band::G,
            },
            PhotometryMag {
                time: 2459001.5,
                mag: 18.0,
                mag_err: 0.1,
                band: Band::G,
            }, // g peak
            PhotometryMag {
                time: 2459002.5,
                mag: 19.5,
                mag_err: 0.1,
                band: Band::G,
            },
            PhotometryMag {
                time: 2459001.0,
                mag: 17.5,
                mag_err: 0.1,
                band: Band::R,
            }, // r peak
            PhotometryMag {
                time: 2459003.5,
                mag: 21.0,
                mag_err: 0.1,
                band: Band::R,
            },
        ];
        prepare_photometry(&mut data);
        let (_, props, _) = analyze_photometry(&data);

        let last_jd = 2459003.5_f64;

        assert!((props.peakmag_g.unwrap() - 18.0).abs() < 1e-5);
        assert!((props.maxmag_g.unwrap() - 20.5).abs() < 1e-5);
        assert!((props.days_to_peak_g.unwrap() - 1.0).abs() < 1e-4); // 2459001.5 - 2459000.5
        assert!((props.days_since_peak_g.unwrap() - (last_jd - 2459001.5) as f32).abs() < 1e-4);

        assert!((props.peakmag_r.unwrap() - 17.5).abs() < 1e-5);
        assert!((props.maxmag_r.unwrap() - 21.0).abs() < 1e-5);
        assert!((props.days_to_peak_r.unwrap() - 0.0).abs() < 1e-4); // peak == first r obs
        assert!((props.days_since_peak_r.unwrap() - (last_jd - 2459001.0) as f32).abs() < 1e-4);
    }

    #[test]
    fn test_per_band_properties_r_only() {
        let mut data = vec![
            PhotometryMag {
                time: 2459000.5,
                mag: 20.0,
                mag_err: 0.1,
                band: Band::R,
            },
            PhotometryMag {
                time: 2459002.5,
                mag: 18.5,
                mag_err: 0.1,
                band: Band::R,
            },
            PhotometryMag {
                time: 2459004.5,
                mag: 19.5,
                mag_err: 0.1,
                band: Band::R,
            },
        ];
        prepare_photometry(&mut data);
        let (_, props, _) = analyze_photometry(&data);

        assert!(props.peakmag_g.is_none());
        assert!(props.maxmag_g.is_none());
        assert!(props.days_to_peak_g.is_none());
        assert!(props.days_since_peak_g.is_none());

        assert!((props.peakmag_r.unwrap() - 18.5).abs() < 1e-5);
        assert!((props.maxmag_r.unwrap() - 20.0).abs() < 1e-5);
        assert!((props.days_to_peak_r.unwrap() - 2.0).abs() < 1e-4);
        assert!((props.days_since_peak_r.unwrap() - 2.0).abs() < 1e-4); // last_jd - peak = 4.5 - 2.5 = 2.0
    }

    #[test]
    fn test_per_band_properties_g_only() {
        let mut data = vec![
            PhotometryMag {
                time: 2459000.5,
                mag: 21.0,
                mag_err: 0.1,
                band: Band::G,
            },
            PhotometryMag {
                time: 2459001.5,
                mag: 19.0,
                mag_err: 0.1,
                band: Band::G,
            }, // peak
        ];
        prepare_photometry(&mut data);
        let (_, props, _) = analyze_photometry(&data);

        assert!(props.peakmag_r.is_none());
        assert!(props.maxmag_r.is_none());
        assert!(props.days_to_peak_r.is_none());
        assert!(props.days_since_peak_r.is_none());

        assert!((props.peakmag_g.unwrap() - 19.0).abs() < 1e-5);
        assert!((props.maxmag_g.unwrap() - 21.0).abs() < 1e-5);
        assert!((props.days_to_peak_g.unwrap() - 1.0).abs() < 1e-4);
        assert!((props.days_since_peak_g.unwrap() - 0.0).abs() < 1e-4); // peak == last obs
    }

    #[test]
    fn test_per_band_properties_single_obs_per_band() {
        let mut data = vec![
            PhotometryMag {
                time: 2459000.5,
                mag: 19.0,
                mag_err: 0.1,
                band: Band::G,
            },
            PhotometryMag {
                time: 2459000.5,
                mag: 18.5,
                mag_err: 0.1,
                band: Band::R,
            },
        ];
        prepare_photometry(&mut data);
        let (_, props, _) = analyze_photometry(&data);

        assert!((props.days_to_peak_g.unwrap() - 0.0).abs() < 1e-4);
        assert!((props.days_since_peak_g.unwrap() - 0.0).abs() < 1e-4);
        assert!((props.days_to_peak_r.unwrap() - 0.0).abs() < 1e-4);
        assert!((props.days_since_peak_r.unwrap() - 0.0).abs() < 1e-4);
        assert!((props.peakmag_g.unwrap() - 19.0).abs() < 1e-5);
        assert!((props.peakmag_r.unwrap() - 18.5).abs() < 1e-5);
        // single obs: peakmag == maxmag
        assert!((props.maxmag_g.unwrap() - 19.0).abs() < 1e-5);
        assert!((props.maxmag_r.unwrap() - 18.5).abs() < 1e-5);
    }
}

#[cfg(test)]
mod activity_tests {
    use super::*;

    #[test]
    fn test_ztf_aperture_excess_positive_when_aperture_brighter() {
        // Brighter aperture => smaller magnitude => positive excess.
        let a = ActivityMetrics::from_magnitudes(Some(18.0), Some(17.5));
        assert_eq!(a.aperture_excess, Some(0.5));

        let point = ActivityMetrics::from_magnitudes(Some(18.0), Some(18.0));
        assert_eq!(point.aperture_excess, Some(0.0));
    }

    #[test]
    fn test_lsst_flux_ratio_matches_the_magnitude_scale() {
        // A 1.585x aperture/psf flux ratio is 0.5 mag, so both surveys agree.
        let a = ActivityMetrics::from_fluxes(Some(100.0), Some(158.489));
        let excess = a.aperture_excess.unwrap();
        assert!((excess - 0.5).abs() < 1e-3, "got {excess}");
    }

    // Difference imaging routinely yields non-positive fluxes; a log of those is
    // not a measurement.
    #[test]
    fn test_zero_or_missing_fluxes_yield_no_measurement() {
        for (psf, ap) in [
            (Some(0.0), Some(10.0)),
            (Some(10.0), Some(0.0)),
            (None, Some(10.0)),
        ] {
            let a = ActivityMetrics::from_fluxes(psf, ap);
            assert!(a.aperture_excess.is_none());
        }
    }

    // A negative source measures the same way as a positive one.
    #[test]
    fn test_same_sign_negative_fluxes_measure_the_same_excess() {
        let positive = ActivityMetrics::from_fluxes(Some(100.0), Some(150.0));
        let negative = ActivityMetrics::from_fluxes(Some(-100.0), Some(-150.0));
        assert_eq!(positive.aperture_excess, negative.aperture_excess);
        assert!(positive.aperture_excess.expect("measured") > 0.0);
    }

    // The magnitudes are built from |flux|, so they agree with the flux path on
    // same-sign input -- and would silently disagree on mixed-sign input.
    #[test]
    fn test_flux_and_magnitude_paths_agree_on_same_sign_input() {
        for (psf, ap) in [(100.0f32, 150.0f32), (-100.0, -150.0)] {
            let (magpsf, _) = flux2mag(psf.abs(), 1.0, LSST_ZP_AB_NJY);
            let (magap, _) = flux2mag(ap.abs(), 1.0, LSST_ZP_AB_NJY);
            let from_flux = ActivityMetrics::from_fluxes(Some(psf), Some(ap))
                .aperture_excess
                .expect("measured");
            let from_mag = ActivityMetrics::from_magnitudes(Some(magpsf), Some(magap))
                .aperture_excess
                .expect("measured");
            assert!(
                (from_flux - from_mag).abs() < 1e-4,
                "{from_flux} vs {from_mag}"
            );
        }
    }

    #[test]
    fn test_mixed_sign_fluxes_yield_no_measurement() {
        for (psf, ap) in [(100.0, -150.0), (-100.0, 150.0)] {
            assert!(
                ActivityMetrics::from_fluxes(Some(psf), Some(ap))
                    .aperture_excess
                    .is_none(),
                "from_fluxes({psf}, {ap})"
            );
        }
    }

    // Both fluxes can be finite and positive and still produce a non-finite
    // ratio, so the inputs alone are not enough to guard on.
    #[test]
    fn test_finite_fluxes_with_an_overflowing_ratio_yield_no_measurement() {
        let a = ActivityMetrics::from_fluxes(Some(f32::MIN_POSITIVE), Some(f32::MAX));
        assert!(a.aperture_excess.is_none(), "got {:?}", a.aperture_excess);
    }

    #[test]
    fn test_non_finite_inputs_yield_no_measurement() {
        for (psf, ap) in [
            (Some(f32::INFINITY), Some(10.0)),
            (Some(10.0), Some(f32::INFINITY)),
            (Some(f32::INFINITY), Some(f32::INFINITY)),
            (Some(f32::NAN), Some(10.0)),
        ] {
            assert!(
                ActivityMetrics::from_fluxes(psf, ap)
                    .aperture_excess
                    .is_none(),
                "from_fluxes({psf:?}, {ap:?})"
            );
            assert!(
                ActivityMetrics::from_magnitudes(psf, ap)
                    .aperture_excess
                    .is_none(),
                "from_magnitudes({psf:?}, {ap:?})"
            );
        }
    }

    #[test]
    fn test_missing_magnitudes_yield_no_measurement() {
        let a = ActivityMetrics::from_magnitudes(Some(18.0), None);
        assert!(a.aperture_excess.is_none());
    }
}

#[cfg(test)]
mod goodness_of_fit_tests {
    use super::*;

    fn fit(x: &[f32], y: &[f32], s: &[f32]) -> BandRateProperties {
        weighted_least_squares_centered(x, y, s).expect("fit")
    }

    // Two points define a line exactly, leaving no degrees of freedom.
    /// Alerts enriched before chi2 and dof were reported have neither field.
    /// They must still read back, or every query touching one fails.
    #[test]
    fn test_a_fit_written_before_chi2_existed_still_deserializes() {
        // Copied from a production alert (ZTF25acjmhji, r.fading): `red_chi2`
        // is present and null, `chi2` and `dof` are absent entirely.
        let legacy = mongodb::bson::doc! {
            "rate": 0.360_560_804_605_484,
            "rate_error": 0.085_027_076_303_958_89,
            "red_chi2": mongodb::bson::Bson::Null,
            "nb_data": 2,
            "dt": 0.977_847_218_513_488_8,
        };
        let fit: BandRateProperties =
            mongodb::bson::from_document(legacy).expect("a pre-chi2 fit must still read");

        assert!(fit.chi2.is_none());
        assert!(fit.dof.is_none());
        assert!(fit.red_chi2.is_none());
        assert_eq!(fit.nb_data, 2);
    }

    /// A fit written since carries both, and zero stays distinguishable from
    /// absent -- a two-point fit really does have chi2 zero.
    #[test]
    fn test_a_two_point_fit_reports_zero_rather_than_absent() {
        let fit =
            weighted_least_squares_centered(&[0.0, 1.0], &[20.0, 19.0], &[0.1, 0.1]).expect("fit");
        assert_eq!(fit.dof, Some(0));
        assert!(fit.chi2.expect("chi2 is reported").abs() < 1e-9);
        assert!(fit.red_chi2.is_none());
    }

    #[test]
    fn test_two_point_fit_has_no_reduced_chi2_but_a_real_chi2() {
        let r = fit(&[0.0, 1.0], &[20.0, 19.0], &[0.1, 0.1]);
        assert_eq!(r.dof, Some(0));
        assert_eq!(r.nb_data, 2);
        let chi2 = r.chi2.expect("chi2");
        assert!(chi2.abs() < 1e-9, "exact fit, got chi2 = {}", chi2);
        assert!(r.red_chi2.is_none());
    }

    // chi2 is defined at every point count, so a sparse band is still cuttable.
    #[test]
    fn test_chi2_is_defined_for_every_fit_including_two_point() {
        for n in 2..6 {
            let x: Vec<f32> = (0..n).map(|i| i as f32).collect();
            let y: Vec<f32> = (0..n).map(|i| 20.0 - 0.1 * i as f32).collect();
            let s = vec![0.1_f32; n];
            let r = fit(&x, &y, &s);
            assert!(
                r.chi2.is_some_and(|c| c.is_finite()),
                "chi2 must be defined at n = {n}"
            );
            assert_eq!(r.dof, Some((n as i32) - 2));
            assert_eq!(r.red_chi2.is_some(), n > 2);
        }
    }

    #[test]
    fn test_reduced_chi2_is_chi2_over_dof() {
        // Three points not on a line, so the fit leaves a residual.
        let r = fit(&[0.0, 1.0, 2.0], &[20.0, 19.0, 19.5], &[0.1, 0.1, 0.1]);
        assert_eq!(r.dof, Some(1));
        let expected = r.chi2.expect("chi2") / r.dof.expect("dof") as f32;
        assert!((r.red_chi2.unwrap() - expected).abs() < 1e-6);
    }

    // A range cut on red_chi2 alone excludes a two-point band; chi2/dof does not.
    #[test]
    fn test_a_range_cut_on_reduced_chi2_alone_excludes_two_point_bands() {
        let sparse = fit(&[0.0, 1.0], &[20.0, 19.0], &[0.1, 0.1]);
        let clean = fit(&[0.0, 1.0, 2.0], &[20.0, 19.9, 19.8], &[0.1, 0.1, 0.1]);

        let passes_range_cut = |b: &BandRateProperties| b.red_chi2.is_some_and(|c| c <= 2.0);
        assert!(passes_range_cut(&clean));
        assert!(!passes_range_cut(&sparse), "this is the trap");

        // With chi2/dof the same intent is expressible without dropping it.
        let passes_with_dof = |b: &BandRateProperties| match (b.chi2, b.dof) {
            (Some(chi2), Some(dof)) => dof == 0 || chi2 <= 2.0 * dof as f32,
            _ => false,
        };
        assert!(passes_with_dof(&clean));
        assert!(passes_with_dof(&sparse));
    }
}

#[cfg(test)]
mod recent_window_tests {
    use super::*;

    fn point(time: f64, mag: f32, band: Band) -> PhotometryMag {
        PhotometryMag {
            time,
            mag,
            mag_err: 0.05,
            band,
        }
    }

    /// Years of flat history, then a genuine rise in the last few days. This is
    /// the case the unbounded fit gets wrong: it averages the real rise into a
    /// baseline stretching back years and reports a rate near zero.
    fn old_history_then_a_rise() -> Vec<PhotometryMag> {
        let mut lc = Vec::new();
        let mut t = 2_459_000.0;
        while t < 2_459_000.0 + 1200.0 {
            lc.push(point(t, 20.0, Band::G));
            t += 20.0;
        }
        let last = 2_459_000.0 + 1200.0;
        for (i, mag) in [19.5_f32, 19.0, 18.4, 17.9].iter().enumerate() {
            lc.push(point(last + 2.0 * i as f64, *mag, Band::G));
        }
        lc.sort_by(|a, b| a.time.partial_cmp(&b.time).unwrap());
        lc
    }

    #[test]
    fn test_recent_rate_is_steeper_than_the_whole_history_rate() {
        let (props, _, _) = analyze_photometry(&old_history_then_a_rise());
        let g = props.g.expect("g band");

        let whole = g.rising.expect("unbounded rising fit").rate;
        let recent = g
            .recent
            .as_ref()
            .expect("recent block")
            .rising
            .as_ref()
            .expect("recent rising fit")
            .rate;

        // Magnitudes fall as the object brightens, so a rise is a negative rate.
        assert!(
            recent < whole,
            "recent rate {recent} should be steeper than whole-history {whole}"
        );
        assert!(
            recent.abs() > 10.0 * whole.abs(),
            "the whole-history rate is diluted by the baseline: {whole} vs {recent}"
        );
    }

    #[test]
    fn test_recent_window_only_covers_the_configured_span() {
        let (props, _, _) = analyze_photometry(&old_history_then_a_rise());
        let recent = props.g.unwrap().recent.expect("recent block");
        assert_eq!(recent.window_days, RECENT_WINDOW_DAYS as f32);
        // 4 points in the burst plus the couple of baseline points inside 30 d.
        assert!(
            recent.nb_data >= 4 && recent.nb_data <= 8,
            "got {}",
            recent.nb_data
        );
    }

    /// Absence has to mean "no recent data", distinct from "recent data that
    /// cannot be fit" -- which is present with null fits.
    #[test]
    fn test_single_recent_point_reports_the_block_without_a_fit() {
        let lc = vec![
            point(2_459_000.0, 20.0, Band::G),
            point(2_459_400.0, 19.0, Band::G),
        ];
        let (props, _, _) = analyze_photometry(&lc);
        let recent = props
            .g
            .unwrap()
            .recent
            .expect("window holds the last point");
        assert_eq!(recent.nb_data, 1);
        assert!(recent.rising.is_none());
        assert!(recent.fading.is_none());
    }

    /// A band with nothing in the window gets no block at all, rather than a
    /// block full of nulls that reads as a failed fit.
    #[test]
    fn test_band_with_no_recent_detection_has_no_block() {
        let lc = vec![
            point(2_459_000.0, 20.0, Band::R),
            point(2_459_002.0, 19.5, Band::R),
            point(2_459_400.0, 19.0, Band::G),
        ];
        let (props, _, _) = analyze_photometry(&lc);
        assert!(
            props.r.unwrap().recent.is_none(),
            "r band last seen 400 d ago, well outside the window"
        );
        assert!(props.g.unwrap().recent.is_some());
    }

    /// The window is anchored to the newest detection in any band, so bands
    /// stay directly comparable.
    #[test]
    fn test_window_is_shared_across_bands() {
        let lc = vec![
            point(2_459_400.0, 19.0, Band::G),
            point(2_459_405.0, 18.5, Band::G),
            point(2_459_402.0, 19.2, Band::R),
            point(2_459_404.0, 18.9, Band::R),
        ];
        let (props, _, _) = analyze_photometry(&lc);
        let g = props.g.unwrap().recent.expect("g recent");
        let r = props.r.unwrap().recent.expect("r recent");
        assert_eq!(g.window_days, r.window_days);
        assert_eq!(g.nb_data, 2);
        assert_eq!(r.nb_data, 2);
    }
}

#[cfg(test)]
mod recent_avro_tests {
    use super::*;
    use crate::utils::derive_avro_schema::SerdavroWriter;
    use apache_avro::{AvroSchema, Writer};

    /// These reach Babamul through `append_serdavro`, which resolves every field
    /// the schema declares by name, so a nested optional that serializes as
    /// missing rather than null fails there while BSON stays happy. Cover both
    /// a populated and an absent `recent` block.
    #[test]
    fn test_recent_block_serializes_through_the_babamul_path() {
        let schema = PerBandProperties::get_schema();
        let band = weighted_least_squares_centered(
            &[0.0, 1.0, 2.0],
            &[20.0, 19.5, 19.0],
            &[0.05, 0.05, 0.05],
        );
        for (label, recent) in [
            ("recent absent", None),
            (
                "recent populated",
                Some(RecentProperties {
                    window_days: RECENT_WINDOW_DAYS as f32,
                    nb_data: 3,
                    peak_jd: 2_460_000.0,
                    peak_mag: 19.0,
                    rising: band.clone(),
                    fading: None,
                }),
            ),
        ] {
            let props = PerBandProperties {
                g: Some(BandProperties {
                    peak_jd: 2_460_000.0,
                    peak_mag: 19.0,
                    peak_mag_err: 0.05,
                    dt: 2.0,
                    rising: band.clone(),
                    fading: None,
                    recent,
                    last_day: None,
                    nb_data: 3,
                }),
                ..Default::default()
            };
            let mut writer = Writer::new(&schema, Vec::new());
            writer
                .append_serdavro(&props)
                .unwrap_or_else(|e| panic!("{label} failed to serialize to avro: {e}"));
        }
    }
}

#[cfg(test)]
mod rate_avro_tests {
    use super::*;
    use crate::utils::derive_avro_schema::SerdavroWriter;
    use apache_avro::{AvroSchema, Writer};

    fn fit(x: &[f32], y: &[f32], s: &[f32]) -> BandRateProperties {
        weighted_least_squares_centered(x, y, s).expect("fit")
    }

    // `append_serdavro` resolves every declared field by name, so a `None` that
    // serializes as missing rather than null fails there while BSON accepts it.
    #[test]
    fn test_band_rate_properties_serialize_with_and_without_reduced_chi2() {
        let schema = PerBandProperties::get_schema();
        for (label, band) in [
            (
                "three points, red_chi2 defined",
                fit(&[0.0, 1.0, 2.0], &[20.0, 19.0, 19.5], &[0.1; 3]),
            ),
            (
                "two points, red_chi2 null",
                fit(&[0.0, 1.0], &[20.0, 19.0], &[0.1; 2]),
            ),
        ] {
            let props = PerBandProperties {
                g: Some(BandProperties {
                    peak_jd: 2_460_000.0,
                    peak_mag: 19.0,
                    peak_mag_err: 0.1,
                    dt: 1.0,
                    rising: Some(band.clone()),
                    fading: Some(band),
                    recent: None,
                    last_day: None,
                    nb_data: 3,
                }),
                ..Default::default()
            };
            let mut writer = Writer::new(&schema, Vec::new());
            writer
                .append_serdavro(&props)
                .unwrap_or_else(|e| panic!("{label} failed to serialize to avro: {e}"));
        }
    }
}

#[cfg(test)]
mod outburst_tests {
    use super::*;
    use crate::utils::derive_avro_schema::SerdavroWriter;
    use apache_avro::{AvroSchema, Writer};

    fn steady(jd: f64, mag: f64, band: u8) -> (f64, Point) {
        (
            jd,
            Point {
                rh: 2.5,
                delta: 1.6,
                phase: 12.0,
                mag,
                mag_err: 0.04,
                band,
            },
        )
    }

    fn test_point(mag: f64, band: u8) -> Point {
        Point {
            rh: 2.5,
            delta: 1.6,
            phase: 12.0,
            mag,
            mag_err: 0.04,
            band,
        }
    }

    #[test]
    fn test_windows_narrow_to_the_points_they_contain() {
        let now = 2_460_000.0;
        // Brighter only in the last few days, so the short window sees a signal
        // the long one dilutes.
        let history = [
            steady(now - 25.0, 19.0, 1),
            steady(now - 20.0, 19.0, 1),
            steady(now - 3.0, 18.0, 1),
        ];
        let outburst =
            Outburst::from_history(&history, test_point(18.0, 1), now, None).expect("outburst");

        assert_eq!(outburst.d7, Some(0.0));
        assert_eq!(outburst.d14, Some(0.0));
        assert!(
            outburst.d30.expect("d30") > 0.0,
            "the wider window reaches the fainter history"
        );
        assert_eq!(outburst.points.len(), 3);
    }

    #[test]
    fn test_history_outside_every_window_still_yields_points() {
        let now = 2_460_000.0;
        // The caller cuts history to 30 days, so this cannot happen in
        // enrichment; it pins the behaviour if a caller ever passes more.
        let history = [steady(now - 90.0, 19.0, 1)];
        let outburst =
            Outburst::from_history(&history, test_point(18.0, 1), now, None).expect("outburst");
        assert!(outburst.d30.is_none());
        assert_eq!(outburst.points.len(), 1);
    }

    #[test]
    fn test_no_history_is_no_outburst() {
        assert!(Outburst::from_history(&[], test_point(18.0, 1), 2_460_000.0, None).is_none());
    }

    /// Only the test point's own band contributes to `points`, which is what
    /// makes each value independent of the window.
    #[test]
    fn test_points_hold_only_the_test_band() {
        let now = 2_460_000.0;
        let history = [steady(now - 1.0, 19.0, 2), steady(now - 2.0, 19.0, 1)];
        let outburst =
            Outburst::from_history(&history, test_point(18.0, 1), now, None).expect("outburst");
        assert_eq!(outburst.points.len(), 1);
        assert_eq!(outburst.points[0].jd, now - 2.0);
    }

    /// A fitted slope must actually reach the statistic. The geometry scaling
    /// runs through the phase function, so a curve fitted far from the
    /// population default has to give a different answer than the default does.
    #[test]
    fn test_a_fitted_slope_is_used_rather_than_the_default() {
        let now = 2_460_000.0;
        // Phase angles far apart, so the slope has something to act on.
        let history = [(
            now - 5.0,
            Point {
                rh: 2.5,
                delta: 1.6,
                phase: 3.0,
                mag: 19.0,
                mag_err: 0.04,
                band: 1,
            },
        )];
        let test = Point {
            rh: 2.5,
            delta: 1.6,
            phase: 25.0,
            mag: 19.0,
            mag_err: 0.04,
            band: 1,
        };

        let curve = PhaseCurve {
            h: 15.0,
            g12: 0.0,
            scatter: 0.05,
            n: 100,
        };
        let fitted = Outburst::from_history(&history, test, now, Some(&curve))
            .expect("fitted")
            .d7
            .expect("d7");
        let defaulted = Outburst::from_history(&history, test, now, None)
            .expect("defaulted")
            .d7
            .expect("d7");

        assert!(
            (fitted - defaulted).abs() > 1e-3,
            "g12 = {} gave the same answer as the default {DEFAULT_G12} ({fitted} vs {defaulted})",
            curve.g12
        );
    }

    /// `append_serdavro` resolves every declared field by name, so a nested
    /// optional that serializes as missing rather than null fails on the Babamul
    /// path while BSON accepts it. Cover both an absent and a populated block.
    #[test]
    fn test_outburst_serializes_through_the_babamul_path() {
        let schema = ActivityMetrics::get_schema();
        for (label, outburst) in [
            ("outburst absent", None),
            (
                "outburst populated",
                Some(Outburst {
                    d7: Some(1.5),
                    d14: None,
                    d30: Some(0.9),
                    points: vec![OutburstPoint {
                        jd: 2_460_000.0,
                        sigma: 1.5,
                    }],
                    scatter: Some(0.08),
                    baseline: Some(4.2),
                }),
            ),
        ] {
            let morphology = outburst.as_ref().map(|_| Morphology {
                nights: 2,
                extended_nights: 1,
                seeratio: Some(0.7),
                classtar: None,
            });
            let metrics = ActivityMetrics {
                aperture_excess: Some(0.1),
                outburst,
                morphology,
            };
            let mut writer = Writer::new(&schema, Vec::new());
            writer
                .append_serdavro(&metrics)
                .unwrap_or_else(|e| panic!("{label} failed to serialize to avro: {e}"));
        }
    }
}
