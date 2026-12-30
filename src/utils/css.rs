//! Catalina Sky Survey tracklets, as archived in the PDS bundle.
//!
//! CSS publishes the output of its own moving-object search, not just images:
//! `.mtds` files hold the tracklets its pipeline built, `.dets` the ones put to
//! validation, and `.rjct` and `.fail` the ones validation turned down, which
//! CSS never reported to the MPC. Reading them lets a
//! search link CSS tracklets alongside tracklets found here, which reaches
//! objects neither survey sees often enough on its own.
//!
//! Bundle layout is `tel/yyyy/yyMmmdd/`, where `tel` is the MPC code, so the
//! site an observation came from is known from its path.

use crate::utils::linking::{fit_tracklet, Detection, Tracklet, TrackletConfig};
use crate::utils::sso_geometry::Site;
use std::collections::{BTreeMap, HashSet};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, clap::ValueEnum)]
pub enum Products {
    Unreported,
    Dets,
    Mtds,
}

impl Products {
    pub fn extensions(self) -> &'static [&'static str] {
        match self {
            Products::Unreported => &["dets", "rjct", "fail"],
            Products::Dets => &["dets"],
            Products::Mtds => &["mtds"],
        }
    }

    pub fn tracklet_file(self) -> &'static str {
        match self {
            Products::Mtds => "mtds",
            Products::Unreported | Products::Dets => "dets",
        }
    }
}

/// Tracklet numbers named in a `.rjct` or `.fail` file, which are MPC
/// 80-column lines.
pub fn unreported_tracklets(text: &str) -> HashSet<String> {
    text.lines()
        .filter(|line| line.len() >= 80)
        .filter_map(|line| line.get(8..12))
        .map(str::to_string)
        .collect()
}

/// One night's tracklets from one CSS field.
#[derive(Debug, Clone)]
pub struct CssTracklets {
    /// MPC code of the telescope, which fixes the site the astrometry is from.
    pub mpc_code: String,
    pub site: Site,
    pub tracklets: Vec<Tracklet>,
    pub detections: Vec<Detection>,
}

/// Parse a `.mtds`, `.dets` or `.rjct` file. They share the DETSV2 layout.
///
/// `mpc_code` comes from the archive path rather than the file, which carries
/// no site of its own. CSS supplies the grouping and [`fit_tracklet`] supplies
/// the fit, so the result is the same representation the linker already takes.
///
/// Detection ids are synthesised from the source id and the epoch: a CSS source
/// id is unique only within its exposure, so using it alone would collide
/// across a night.
pub fn parse_dets(
    text: &str,
    mpc_code: &str,
    cfg: &TrackletConfig,
    keep: Option<&HashSet<String>>,
) -> Result<CssTracklets, String> {
    let site = Site::from_mpc_code(mpc_code)
        .ok_or_else(|| format!("unknown MPC observatory code {mpc_code}"))?;
    let cfg = TrackletConfig {
        max_rms_arcsec: cfg.max_rms_arcsec.max(3.0 * site.astrometric_sigma_arcsec),
        ..cfg.clone()
    };
    let mut lines = text.lines();
    let header = lines.next().unwrap_or_default().trim();
    if !header.starts_with("DETSV") {
        return Err(format!("not a DETS file: first line is {header:?}"));
    }

    let mut detections: Vec<Detection> = Vec::new();
    // Tracklets arrive as consecutive runs sharing a leading id, so members are
    // gathered by that id rather than assumed contiguous.
    let mut groups: Vec<(String, Vec<Detection>)> = Vec::new();
    for line in lines {
        let f: Vec<&str> = line.split_whitespace().collect();
        // The exposure manifest between the header and the detections is
        // `<file> <jd>`, which is two fields; a detection has many more.
        if f.len() < 9 {
            continue;
        }
        let (Ok(jd), Ok(ra_hours), Ok(dec), Ok(source_id)) = (
            f[3].parse::<f64>(),
            f[4].parse::<f64>(),
            f[5].parse::<f64>(),
            f[2].parse::<i64>(),
        ) else {
            continue;
        };
        if source_id <= 0 || keep.is_some_and(|keep| !keep.contains(f[0])) {
            continue;
        }
        // RA is in hours here, Dec in degrees; confirmed against the matching
        // `.mpcd`, whose sexagesimal RA is the same angle.
        let ra = ra_hours * 15.0;
        if !(0.0..=360.0).contains(&ra) || !(-90.0..=90.0).contains(&dec) {
            return Err(format!("position out of range on line {line:?}"));
        }
        let det = Detection {
            id: detection_id(source_id, jd),
            jd,
            ra,
            dec,
            mag: f[8].parse::<f64>().ok().filter(|m| *m > 0.0 && *m < 40.0),
            mag_err: None,
            band: Some('G'),
            // From the archive path, not the file: this is the whole point.
            site: Some(site),
        };
        detections.push(det);
        let key = f[0].to_string();
        match groups.last_mut() {
            Some((k, members)) if *k == key => members.push(det),
            _ => groups.push((key, vec![det])),
        }
    }

    let tracklets = groups
        .into_iter()
        .filter_map(|(_, mut members)| {
            members.sort_by(|a, b| a.jd.partial_cmp(&b.jd).unwrap_or(std::cmp::Ordering::Equal));
            fit_tracklet(&members, &cfg)
        })
        .collect();

    Ok(CssTracklets {
        mpc_code: mpc_code.to_string(),
        site,
        tracklets,
        detections,
    })
}

/// A stable id for one detection.
///
/// CSS source ids repeat between exposures, so the epoch is mixed in. The
/// epoch is quantised to a millisecond, which is far finer than any cadence and
/// keeps the id reproducible across reads of the same file. Negative, so it
/// can never be a ZTF candid.
fn detection_id(source_id: i64, jd: f64) -> i64 {
    let millis = (jd * 86_400_000.0).round() as i64;
    // Keeps both parts in range: a CSS source id fits well inside 2^24.
    -1 - ((millis.rem_euclid(1 << 39)) << 24 | (source_id.rem_euclid(1 << 24)))
}

/// The public PDS mirror of the CSS archive, which needs no credentials.
const ARCHIVE: &str = "https://pds-css-archive.s3.us-west-2.amazonaws.com";
const BUNDLE: &str = "sbn/gbo.ast.catalina.survey/data_derived";

/// The archive path for one telescope's night, e.g. `G96/2025/25Sep30`.
///
/// Nights are named the way the bundle names them, which is the UTC date of
/// the following morning in `yyMmmdd`.
pub fn archive_prefix(mpc_code: &str, night: chrono::NaiveDate) -> String {
    format!(
        "{BUNDLE}/{mpc_code}/{}/{}",
        night.format("%Y"),
        night.format("%y%b%d")
    )
}

/// What one telescope-night's fetch found and took.
///
/// `found` separates a night the archive does not have yet from one already
/// cached, which otherwise look the same to a caller counting downloads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Fetched {
    /// Tracklet files the archive holds for the night.
    pub found: usize,
    /// Of those, the ones downloaded now rather than already present.
    pub fetched: usize,
    /// Of those, the ones that could not be downloaded, left for the next run.
    pub failed: usize,
}

/// Download one telescope-night's files with `extensions` into `dir`, skipping
/// any already there.
///
/// A night absent from the archive returns `found: 0` rather than an error:
/// PDS ingest lags observing by days to weeks, so most nights a nightly job
/// asks for will not be there, and that is expected rather than a failure.
/// `dir` is left uncreated in that case, so an empty directory never stands in
/// for a night that was fetched.
pub async fn fetch_night(
    client: &reqwest::Client,
    mpc_code: &str,
    night: chrono::NaiveDate,
    dir: &std::path::Path,
    extensions: &[&str],
) -> Result<Fetched, String> {
    let prefix = archive_prefix(mpc_code, night);
    let mut keys = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let mut params = vec![
            ("list-type", "2".to_string()),
            ("prefix", format!("{prefix}/")),
        ];
        if let Some(token) = token {
            params.push(("continuation-token", token));
        }
        let url = reqwest::Url::parse_with_params(&format!("{ARCHIVE}/"), &params)
            .map_err(|e| format!("listing {prefix}: {e}"))?;
        let listing = client
            .get(url)
            .send()
            .await
            .and_then(reqwest::Response::error_for_status)
            .map_err(|e| format!("listing {prefix}: {e}"))?
            .text()
            .await
            .map_err(|e| format!("listing {prefix}: {e}"))?;
        keys.extend(keys_with(&listing, extensions));
        token = next_token(&listing);
        if token.is_none() {
            break;
        }
    }

    if keys.is_empty() {
        return Ok(Fetched {
            found: 0,
            fetched: 0,
            failed: 0,
        });
    }
    std::fs::create_dir_all(dir).map_err(|e| format!("creating {}: {e}", dir.display()))?;
    let (mut fetched, mut failed) = (0, 0);
    for key in keys.iter() {
        let Some(name) = key.rsplit('/').next() else {
            continue;
        };
        if dir.join(name).exists() {
            continue;
        }
        match download(client, key, dir, name).await {
            Ok(()) => fetched += 1,
            Err(e) => {
                tracing::warn!("{e}");
                failed += 1;
            }
        }
    }
    Ok(Fetched {
        found: keys.len(),
        fetched,
        failed,
    })
}

async fn download(
    client: &reqwest::Client,
    key: &str,
    dir: &std::path::Path,
    name: &str,
) -> Result<(), String> {
    let body = client
        .get(format!("{ARCHIVE}/{key}"))
        .send()
        .await
        .and_then(reqwest::Response::error_for_status)
        .map_err(|e| format!("fetching {key}: {e}"))?
        .bytes()
        .await
        .map_err(|e| format!("fetching {key}: {e}"))?;
    let partial = dir.join(format!("{name}.part"));
    std::fs::write(&partial, &body)
        .and_then(|()| std::fs::rename(&partial, dir.join(name)))
        .map_err(|e| format!("writing {}: {e}", partial.display()))
}

fn next_token(listing: &str) -> Option<String> {
    if !listing.contains("<IsTruncated>true</IsTruncated>") {
        return None;
    }
    listing
        .split("<NextContinuationToken>")
        .nth(1)?
        .split("</NextContinuationToken>")
        .next()
        .map(str::to_string)
}

/// The keys in an S3 listing with one of `extensions`.
///
/// Scanned rather than parsed as XML: the listing has one element worth
/// reading and a parser would be a dependency for nothing.
fn keys_with(listing: &str, extensions: &[&str]) -> Vec<String> {
    listing
        .split("<Key>")
        .skip(1)
        .filter_map(|chunk| chunk.split("</Key>").next())
        .filter(|key| {
            key.rsplit_once('.')
                .is_some_and(|(_, ext)| extensions.contains(&ext))
        })
        .map(str::to_string)
        .collect()
}

/// The survey telescopes; the archive's others follow up known targets.
const SITES: [&str; 2] = ["G96", "703"];

/// Kept between runs, so the overlapping windows of a rerun fetch each night once.
const CACHE: &str = "css_cache";

const SSH_KEY: &str = "css_ssh_key";

const UNREPORTED: [&str; 2] = ["rjct", "fail"];

async fn sync_night(
    server: &str,
    mpc_code: &str,
    night: chrono::NaiveDate,
    cache: &Path,
) -> Result<(), String> {
    let (host, port) = server.split_once(':').unwrap_or((server, "22"));
    let year = format!("{host}:/archive/{mpc_code}/{}", night.format("%Y"));
    let name = night.format("%y%b%d");
    let output = tokio::process::Command::new("rsync")
        .args(["-rtR", "--mkpath", "--ignore-missing-args", "--timeout=60"])
        .arg("--include=*/")
        .args(UNREPORTED.map(|extension| format!("--include=*.{extension}")))
        .arg("--exclude=*")
        .arg("-e")
        .arg(format!(
            "ssh -p {port} -i {SSH_KEY} -o BatchMode=yes -o ConnectTimeout=30 -o StrictHostKeyChecking=accept-new"
        ))
        .arg(format!("{year}/./{name}"))
        .arg(format!("{year}/transfer/./{name}"))
        .arg(cache.join(""))
        .output()
        .await
        .map_err(|e| format!("running rsync: {e}"))?;
    if output.status.success() {
        Ok(())
    } else {
        Err(format!(
            "copying {mpc_code} {night}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ))
    }
}

pub async fn load_unreported(
    first: i64,
    last: i64,
    mut server: Option<&str>,
) -> Result<(Vec<Detection>, Vec<Tracklet>), String> {
    let client = reqwest::Client::builder()
        .connect_timeout(std::time::Duration::from_secs(30))
        .read_timeout(std::time::Duration::from_secs(60))
        .build()
        .map_err(|e| format!("building an http client: {e}"))?;
    let (mut detections, mut tracklets) = (Vec::new(), Vec::new());
    for night in first..=last {
        // A night's observations fall on the UTC date of JD `night + 0.5`, which names it.
        let Some(date) = chrono::DateTime::from_timestamp((night - 2_440_587) * 86_400, 0)
            .map(|t| t.date_naive())
        else {
            continue;
        };
        for code in SITES {
            let cache = Path::new(CACHE).join(code);
            let dir = cache.join(date.format("%y%b%d").to_string());
            if let Some(address) = server {
                if let Err(error) = sync_night(address, code, date, &cache).await {
                    tracing::warn!(%error, "CSS's server failed, reading its public archive");
                    server = None;
                }
            }
            if server.is_none() {
                let fetched = fetch_night(&client, code, date, &dir, &UNREPORTED).await?;
                if fetched.failed > 0 {
                    return Err(format!(
                        "{code} {date}: {} files not fetched",
                        fetched.failed
                    ));
                }
            }
            if dir.is_dir() {
                let (found, fitted) = read_night(&dir, code)?;
                detections.extend(found);
                tracklets.extend(fitted);
            }
        }
    }
    Ok((detections, tracklets))
}

/// `.rjct` and `.fail` hold full 80-column observations; `.dets` only start in 2021.
pub fn parse_unreported(
    text: &str,
    mpc_code: &str,
    cfg: &TrackletConfig,
) -> Result<CssTracklets, String> {
    let site = Site::from_mpc_code(mpc_code)
        .ok_or_else(|| format!("unknown MPC observatory code {mpc_code}"))?;
    let slot = SITES
        .iter()
        .position(|code| *code == mpc_code)
        .ok_or_else(|| format!("{mpc_code} is not one of CSS's survey telescopes"))?
        as i64;
    let cfg = TrackletConfig {
        max_rms_arcsec: cfg.max_rms_arcsec.max(3.0 * site.astrometric_sigma_arcsec),
        ..cfg.clone()
    };
    let mut groups: BTreeMap<String, Vec<Detection>> = BTreeMap::new();
    for line in text
        .lines()
        .filter(|line| line.len() >= 80 && line.is_ascii())
    {
        let numbers = |at: std::ops::Range<usize>| -> Option<[f64; 3]> {
            let parsed: Vec<f64> = line[at]
                .split_whitespace()
                .map(|s| s.parse().ok())
                .collect::<Option<_>>()?;
            parsed.try_into().ok()
        };
        let (Some([year, month, day]), Some([h, m, s]), Some([d, dm, ds]), Ok(number)) = (
            numbers(15..32),
            numbers(32..44),
            numbers(44..56),
            line[8..12].parse::<i64>(),
        ) else {
            continue;
        };
        // A blank magnitude is a position CSS predicted but did not detect.
        let Ok(mag) = line[65..70].trim().parse::<f64>() else {
            continue;
        };
        let Some(midnight) = chrono::NaiveDate::from_ymd_opt(year as i32, month as u32, day as u32)
            .and_then(|date| date.and_hms_opt(0, 0, 0))
        else {
            continue;
        };
        let jd = midnight.and_utc().timestamp() as f64 / 86_400.0 + 2_440_587.5 + day.fract();
        let sign = if line.as_bytes()[44] == b'-' {
            -1.0
        } else {
            1.0
        };
        let ra = (h + m / 60.0 + s / 3600.0) * 15.0;
        let dec = sign * (d.abs() + dm / 60.0 + ds / 3600.0);
        if !(0.0..360.0).contains(&ra) || !(-90.0..=90.0).contains(&dec) {
            return Err(format!("position out of range on line {line:?}"));
        }
        groups
            .entry(format!("{}{}", &line[..7], &line[8..12]))
            .or_default()
            .push(Detection {
                id: detection_id(number + 10_000 * slot, jd),
                jd,
                ra,
                dec,
                mag: Some(mag).filter(|m| *m > 0.0 && *m < 40.0),
                mag_err: None,
                band: Some('G'),
                site: Some(site),
            });
    }
    let detections = groups.values().flatten().copied().collect();
    let tracklets = groups
        .into_values()
        .filter_map(|mut members| {
            members.sort_by(|a, b| a.jd.total_cmp(&b.jd));
            fit_tracklet(&members, &cfg)
        })
        .collect();
    Ok(CssTracklets {
        mpc_code: mpc_code.to_string(),
        site,
        tracklets,
        detections,
    })
}

/// The tracklets a night's `.rjct` and `.fail` files hold, and their detections.
fn read_night(dir: &Path, code: &str) -> Result<(Vec<Detection>, Vec<Tracklet>), String> {
    let entries = std::fs::read_dir(dir).map_err(|e| format!("reading {}: {e}", dir.display()))?;
    let (mut detections, mut tracklets) = (Vec::new(), Vec::new());
    for path in entries.flatten().map(|entry| entry.path()) {
        if !path
            .extension()
            .and_then(|e| e.to_str())
            .is_some_and(|e| UNREPORTED.contains(&e))
        {
            continue;
        }
        match std::fs::read_to_string(&path)
            .map_err(|e| e.to_string())
            .and_then(|text| parse_unreported(&text, code, &TrackletConfig::default()))
        {
            Ok(parsed) => {
                let fitted: HashSet<i64> = parsed
                    .tracklets
                    .iter()
                    .flat_map(|t| t.ids.iter().copied())
                    .collect();
                detections.extend(
                    parsed
                        .detections
                        .into_iter()
                        .filter(|d| fitted.contains(&d.id)),
                );
                tracklets.extend(parsed.tracklets);
            }
            Err(e) => tracing::warn!("{}: {e}", path.display()),
        }
    }
    Ok((detections, tracklets))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// One real field from G96 on 2025-09-30, trimmed to two tracklets. The
    /// positions are the archived ones, so the units are pinned by real data.
    const SAMPLE: &str = "DETSV2.0
4 / 4
G96_20250930_2B_FHAUM2_01_0001.arch.fz 2460948.72339281
G96_20250930_2B_FHAUM2_01_0002.arch.fz 2460948.73249624
0001      1      46753 2460948.72339281 23.970943  42.77386   2826.223   2461.065  20.77     2.33    1.415 -84.2
0001      2      50142 2460948.73249624 23.970900  42.76982   2822.627   2554.892  20.80     1.45    1.125   6.5
0002      1      97313 2460948.72339281 23.897884  43.80877   4732.821   4902.604  21.62     0.54    1.015 -72.4
0002      2     105048 2460948.73249624 23.897713  43.80590   4732.590   4999.934  22.40     0.10    1.999   0.0
0002      3          0 2460948.74194118 23.897547  43.80302   4722.612   5078.380   0.00     1.00    1.000   0.0
";

    /// Turns down the sample's second tracklet.
    const RJCT: &str =
        "1FHAUM210002  C2025 09 30.22339 23 53 52.38 +43 48 31.6          21.6 G      G96 
1FHAUM220002  C2025 09 30.23250 23 53 51.77 +43 48 21.2          22.4 G      G96 
1FHAUM230002  C2025 09 30.24194 23 53 51.17 +43 48 10.9                      G96 
";

    /// The archived `.mpcd` for this detection reads 23 58 15.39 +42 46 25.9,
    /// which is the same angle only if the file's RA is in hours.
    #[test]
    fn test_ra_is_read_as_hours() {
        let parsed =
            parse_dets(SAMPLE, "G96", &TrackletConfig::default(), None).expect("the sample parses");
        let first = &parsed.detections[0];
        let mpcd_ra = (23.0 + 58.0 / 60.0 + 15.39 / 3600.0) * 15.0;
        let mpcd_dec = 42.0 + 46.0 / 60.0 + 25.9 / 3600.0;
        assert!(
            (first.ra - mpcd_ra).abs() < 1e-4,
            "ra {} should match the mpcd angle {mpcd_ra}",
            first.ra
        );
        assert!((first.dec - mpcd_dec).abs() < 1e-4, "dec {}", first.dec);
    }

    #[test]
    fn test_groups_detections_into_tracklets() {
        let parsed =
            parse_dets(SAMPLE, "G96", &TrackletConfig::default(), None).expect("the sample parses");
        assert_eq!(parsed.detections.len(), 4);
        assert_eq!(parsed.tracklets.len(), 2);
        assert!(parsed.tracklets.iter().all(|t| t.ids.len() == 2));
        assert_eq!(parsed.mpc_code, "G96");
    }

    /// The site comes from the path, and it is not the one ZTF would assume.
    #[test]
    fn test_the_site_is_the_telescope_that_observed() {
        let parsed =
            parse_dets(SAMPLE, "G96", &TrackletConfig::default(), None).expect("the sample parses");
        assert_eq!(parsed.site, crate::utils::sso_geometry::MT_LEMMON);
        assert_ne!(parsed.site, crate::utils::sso_geometry::ZTF);
        assert!(
            parse_dets(SAMPLE, "ZZZ", &TrackletConfig::default(), None).is_err(),
            "an unknown code is an error"
        );
    }

    /// A source id repeats between exposures, so ids must not collide.
    #[test]
    fn test_detection_ids_are_unique_across_a_night() {
        let parsed =
            parse_dets(SAMPLE, "G96", &TrackletConfig::default(), None).expect("the sample parses");
        let unique: std::collections::HashSet<i64> =
            parsed.detections.iter().map(|d| d.id).collect();
        assert_eq!(unique.len(), parsed.detections.len());
        assert!(parsed.detections.iter().all(|d| d.id < 0));
        // The same source id at two epochs is two detections.
        assert_ne!(
            detection_id(46753, 2460948.72339281),
            detection_id(46753, 2460948.73249624)
        );
    }

    /// The rate is what links a tracklet to the next night, so it has to carry
    /// the cos(dec) the sky imposes rather than raw RA difference.
    #[test]
    fn test_rates_are_on_the_sky() {
        let parsed =
            parse_dets(SAMPLE, "G96", &TrackletConfig::default(), None).expect("the sample parses");
        let t = &parsed.tracklets[0];
        let dt = 2460948.73249624 - 2460948.72339281;
        let expected_dec = (42.76982 - 42.77386) / dt;
        assert!(
            (t.dec_rate_deg_per_day - expected_dec).abs() < 1e-4,
            "dec rate {}",
            t.dec_rate_deg_per_day
        );
        let expected_ra = (23.970900 - 23.970943) * 15.0 * 42.77386_f64.to_radians().cos() / dt;
        assert!(
            (t.ra_rate_deg_per_day - expected_ra).abs() < 1e-4,
            "ra rate {}",
            t.ra_rate_deg_per_day
        );
    }

    /// The bundle names a night by the UTC date of the following morning, in
    /// the abbreviated form its directories use.
    #[test]
    fn test_the_archive_path_matches_the_bundle_layout() {
        let night = chrono::NaiveDate::from_ymd_opt(2025, 9, 30).expect("a date");
        assert_eq!(
            archive_prefix("G96", night),
            "sbn/gbo.ast.catalina.survey/data_derived/G96/2025/25Sep30"
        );
        let january = chrono::NaiveDate::from_ymd_opt(2026, 1, 5).expect("a date");
        assert_eq!(
            archive_prefix("703", january),
            "sbn/gbo.ast.catalina.survey/data_derived/703/2026/26Jan05"
        );
    }

    /// A listing carries every product for the night; only the tracklets are
    /// wanted, and a truncated or empty one must not panic.
    #[test]
    fn test_only_tracklet_keys_are_taken_from_a_listing() {
        let listing = "<ListBucketResult>\
            <Contents><Key>a/b/G96_1.mtds</Key></Contents>\
            <Contents><Key>a/b/G96_1.arch.fz</Key></Contents>\
            <Contents><Key>a/b/G96_1.rjct</Key></Contents>\
            <Contents><Key>a/b/G96_2.mtds</Key></Contents>\
            </ListBucketResult>";
        assert_eq!(
            keys_with(listing, &["mtds"]),
            vec!["a/b/G96_1.mtds", "a/b/G96_2.mtds"]
        );
        assert_eq!(
            keys_with(listing, Products::Unreported.extensions()),
            vec!["a/b/G96_1.rjct"]
        );
        assert!(keys_with("", &["mtds"]).is_empty());
        assert!(keys_with("<ListBucketResult></ListBucketResult>", &["mtds"]).is_empty());
    }

    #[test]
    fn test_a_truncated_listing_names_the_next_page() {
        let truncated = "<ListBucketResult><IsTruncated>true</IsTruncated>\
            <Contents><Key>a/b/G96_1.mtds</Key></Contents>\
            <NextContinuationToken>1x/Ab+c=</NextContinuationToken></ListBucketResult>";
        assert_eq!(next_token(truncated).as_deref(), Some("1x/Ab+c="));
        let last = "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>";
        assert_eq!(next_token(last), None);
    }

    #[test]
    fn test_unreported_keeps_only_the_tracklets_validation_turned_down() {
        let keep = unreported_tracklets(RJCT);
        assert_eq!(keep, HashSet::from(["0002".to_string()]));
        let parsed = parse_dets(SAMPLE, "G96", &TrackletConfig::default(), Some(&keep))
            .expect("the sample parses");
        assert_eq!(parsed.tracklets.len(), 1);
        assert_eq!(parsed.detections.len(), 2);
    }

    #[test]
    fn test_a_night_reads_the_tracklets_its_rjct_and_fail_files_hold() {
        let dir = tempfile::tempdir().expect("a temporary directory");
        for (name, text) in [("G96_1.dets", SAMPLE), ("G96_1.rjct", RJCT)] {
            std::fs::write(dir.path().join(name), text).expect("the file is written");
        }
        let (found, tracklets) = read_night(dir.path(), "G96").expect("the night reads");
        assert_eq!((found.len(), tracklets.len()), (2, 1));
        let archived = parse_dets(SAMPLE, "G96", &TrackletConfig::default(), None)
            .expect("the sample parses")
            .detections[2];
        assert!((found[0].jd - archived.jd).abs() < 1e-5);
        assert!((found[0].ra - archived.ra).abs() < 1e-4);
        assert!((found[0].dec - archived.dec).abs() < 1e-4);
        assert!(found
            .iter()
            .all(|d| d.site == Some(crate::utils::sso_geometry::MT_LEMMON)));
    }

    #[test]
    fn test_a_non_dets_file_is_refused() {
        assert!(parse_dets(
            "something else\n1 2 3\n",
            "G96",
            &TrackletConfig::default(),
            None
        )
        .is_err());
    }
}
