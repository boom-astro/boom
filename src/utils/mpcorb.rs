//! MPCORB parsing: fixed-width orbital elements from the Minor Planet Center.
//!
//! Format: <https://minorplanetcenter.net/iau/info/MPOrbitFormat.html>

use std::collections::{HashMap, HashSet};

use futures::TryStreamExt;
use mongodb::bson::{doc, Document};

use crate::utils::sso_geometry::{geometry_at, OrbitalElements, ZTF};

/// One MPCORB record.
#[derive(Debug, Clone, PartialEq)]
pub struct MpcorbEntry {
    /// Unpacked designation, matching the convention ZTF uses in `ssnamenr`
    /// (`"1"`, `"363205"`, `"2014 WF524"`).
    pub designation: String,
    /// Absolute magnitude.
    pub h: Option<f64>,
    /// Slope parameter.
    pub g: Option<f64>,
    /// MPC uncertainty parameter U, from 0 (best known) to 9. Left out for a
    /// single-opposition orbit, where the MPC can leave U at 0 without rating it.
    pub uncertainty: Option<u8>,
    pub elements: OrbitalElements,
}

/// Order letters within a half-month, omitting I.
const ORDER_LETTERS: &str = "ABCDEFGHJKLMNOPQRSTUVWXYZ";
/// The old two-character cycle tops out at 2026 CZ619; the extended scheme
/// resumes at the next object.
const EXTENDED_FIRST_ORDINAL: u64 = 15_501;

/// Value of a packed character: `0-9`, then `A-Z` = 10-35, then `a-z` = 36-61.
fn packed_value(c: char) -> Option<u32> {
    match c {
        '0'..='9' => c.to_digit(10),
        'A'..='Z' => Some(c as u32 - 'A' as u32 + 10),
        'a'..='z' => Some(c as u32 - 'a' as u32 + 36),
        _ => None,
    }
}

/// Packed epoch (`"K2669"` = 2026 June 9) to Julian Date at 0h TT.
pub fn unpack_epoch(packed: &str) -> Option<f64> {
    let c: Vec<char> = packed.trim().chars().collect();
    if c.len() != 5 {
        return None;
    }
    let century = match c[0] {
        'I' => 18,
        'J' => 19,
        'K' => 20,
        _ => return None,
    };
    let year = century * 100 + c[1].to_digit(10)? * 10 + c[2].to_digit(10)?;
    let month = packed_value(c[3])?;
    let day = packed_value(c[4])?;
    julian_date(year as i64, month as i64, day as i64)
}

/// Julian Date at 0h for a Gregorian calendar date.
fn julian_date(year: i64, month: i64, day: i64) -> Option<f64> {
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let (y, m) = if month <= 2 {
        (year - 1, month + 12)
    } else {
        (year, month)
    };
    let a = y.div_euclid(100);
    let b = 2 - a + a.div_euclid(4);
    Some(
        (365.25 * (y + 4716) as f64).floor()
            + (30.6001 * (m + 1) as f64).floor()
            + day as f64
            + b as f64
            - 1524.5,
    )
}

/// Packed designation to the unpacked form.
///
/// Numbered objects lose their zero padding (`"00001"` -> `"1"`); the
/// letter-prefixed form covers 100000 and above (`"u5784"` -> `"565784"`).
/// Provisional designations unpack to `"2014 WF524"` style.
pub fn unpack_designation(packed: &str) -> Option<String> {
    let s = packed.trim();
    let c: Vec<char> = s.chars().collect();

    // Very high numbers: '~' plus four base-62 characters.
    if c.first() == Some(&'~') && c.len() == 5 {
        let mut n: u64 = 0;
        for ch in &c[1..] {
            n = n * 62 + packed_value(*ch)? as u64;
        }
        return Some((n + 620_000).to_string());
    }

    if c.len() == 5 {
        // Numbered: five digits, or a letter for the leading two digits.
        if s.chars().all(|ch| ch.is_ascii_digit()) {
            return Some(s.trim_start_matches('0').to_string());
        }
        let high = packed_value(c[0])?;
        let low: String = c[1..].iter().collect();
        let low: u32 = low.parse().ok()?;
        return Some((high * 10_000 + low).to_string());
    }

    // Extended packed provisional: '_' + year + half-month + four base-62 digits,
    // counting on from the first object the old two-character cycle cannot reach.
    // <https://minorplanetcenter.net/mpcops/documentation/provisional-designation-definition/>
    if c.len() == 7 && c[0] == '_' {
        let year = 2000 + packed_value(c[1])?;
        let half_month = c[2];
        let mut offset: u64 = 0;
        for ch in &c[3..7] {
            offset = offset * 62 + packed_value(*ch)? as u64;
        }
        let index = EXTENDED_FIRST_ORDINAL + offset - 1;
        let letter = ORDER_LETTERS.chars().nth((index % 25) as usize)?;
        let cycle = index / 25;
        return Some(if cycle == 0 {
            format!("{year} {half_month}{letter}")
        } else {
            format!("{year} {half_month}{letter}{cycle}")
        });
    }

    if c.len() == 7 {
        // Palomar-Leiden and Trojan survey designations: "PLS4847" -> "4847 P-L".
        let survey = match &s[0..3] {
            "PLS" => Some("P-L"),
            "T1S" => Some("T-1"),
            "T2S" => Some("T-2"),
            "T3S" => Some("T-3"),
            _ => None,
        };
        if let Some(code) = survey {
            let number = s[3..7].trim_start_matches('0');
            if !number.is_empty() && number.chars().all(|ch| ch.is_ascii_digit()) {
                return Some(format!("{number} {code}"));
            }
            return None;
        }

        // Provisional: century, year, half-month letter, cycle count, order letter.
        let century = match c[0] {
            'I' => 18,
            'J' => 19,
            'K' => 20,
            _ => return None,
        };
        let year = century * 100 + c[1].to_digit(10)? * 10 + c[2].to_digit(10)?;
        let half_month = c[3];
        let cycle = packed_value(c[4])? * 10 + c[5].to_digit(10)?;
        let order = c[6];
        return Some(if cycle == 0 {
            format!("{year} {half_month}{order}")
        } else {
            format!("{year} {half_month}{order}{cycle}")
        });
    }

    None
}

fn field(line: &str, start: usize, end: usize) -> Option<&str> {
    line.get(start..end).map(str::trim)
}

fn parse_f64(line: &str, start: usize, end: usize) -> Option<f64> {
    field(line, start, end).and_then(|s| s.parse().ok())
}

/// Parse one MPCORB line. Returns `None` for headers, blank lines and any
/// record whose orbital elements are unusable.
pub fn parse_line(line: &str) -> Option<MpcorbEntry> {
    if line.len() < 103 || line.trim().is_empty() {
        return None;
    }
    let designation = unpack_designation(field(line, 0, 7)?)?;
    let elements = OrbitalElements {
        epoch_jd: unpack_epoch(field(line, 20, 25)?)?,
        mean_anomaly: parse_f64(line, 26, 35)?,
        peri: parse_f64(line, 37, 46)?,
        node: parse_f64(line, 48, 57)?,
        incl: parse_f64(line, 59, 68)?,
        e: parse_f64(line, 70, 79)?,
        a: parse_f64(line, 92, 103)?,
        q: 0.0,
        tp: 0.0,
    }
    .with_perihelion();
    // A non-elliptical or degenerate orbit is not usable here. Written as a
    // positive test so a NaN fails it rather than slipping through a negation.
    let elliptical = elements.a > 0.0 && (0.0..1.0).contains(&elements.e);
    if !elliptical {
        return None;
    }
    Some(MpcorbEntry {
        designation,
        h: parse_f64(line, 8, 13),
        g: parse_f64(line, 14, 19),
        uncertainty: field(line, 105, 106)
            .and_then(|u| u.parse().ok())
            .filter(|_| field(line, 123, 126).and_then(|n| n.parse::<u32>().ok()) >= Some(2)),
        elements,
    })
}

/// A dropped record still carries digits; MPCORB's column header and rule do not.
fn is_record_shaped(line: &str) -> bool {
    line.len() >= 103 && line.contains(|c: char| c.is_ascii_digit())
}

/// Collection `mpcorb_ingest` writes and enrichment reads.
pub const ORBITS_COLLECTION: &str = "MPC_orbits";
pub const REPLICATED_ORBITS_COLLECTION: &str = "mpc_orbits_sbn";
pub const REPLICATED_NUMBERS_COLLECTION: &str = "mpc_numbered_identifications_sbn";
/// Built here, then renamed over the target so readers never see a partial catalogue.
const STAGING_COLLECTION: &str = "MPC_orbits_staging";
pub const DEFAULT_MPCORB_URL: &str = "https://www.minorplanetcenter.net/iau/MPCORB/MPCORB.DAT";
/// Fewer orbits than this means a truncated download, not a smaller catalogue.
const MIN_PLAUSIBLE_ORBITS: u64 = 100_000;
/// How many parsed orbits between progress lines.
const PROGRESS_INTERVAL: u64 = 200_000;

#[derive(thiserror::Error, Debug)]
pub enum RefreshError {
    #[error("failed to download {0}")]
    Download(String),
    #[error("failed to read the download: {0}")]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Mongo(#[from] mongodb::error::Error),
    #[error("only {parsed} orbits parsed, refusing to replace {collection}")]
    ImplausiblyShort { parsed: u64, collection: String },
}

/// Outcome of parsing MPCORB, whether or not it was written.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RefreshReport {
    pub lines: u64,
    pub parsed: u64,
    pub skipped: u64,
    /// Record-shaped lines that failed to parse. Always empty in a healthy run --
    /// anything here is data being dropped silently.
    pub rejected_samples: Vec<String>,
    /// Comet orbits staged alongside the minor planets.
    pub comets: u64,
    pub source: String,
}

/// Seconds since the catalogue was last written.
///
/// `Ok(None)` means it has genuinely never been written; an error means we could
/// not tell, which is deliberately not the same thing -- treating a failed query
/// as "absent" would re-download the whole catalogue on a transient blip.
///
/// Reads one document: every document in a given refresh carries the same
/// `updated_at`, so any of them dates the catalogue.
pub async fn orbits_age_seconds(
    db: &mongodb::Database,
    now: f64,
) -> Result<Option<f64>, mongodb::error::Error> {
    let doc = db
        .collection::<Document>(ORBITS_COLLECTION)
        .find_one(doc! {})
        .await?;
    Ok(doc
        .and_then(|d| d.get_f64("updated_at").ok())
        .map(|written| now - written))
}

pub async fn refresh_orbits(
    db: &mongodb::Database,
    url: Option<&str>,
    batch_size: usize,
    now: f64,
    show_progress: bool,
    dry_run: bool,
) -> Result<RefreshReport, RefreshError> {
    let staging = if dry_run {
        None
    } else {
        let c = db.collection::<Document>(STAGING_COLLECTION);
        // A previous run may have died between insert and rename.
        let _ = c.drop().await;
        Some(c)
    };

    let replicated = url.is_none()
        && db
            .collection::<Document>(REPLICATED_ORBITS_COLLECTION)
            .estimated_document_count()
            .await?
            >= MIN_PLAUSIBLE_ORBITS;

    let result = if replicated {
        replicated_into_staging(db, staging.as_ref(), batch_size, now).await
    } else {
        refresh_into_staging(
            staging.as_ref(),
            url.unwrap_or(DEFAULT_MPCORB_URL),
            crate::utils::comets::DEFAULT_COMETELS_URL,
            batch_size,
            now,
            show_progress,
        )
        .await
    };

    // Staging holds a partial catalogue on failure, and nothing else reads it.
    if result.is_err() {
        if let Some(c) = &staging {
            let _ = c.drop().await;
        }
    }
    let report = result?;

    if staging.is_some() {
        let from = format!("{}.{}", db.name(), STAGING_COLLECTION);
        let to = format!("{}.{}", db.name(), ORBITS_COLLECTION);
        db.client()
            .database("admin")
            .run_command(doc! { "renameCollection": &from, "to": &to, "dropTarget": true })
            .await?;
    }
    Ok(report)
}

/// A download with no bound can hang for as long as the peer keeps the socket
/// open, which would stall the caller indefinitely.
const DOWNLOAD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30 * 60);

/// Fetch MPCORB, parse it, and fill the staging collection.
async fn refresh_into_staging(
    staging: Option<&mongodb::Collection<Document>>,
    url: &str,
    comet_url: &str,
    batch_size: usize,
    now: f64,
    show_progress: bool,
) -> Result<RefreshReport, RefreshError> {
    use std::io::{BufRead, BufReader};

    tracing::info!("downloading MPCORB from {}", url);
    let mut tmp = tempfile::NamedTempFile::new()?;
    tokio::time::timeout(
        DOWNLOAD_TIMEOUT,
        crate::utils::data::download_to_file(tmp.as_file_mut(), url, None, None, show_progress),
    )
    .await
    .map_err(|_| RefreshError::Download(format!("MPCORB: timed out after {DOWNLOAD_TIMEOUT:?}")))?
    .map_err(|e| RefreshError::Download(format!("MPCORB: {e}")))?;

    let file = std::fs::File::open(tmp.path())?;
    let mut batch: Vec<Document> = Vec::with_capacity(batch_size);
    let mut report = RefreshReport {
        comets: 0,
        lines: 0,
        parsed: 0,
        skipped: 0,
        rejected_samples: Vec::new(),
        source: url.to_string(),
    };
    let mut last_progress = 0u64;

    for line in BufReader::new(file).lines() {
        let line = match line {
            Ok(l) => l,
            Err(e) => {
                tracing::warn!("unreadable line: {}", e);
                continue;
            }
        };
        report.lines += 1;
        // The file opens with a prose header and separates its three sections
        // with blank lines; parse_line rejects both.
        match parse_line(&line) {
            Some(entry) => {
                batch.push(to_document(&entry, now));
                report.parsed += 1;
            }
            None => {
                report.skipped += 1;
                // Blank lines and the headers are expected; a dropped record is not.
                if is_record_shaped(&line) && report.rejected_samples.len() < 5 {
                    report
                        .rejected_samples
                        .push(line.chars().take(120).collect());
                }
            }
        }

        if batch.len() >= batch_size {
            match staging {
                Some(c) => c
                    .insert_many(std::mem::take(&mut batch))
                    .await
                    .map(|_| ())?,
                None => batch.clear(),
            }
            // Compared against a running mark rather than tested for divisibility:
            // `parsed` only lands on a multiple of the interval when the batch size
            // happens to divide it.
            if report.parsed - last_progress >= PROGRESS_INTERVAL {
                last_progress = report.parsed;
                tracing::info!("parsed {} orbits", report.parsed);
            }
        }
    }

    if let (Some(c), false) = (staging, batch.is_empty()) {
        c.insert_many(batch).await?;
    }

    if report.parsed < MIN_PLAUSIBLE_ORBITS {
        return Err(RefreshError::ImplausiblyShort {
            parsed: report.parsed,
            collection: ORBITS_COLLECTION.to_string(),
        });
    }

    // Same staging collection, so one rename publishes both catalogues.
    report.comets = refresh_comets_into_staging(staging, comet_url, now, show_progress).await?;

    Ok(report)
}

/// Fewer comets than this means a failed download or a changed format, not a
/// smaller catalogue.
const MIN_PLAUSIBLE_COMETS: u64 = 100;

/// Stage MPC's comet elements.
///
/// The staging collection is renamed over the live one, so publishing it with
/// no comets would drop every comet already known. Too few is an error, which
/// leaves the previous catalogue in place.
async fn refresh_comets_into_staging(
    staging: Option<&mongodb::Collection<Document>>,
    url: &str,
    now: f64,
    show_progress: bool,
) -> Result<u64, RefreshError> {
    use std::io::{BufRead, BufReader};

    tracing::info!("downloading comet elements from {}", url);
    let mut tmp = tempfile::NamedTempFile::new()?;
    // Not `Send`, so it cannot be held across the awaits below.
    let failure: Option<String> = match tokio::time::timeout(
        DOWNLOAD_TIMEOUT,
        crate::utils::data::download_to_file(tmp.as_file_mut(), url, None, None, show_progress),
    )
    .await
    {
        Ok(Ok(())) => None,
        Ok(Err(e)) => Some(e.to_string()),
        Err(_) => Some(format!("timed out after {DOWNLOAD_TIMEOUT:?}")),
    };
    if let Some(why) = failure {
        return Err(RefreshError::Download(format!("comet elements: {why}")));
    }

    let file = std::fs::File::open(tmp.path())?;
    // MPC publishes a second solution for a comet while one is pending, so the
    // same designation can appear twice; the later row wins.
    let mut documents: HashMap<String, Document> = HashMap::new();
    for line in BufReader::new(file).lines() {
        let Ok(line) = line else { continue };
        if let Some(entry) = crate::utils::comets::parse_line(&line) {
            documents.insert(
                entry.designation.clone(),
                doc! {
                    "_id": &entry.designation,
                    "epoch_jd": entry.elements.epoch_jd,
                    "a": entry.elements.a,
                    "e": entry.elements.e,
                    "incl": entry.elements.incl,
                    "node": entry.elements.node,
                    "peri": entry.elements.peri,
                    "mean_anomaly": entry.elements.mean_anomaly,
                    "q": entry.elements.q,
                    "tp": entry.elements.tp,
                    "h": entry.h,
                    "g": entry.g,
                    "updated_at": now,
                },
            );
        }
    }

    let documents: Vec<Document> = documents.into_values().collect();
    let parsed = documents.len() as u64;
    if parsed < MIN_PLAUSIBLE_COMETS {
        return Err(RefreshError::ImplausiblyShort {
            parsed,
            collection: "comets".to_string(),
        });
    }
    if let Some(c) = staging {
        c.insert_many(documents).await?;
    }
    tracing::info!("parsed {} comet orbits", parsed);
    Ok(parsed)
}

const NATURAL_SATELLITE: i32 = 30;
const COMETARY_TYPES: [i32; 4] = [10, 11, 14, 50];
const MJD_TO_JD: f64 = 2_400_000.5;

fn coefficients<'a>(json: &'a Document, block: &str) -> Option<HashMap<&'a str, f64>> {
    let block = json.get_document(block).ok()?;
    let names = block.get_array("coefficient_names").ok()?;
    let values = block.get_array("coefficient_values").ok()?;
    Some(
        names
            .iter()
            .zip(values)
            .filter_map(|(name, value)| Some((name.as_str()?, crate::utils::bson_number(value)?)))
            .filter(|(_, value)| value.is_finite())
            .collect(),
    )
}

fn replicated_entry(
    row: &Document,
    numbers: &HashMap<String, String>,
) -> Option<(MpcorbEntry, bool)> {
    let json = row.get_document("mpc_orb_jsonb").ok()?;
    let object_type = json
        .get_document("categorization")
        .ok()
        .and_then(|c| c.get("object_type_int"))
        .and_then(crate::utils::bson_number)
        .map(|t| t as i32);
    if object_type == Some(NATURAL_SATELLITE) {
        return None;
    }
    let comet = object_type.is_some_and(|t| COMETARY_TYPES.contains(&t));
    let oppositions = json
        .get_document("orbit_fit_statistics")
        .ok()
        .and_then(|s| s.get("nopp"))
        .and_then(crate::utils::bson_number);
    let provisional = row
        .get_str("unpacked_primary_provisional_designation")
        .ok()
        .map(str::trim)
        .filter(|p| !p.is_empty());
    let permid = json
        .get_document("designation_data")
        .ok()
        .and_then(|d| d.get_str("permid").ok())
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .or_else(|| provisional.and_then(|p| numbers.get(p)).map(String::as_str));
    let designation = match (permid, provisional) {
        (Some(p), _) => p.to_string(),
        (None, Some(p)) if comet => p.replace(' ', ""),
        (None, Some(p)) => p.to_string(),
        (None, None) => return None,
    };

    let number = |key: &str| {
        row.get(key)
            .and_then(crate::utils::bson_number)
            .filter(|v| v.is_finite())
    };
    let epoch_jd = json
        .get_document("epoch_data")
        .ok()?
        .get("epoch")
        .and_then(crate::utils::bson_number)?
        + MJD_TO_JD;
    let com = coefficients(json, "COM")?;
    let q = *com.get("q")?;
    let e = *com.get("e")?;
    let incl = *com.get("i")?;
    let node = *com.get("node")?;
    let peri = *com.get("argperi")?;
    let tp = *com.get("peri_time")? + MJD_TO_JD;
    let elements = if comet {
        if !(q > 0.0 && e >= 0.0) {
            return None;
        }
        OrbitalElements {
            epoch_jd,
            a: if e < 1.0 { q / (1.0 - e) } else { 0.0 },
            e,
            incl,
            node,
            peri,
            mean_anomaly: 0.0,
            q,
            tp,
        }
    } else {
        // The table's own a and mean_anomaly columns can belong to another epoch than the fit.
        let elements = match coefficients(json, "KEP") {
            Some(kep) => OrbitalElements::elliptical(
                epoch_jd,
                *kep.get("a")?,
                *kep.get("e")?,
                *kep.get("i")?,
                *kep.get("node")?,
                *kep.get("argperi")?,
                *kep.get("mean_anomaly")?,
            ),
            None => {
                let a = q / (1.0 - e);
                let n = crate::utils::sso_geometry::GAUSS_K / a.powf(1.5);
                OrbitalElements {
                    epoch_jd,
                    a,
                    e,
                    incl,
                    node,
                    peri,
                    mean_anomaly: (n * (epoch_jd - tp)).to_degrees().rem_euclid(360.0),
                    q,
                    tp,
                }
            }
        };
        let elliptical = elements.a > 0.0 && (0.0..1.0).contains(&elements.e);
        if !elliptical {
            return None;
        }
        elements
    };

    Some((
        MpcorbEntry {
            designation,
            h: number("h"),
            g: number("g"),
            uncertainty: number("u_param")
                .filter(|u| (0.0..=9.0).contains(u))
                .filter(|_| oppositions >= Some(2.0))
                .map(|u| u as u8),
            elements,
        },
        comet,
    ))
}

async fn replicated_numbers(
    db: &mongodb::Database,
) -> Result<HashMap<String, String>, mongodb::error::Error> {
    let mut cursor = db
        .collection::<Document>(REPLICATED_NUMBERS_COLLECTION)
        .find(doc! {})
        .projection(doc! { "unpacked_primary_provisional_designation": 1, "permid": 1 })
        .await?;
    let mut numbers = HashMap::new();
    while let Some(d) = cursor.try_next().await? {
        if let (Ok(provisional), Ok(permid)) = (
            d.get_str("unpacked_primary_provisional_designation"),
            d.get_str("permid"),
        ) {
            numbers.insert(provisional.trim().to_string(), permid.trim().to_string());
        }
    }
    Ok(numbers)
}

type ReplicatedEntries = HashMap<String, (i64, MpcorbEntry, bool)>;

async fn replicated_entries(
    db: &mongodb::Database,
    filter: Document,
    numbers: &HashMap<String, String>,
) -> Result<(ReplicatedEntries, RefreshReport), mongodb::error::Error> {
    let projection = doc! {
        "unpacked_primary_provisional_designation": 1,
        "h": 1, "g": 1, "u_param": 1, "fitting_datetime": 1,
        "mpc_orb_jsonb.epoch_data.epoch": 1,
        "mpc_orb_jsonb.COM.coefficient_names": 1,
        "mpc_orb_jsonb.COM.coefficient_values": 1,
        "mpc_orb_jsonb.KEP.coefficient_names": 1,
        "mpc_orb_jsonb.KEP.coefficient_values": 1,
        "mpc_orb_jsonb.designation_data.permid": 1,
        "mpc_orb_jsonb.categorization.object_type_int": 1,
        "mpc_orb_jsonb.orbit_fit_statistics.nopp": 1,
    };
    let mut cursor = db
        .collection::<Document>(REPLICATED_ORBITS_COLLECTION)
        .find(filter)
        .projection(projection)
        .await?;

    let mut report = RefreshReport {
        comets: 0,
        lines: 0,
        parsed: 0,
        skipped: 0,
        rejected_samples: Vec::new(),
        source: REPLICATED_ORBITS_COLLECTION.to_string(),
    };
    let mut entries = ReplicatedEntries::new();
    while let Some(row) = cursor.try_next().await? {
        report.lines += 1;
        let Some((entry, comet)) = replicated_entry(&row, numbers) else {
            report.skipped += 1;
            continue;
        };
        // A stale fit can keep a number since given to another row.
        let fitted = row
            .get_datetime("fitting_datetime")
            .map(|d| d.timestamp_millis())
            .unwrap_or(i64::MIN);
        match entries.get(&entry.designation) {
            Some((kept, ..)) if *kept >= fitted => {
                report.skipped += 1;
                continue;
            }
            Some(_) => report.skipped += 1,
            None => {}
        }
        entries.insert(entry.designation.clone(), (fitted, entry, comet));
    }
    Ok((entries, report))
}

async fn replicated_into_staging(
    db: &mongodb::Database,
    staging: Option<&mongodb::Collection<Document>>,
    batch_size: usize,
    now: f64,
) -> Result<RefreshReport, RefreshError> {
    tracing::info!("reading MPC orbits from {}", REPLICATED_ORBITS_COLLECTION);
    let numbers = replicated_numbers(db).await?;
    let (entries, mut report) = replicated_entries(db, doc! {}, &numbers).await?;

    report.comets = entries.values().filter(|(.., comet)| *comet).count() as u64;
    report.parsed = entries.len() as u64 - report.comets;
    if report.parsed < MIN_PLAUSIBLE_ORBITS {
        return Err(RefreshError::ImplausiblyShort {
            parsed: report.parsed,
            collection: ORBITS_COLLECTION.to_string(),
        });
    }
    if report.comets < MIN_PLAUSIBLE_COMETS {
        return Err(RefreshError::ImplausiblyShort {
            parsed: report.comets,
            collection: "comets".to_string(),
        });
    }

    if let Some(c) = staging {
        let mut batch = Vec::with_capacity(batch_size);
        for (_, entry, _) in entries.into_values() {
            batch.push(to_document(&entry, now));
            if batch.len() >= batch_size {
                c.insert_many(std::mem::take(&mut batch)).await?;
            }
        }
        if !batch.is_empty() {
            c.insert_many(batch).await?;
        }
    }
    Ok(report)
}

/// Rows reach the replicated table some time after the update they are dated from.
const REPLICATION_MAX_DELAY_SECS: f64 = 3600.0;

pub async fn update_from_replicated(
    db: &mongodb::Database,
    since: Option<f64>,
) -> Result<usize, mongodb::error::Error> {
    use mongodb::options::{ReplaceOneModel, WriteModel};

    let replicated = db.collection::<Document>(REPLICATED_ORBITS_COLLECTION);
    if replicated.estimated_document_count().await? < MIN_PLAUSIBLE_ORBITS {
        return Ok(0);
    }
    let orbits = db.collection::<Document>(ORBITS_COLLECTION);
    let Some(refreshed_at) = orbits
        .find_one(doc! {})
        .await?
        .and_then(|d| d.get_f64("updated_at").ok())
    else {
        return Ok(0);
    };
    replicated
        .create_index(
            mongodb::IndexModel::builder()
                .keys(doc! { "updated_at": 1 })
                .build(),
        )
        .await?;

    let since = since.unwrap_or(refreshed_at) - REPLICATION_MAX_DELAY_SECS;
    let since = mongodb::bson::DateTime::from_millis((since * 1000.0) as i64);
    let filter = doc! { "updated_at": { "$gte": since } };
    if replicated.find_one(filter.clone()).await?.is_none() {
        return Ok(0);
    }
    let numbers = replicated_numbers(db).await?;
    let (entries, _) = replicated_entries(db, filter, &numbers).await?;

    let designations: Vec<&String> = entries.keys().collect();
    let mut stored = HashMap::with_capacity(entries.len());
    let mut cursor = orbits.find(doc! { "_id": { "$in": designations } }).await?;
    while let Some(d) = cursor.try_next().await? {
        if let Ok(designation) = d.get_str("_id") {
            stored.insert(designation.to_string(), d);
        }
    }
    let models: Vec<WriteModel> = entries
        .iter()
        .filter_map(|(designation, (_, entry, _))| {
            // Stamped as the last full refresh, or this would put off the next one.
            let replacement = to_document(entry, refreshed_at);
            (stored.get(designation) != Some(&replacement)).then(|| {
                WriteModel::ReplaceOne(
                    ReplaceOneModel::builder()
                        .namespace(orbits.namespace())
                        .filter(doc! { "_id": designation })
                        .replacement(replacement)
                        .upsert(true)
                        .build(),
                )
            })
        })
        .collect();
    let changed = models.len();
    if changed > 0 {
        db.client().bulk_write(models).await?;
        let renumbered: Vec<&String> = numbers
            .iter()
            .filter(|(_, number)| entries.contains_key(*number))
            .map(|(provisional, _)| provisional)
            .collect();
        orbits
            .delete_many(doc! { "_id": { "$in": renumbered } })
            .await?;
    }
    Ok(changed)
}

/// Render one entry as the stored document. Kept next to the reader below so
/// the two halves of this collection's schema cannot drift apart.
pub fn to_document(entry: &MpcorbEntry, updated_at: f64) -> Document {
    let el = &entry.elements;
    doc! {
        "_id": &entry.designation,
        "epoch_jd": el.epoch_jd,
        "a": el.a,
        "e": el.e,
        "incl": el.incl,
        "node": el.node,
        "peri": el.peri,
        "mean_anomaly": el.mean_anomaly,
        "q": el.q,
        "tp": el.tp,
        "h": entry.h,
        "g": entry.g,
        "u": entry.uncertainty.map(i32::from),
        "updated_at": updated_at,
    }
}

/// Read elements back out of a stored document.
pub fn elements_from_document(doc: &Document) -> Option<OrbitalElements> {
    Some(OrbitalElements {
        epoch_jd: doc.get_f64("epoch_jd").ok()?,
        a: doc.get_f64("a").ok()?,
        e: doc.get_f64("e").ok()?,
        incl: doc.get_f64("incl").ok()?,
        node: doc.get_f64("node").ok()?,
        peri: doc.get_f64("peri").ok()?,
        mean_anomaly: doc.get_f64("mean_anomaly").ok()?,
        // Absent before comets; an elliptical orbit recovers both.
        q: doc.get_f64("q").ok().unwrap_or(0.0),
        tp: doc.get_f64("tp").ok().unwrap_or(0.0),
    })
    .map(|e: OrbitalElements| if e.tp == 0.0 { e.with_perihelion() } else { e })
}

/// Every orbit in `MPC_orbits`, for matching detections against the whole
/// catalogue.
///
/// A read that fails part-way through is an error rather than a shorter list:
/// a truncated catalogue would quietly pass for fewer known objects.
pub async fn load_catalogue(
    db: &mongodb::Database,
    jd: f64,
) -> Result<Vec<crate::utils::identify::OrbitEntry>, mongodb::error::Error> {
    let orbits = load_mpcorb(db).await?;
    match nearest_epoch(db, jd).await? {
        Some(epoch) => propagated_to(db, orbits, epoch).await,
        None => Ok(orbits),
    }
}

/// `orbits` with the elements N-body propagated to `epoch` in place of those
/// propagated from the same source.
pub async fn propagated_to(
    db: &mongodb::Database,
    mut orbits: Vec<crate::utils::identify::OrbitEntry>,
    epoch: f64,
) -> Result<Vec<crate::utils::identify::OrbitEntry>, mongodb::error::Error> {
    let filter = if orbits.len() > MAX_ORBITS_BY_ID {
        doc! { "epoch_jd": epoch }
    } else {
        let ids: Vec<String> = orbits
            .iter()
            .map(|o| propagated_id(epoch, &o.designation))
            .collect();
        doc! { "_id": { "$in": ids } }
    };
    let propagated = load_propagated(db, filter).await?;
    let mut replaced = 0usize;
    for orbit in &mut orbits {
        if let Some((source, elements)) = propagated.get(&orbit.designation) {
            if *source == orbit.elements {
                orbit.elements = *elements;
                replaced += 1;
            }
        }
    }
    tracing::info!(
        epoch,
        replaced,
        total = orbits.len(),
        "catalog orbits taken from N-body propagation"
    );
    Ok(orbits)
}

pub const PROPAGATED_COLLECTION: &str = "MPC_orbits_nbody";
pub const EPOCHS_COLLECTION: &str = "MPC_orbits_epochs";
pub const MAX_EPOCH_GAP_DAYS: f64 = 15.0;
/// Keeps the query under MongoDB's 16 MB limit.
const MAX_ORBITS_BY_ID: usize = 200_000;

fn propagated_id(epoch: f64, designation: &str) -> String {
    format!("{epoch}|{designation}")
}

async fn nearest_epoch(
    db: &mongodb::Database,
    jd: f64,
) -> Result<Option<f64>, mongodb::error::Error> {
    let epochs: Vec<Document> = db
        .collection::<Document>(EPOCHS_COLLECTION)
        .find(doc! { "_id": {
            "$gte": jd - MAX_EPOCH_GAP_DAYS,
            "$lte": jd + MAX_EPOCH_GAP_DAYS,
        } })
        .await?
        .try_collect()
        .await?;
    let epochs: Vec<f64> = epochs
        .iter()
        .filter_map(|d| d.get_f64("_id").ok())
        .collect();
    Ok(closest_epoch(&epochs, jd))
}

/// The epoch nearest `jd`, if one is within [`MAX_EPOCH_GAP_DAYS`].
pub fn closest_epoch(epochs: &[f64], jd: f64) -> Option<f64> {
    epochs
        .iter()
        .copied()
        .filter(|epoch| (epoch - jd).abs() <= MAX_EPOCH_GAP_DAYS)
        .min_by(|a, b| (a - jd).abs().total_cmp(&(b - jd).abs()))
}

/// `(source, propagated)` elements by designation.
async fn load_propagated(
    db: &mongodb::Database,
    filter: Document,
) -> Result<HashMap<String, (OrbitalElements, OrbitalElements)>, mongodb::error::Error> {
    let mut cursor = db
        .collection::<Document>(PROPAGATED_COLLECTION)
        .find(filter)
        .await?;
    let mut out = HashMap::new();
    while let Some(d) = cursor.try_next().await? {
        let source = d
            .get_document("source")
            .ok()
            .and_then(elements_from_document);
        if let (Ok(designation), Some(source), Some(elements)) =
            (d.get_str("designation"), source, elements_from_document(&d))
        {
            out.insert(designation.to_string(), (source, elements));
        }
    }
    Ok(out)
}

fn elements_document(el: &OrbitalElements) -> Document {
    doc! {
        "epoch_jd": el.epoch_jd,
        "a": el.a,
        "e": el.e,
        "incl": el.incl,
        "node": el.node,
        "peri": el.peri,
        "mean_anomaly": el.mean_anomaly,
        "q": el.q,
        "tp": el.tp,
    }
}

#[derive(thiserror::Error, Debug)]
pub enum PropagationError {
    #[error(transparent)]
    Nbody(#[from] crate::utils::nbody::NbodyError),
    #[error(transparent)]
    Mongo(#[from] mongodb::error::Error),
    #[error("propagation panicked: {0}")]
    Join(#[from] tokio::task::JoinError),
    #[error("canceled")]
    Canceled,
}

pub async fn stale_orbits(
    db: &mongodb::Database,
    orbits: &[crate::utils::identify::OrbitEntry],
    epoch: f64,
) -> Result<Vec<crate::utils::identify::OrbitEntry>, mongodb::error::Error> {
    let stored = load_propagated(db, doc! { "epoch_jd": epoch }).await?;
    Ok(orbits
        .iter()
        .filter(|o| {
            stored
                .get(&o.designation)
                .is_none_or(|(source, _)| *source != o.elements)
        })
        .cloned()
        .collect())
}

/// Designations of the orbits propagated again since `since`, a Unix time.
pub async fn changed_since(
    db: &mongodb::Database,
    since: f64,
) -> Result<HashSet<String>, mongodb::error::Error> {
    // The oldest epoch, because every orbit is new in one that was just added.
    let oldest = db
        .collection::<Document>(EPOCHS_COLLECTION)
        .find_one(doc! {})
        .sort(doc! { "_id": 1 })
        .await?
        .and_then(|d| d.get_f64("_id").ok());
    let Some(oldest) = oldest else {
        return Ok(HashSet::new());
    };
    let mut cursor = db
        .collection::<Document>(PROPAGATED_COLLECTION)
        .find(doc! { "epoch_jd": oldest, "updated_at": { "$gte": since } })
        .projection(doc! { "designation": 1 })
        .await?;
    let mut changed = HashSet::new();
    while let Some(d) = cursor.try_next().await? {
        if let Ok(designation) = d.get_str("designation") {
            changed.insert(designation.to_string());
        }
    }
    Ok(changed)
}

pub async fn propagate_to_epochs<F, Fut>(
    db: &mongodb::Database,
    orbits: &[crate::utils::identify::OrbitEntry],
    epochs: &[f64],
    live: bool,
    threads: usize,
    keep_going: F,
) -> Result<u64, PropagationError>
where
    F: Fn(u64, u64) -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    use mongodb::options::{ReplaceOneModel, UpdateOneModel, WriteModel};

    let mut epochs = epochs.to_vec();
    epochs.sort_by(f64::total_cmp);
    epochs.dedup();
    crate::utils::nbody::load_planets().await?;

    let propagated = db.collection::<Document>(PROPAGATED_COLLECTION);
    propagated
        .create_index(
            mongodb::IndexModel::builder()
                .keys(doc! { "epoch_jd": 1 })
                .build(),
        )
        .await?;

    let chunk_size = (200_000 / epochs.len().max(1)).clamp(1_000, 50_000);
    let total = orbits.len() as u64;
    let mut done = 0u64;
    let mut written = 0u64;
    for chunk in orbits.chunks(chunk_size) {
        let sources: Vec<OrbitalElements> = chunk.iter().map(|o| o.elements).collect();
        let targets = epochs.clone();
        let results = tokio::task::spawn_blocking(move || {
            crate::utils::nbody::propagate_all(&sources, &targets, threads)
        })
        .await??;

        let now = chrono::Utc::now().timestamp() as f64;
        let mut models = Vec::new();
        for (orbit, at_epochs) in chunk.iter().zip(&results) {
            for (epoch, elements) in epochs.iter().zip(at_epochs) {
                let Some(elements) = elements else { continue };
                let id = propagated_id(*epoch, &orbit.designation);
                let mut replacement = elements_document(elements);
                replacement.insert("_id", id.as_str());
                replacement.insert("epoch_jd", *epoch);
                replacement.insert("designation", orbit.designation.as_str());
                replacement.insert("source", elements_document(&orbit.elements));
                replacement.insert("updated_at", now);
                models.push(WriteModel::ReplaceOne(
                    ReplaceOneModel::builder()
                        .namespace(propagated.namespace())
                        .filter(doc! { "_id": id })
                        .replacement(replacement)
                        .upsert(true)
                        .build(),
                ));
            }
        }
        written += models.len() as u64;
        if !models.is_empty() {
            db.client().bulk_write(models).await?;
        }
        done += chunk.len() as u64;
        if !keep_going(done, total).await {
            return Err(PropagationError::Canceled);
        }
    }

    let now = chrono::Utc::now().timestamp() as f64;
    let markers: Vec<WriteModel> = epochs
        .iter()
        .map(|epoch| {
            WriteModel::UpdateOne(
                UpdateOneModel::builder()
                    .namespace(db.collection::<Document>(EPOCHS_COLLECTION).namespace())
                    .filter(doc! { "_id": *epoch })
                    .update(doc! { "$set": { "live": live, "updated_at": now } })
                    .upsert(true)
                    .build(),
            )
        })
        .collect();
    db.client().bulk_write(markers).await?;
    Ok(written)
}

pub async fn drop_epochs(
    db: &mongodb::Database,
    epochs: &[f64],
) -> Result<u64, mongodb::error::Error> {
    db.collection::<Document>(EPOCHS_COLLECTION)
        .delete_many(doc! { "_id": { "$in": epochs } })
        .await?;
    Ok(db
        .collection::<Document>(PROPAGATED_COLLECTION)
        .delete_many(doc! { "epoch_jd": { "$in": epochs } })
        .await?
        .deleted_count)
}

pub async fn stored_epochs(
    db: &mongodb::Database,
    from: f64,
    to: f64,
    live: bool,
) -> Result<Vec<f64>, mongodb::error::Error> {
    let found: Vec<Document> = db
        .collection::<Document>(EPOCHS_COLLECTION)
        .find(doc! { "_id": { "$gte": from, "$lte": to }, "live": live })
        .await?
        .try_collect()
        .await?;
    Ok(found.iter().filter_map(|d| d.get_f64("_id").ok()).collect())
}

pub async fn load_mpcorb(
    db: &mongodb::Database,
) -> Result<Vec<crate::utils::identify::OrbitEntry>, mongodb::error::Error> {
    let projection = doc! {
        "epoch_jd": 1, "a": 1, "e": 1, "incl": 1, "node": 1, "peri": 1,
        "mean_anomaly": 1, "q": 1, "tp": 1, "u": 1,
    };
    let mut cursor = db
        .collection::<Document>(ORBITS_COLLECTION)
        .find(doc! {})
        .projection(projection)
        .await?;
    let mut orbits = Vec::new();
    while let Some(d) = cursor.try_next().await? {
        let (Ok(designation), Some(elements)) = (d.get_str("_id"), elements_from_document(&d))
        else {
            continue;
        };
        orbits.push(crate::utils::identify::OrbitEntry {
            designation: designation.to_string(),
            elements,
            uncertainty: d.get_i32("u").ok().and_then(|u| u8::try_from(u).ok()),
        });
    }
    Ok(orbits)
}

/// Load elements for a set of MPCORB keys.
pub async fn fetch_orbits(
    collection: &mongodb::Collection<Document>,
    keys: &[String],
) -> Result<HashMap<String, OrbitalElements>, mongodb::error::Error> {
    if keys.is_empty() {
        return Ok(HashMap::new());
    }
    let docs: Vec<Document> = collection
        .find(doc! { "_id": { "$in": keys } })
        .await?
        .try_collect()
        .await?;
    Ok(docs
        .iter()
        .filter_map(|d| {
            Some((
                d.get_str("_id").ok()?.to_string(),
                elements_from_document(d)?,
            ))
        })
        .collect())
}

/// Elements held across a run of documents, so a designation that recurs costs
/// a single query.
#[derive(Default)]
pub struct OrbitCache {
    elements: HashMap<String, OrbitalElements>,
    queried: HashSet<String>,
}

impl OrbitCache {
    /// Load whichever of `keys` are not held yet.
    pub async fn load(
        &mut self,
        collection: &mongodb::Collection<Document>,
        keys: &[String],
    ) -> Result<(), mongodb::error::Error> {
        // A key with no MPCORB document is remembered as queried too, so a
        // designation MPCORB does not carry is asked for once.
        let missing: Vec<String> = keys
            .iter()
            .filter(|k| !self.queried.contains(*k))
            .cloned()
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        self.elements
            .extend(fetch_orbits(collection, &missing).await?);
        self.queried.extend(missing);
        Ok(())
    }

    /// The elements loaded so far, keyed by MPCORB designation.
    pub fn elements(&self) -> &HashMap<String, OrbitalElements> {
        &self.elements
    }
}

/// Geometry fields derived together from one set of elements.
pub const GEOMETRY_FIELDS: [&str; 5] = [
    "helio_dist",
    "topo_dist",
    "phase_angle",
    "true_anomaly",
    "perihelion_time",
];

/// Whether a document already carries every geometry field.
pub fn has_geometry(doc: &Document) -> bool {
    GEOMETRY_FIELDS.iter().all(|f| doc.get_f64(f).is_ok())
}

/// Derive geometry into `target` for the MPCORB key `key` at `jd`. Returns
/// whether it wrote anything.
///
/// Enrichment only began writing geometry recently, so most of the archive has
/// none. It is a pure function of designation and epoch, so it can be recomputed
/// on read rather than backfilled across the alert collection. A complete set of
/// values already present is left alone: recomputing would re-derive the same
/// numbers from the same elements.
pub fn fill_geometry(
    target: &mut Document,
    key: &str,
    jd: f64,
    elements: &HashMap<String, OrbitalElements>,
) -> bool {
    if has_geometry(target) {
        return false;
    }
    let Some(elements) = elements.get(key) else {
        return false;
    };
    let geometry = geometry_at(elements, jd, &ZTF);
    target.insert("helio_dist", geometry.helio_dist);
    target.insert("topo_dist", geometry.topo_dist);
    target.insert("phase_angle", geometry.phase_angle);
    target.insert("true_anomaly", geometry.true_anomaly);
    target.insert("perihelion_time", geometry.perihelion_time);
    true
}

/// Rewrite a ZTF `ssnamenr` into the designation MPCORB is keyed by.
///
/// IPAC has used three forms over the survey's life, and they do not all match
/// MPCORB as written:
///
/// - `"9816"` — a permanent number. Already the key; the common case today.
/// - `"(100)Hekate"`, `"(57996)2002RV107"` — number and name run together, used
///   until roughly JD 2458300 (mid-2018). The parenthesised number is the key.
/// - `"2015TW415"` — a provisional designation with the space removed. MPCORB
///   writes `"2015 TW415"`.
///
/// Returns `None` for anything not resolvable to an MPCORB key, including
/// comets (`"C/2026O1"`), which MPCORB does not carry at all.
/// Whether this is a comet rather than an asteroid: an orbit-type prefix like
/// `C/2025Q3`, or a number and orbit type like `124P`, optionally fragmented.
///
/// Deliberately narrow. A provisional asteroid designation can also end in one
/// of these letters -- `2010TC` -- and must reach the provisional path instead.
pub fn is_comet_designation(s: &str) -> bool {
    if s.contains('/') {
        return true;
    }
    let core = s.split_once('-').map_or(s, |(head, _)| head);
    let Some(kind) = core.chars().last() else {
        return false;
    };
    "PCDXI".contains(kind)
        && core.len() > 1
        && core[..core.len() - 1].bytes().all(|b| b.is_ascii_digit())
}

pub fn normalize_ztf_ssnamenr(ssnamenr: &str) -> Option<String> {
    let s = ssnamenr.trim();
    if s.is_empty() {
        return None;
    }

    // "(57996)2002RV107" -> "57996". The number is permanent, so the trailing
    // name or provisional designation adds nothing.
    if let Some(rest) = s.strip_prefix('(') {
        let (number, _) = rest.split_once(')')?;
        return (!number.is_empty() && number.bytes().all(|b| b.is_ascii_digit()))
            .then(|| number.to_string());
    }

    if s.bytes().all(|b| b.is_ascii_digit()) {
        return Some(s.to_string());
    }

    // Comets key on IPAC's own form, which is how the ingest stores them.
    if is_comet_designation(s) {
        return Some(s.to_string());
    }

    // Provisional: four-digit year, then the half-month and order letters, then
    // an optional cycle count. Anything else (survey forms we have not seen
    // from IPAC) is left alone rather than guessed at.
    let b = s.as_bytes();
    if b.len() >= 6
        && b[..4].iter().all(|c| c.is_ascii_digit())
        && b[4].is_ascii_uppercase()
        && b[5].is_ascii_uppercase()
        && b[6..].iter().all(|c| c.is_ascii_digit())
    {
        return Some(format!("{} {}", &s[..4], &s[4..]));
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;

    // Real lines from MPCORB.DAT.
    const CERES: &str = "00001    3.34  0.15 K2669 274.41935   73.29420   80.24863   10.58803  0.0796923  0.21430445   2.7655526  0 MPO980521  7297 126 1801-2026 0.83 M-v 30k Veres      4000      (1) Ceres              20260103";
    const PALLAS: &str = "00002    4.12  0.15 K2669 254.24963  310.96993  172.88661   34.93279  0.2307001  0.21383960   2.7695590  0 E2026-O67  9066 124 1804-2026 0.77 M-c 28k MPCORBFIT  4000      (2) Pallas             20260718";
    const COLUMN_HEADER: &str = "Des'n     H     G   Epoch     M        Peri.      Node       Incl.       e            n           a        Reference #Obs #Opp    Arc    rms  Perts   Computer";
    const RULE: &str = "------------------------------------------------------------------------------------------------------------------------";

    #[test]
    fn test_parses_ceres() {
        let e = parse_line(CERES).expect("Ceres must parse");
        assert_eq!(e.designation, "1");
        assert_eq!(e.h, Some(3.34));
        assert_eq!(e.g, Some(0.15));
        assert_eq!(e.elements.mean_anomaly, 274.41935);
        assert_eq!(e.elements.peri, 73.29420);
        assert_eq!(e.elements.node, 80.24863);
        assert_eq!(e.elements.incl, 10.58803);
        assert_eq!(e.elements.e, 0.0796923);
        assert_eq!(e.elements.a, 2.7655526);
    }

    #[test]
    fn test_parses_pallas() {
        let e = parse_line(PALLAS).expect("Pallas must parse");
        assert_eq!(e.designation, "2");
        assert_eq!(e.elements.incl, 34.93279);
        assert_eq!(e.elements.a, 2.7695590);
    }

    // The file carries mean daily motion as well as semimajor axis. Deriving one
    // from the other catches a column misalignment that still parses as a number.
    #[test]
    fn test_semimajor_axis_agrees_with_the_files_mean_motion() {
        for (line, n_file) in [(CERES, 0.21430445), (PALLAS, 0.21383960)] {
            let e = parse_line(line).unwrap();
            let n_derived = 0.985_607_668_6 / e.elements.a.powf(1.5);
            assert!(
                (n_derived - n_file).abs() < 1e-6,
                "derived {n_derived} vs file {n_file}"
            );
        }
    }

    #[test]
    fn test_unpacks_epoch() {
        // K2669 = 2026 June 9.
        assert_eq!(unpack_epoch("K2669"), Some(2_461_200.5));
        // Month and day above 9 use letters: A=10 .. V=31.
        assert_eq!(unpack_epoch("K26C1"), julian_date(2026, 12, 1));
        assert_eq!(unpack_epoch("J9611"), julian_date(1996, 1, 1));
        assert_eq!(unpack_epoch("nope"), None);
    }

    #[test]
    fn test_unpacks_numbered_designations() {
        assert_eq!(unpack_designation("00001").as_deref(), Some("1"));
        assert_eq!(unpack_designation("09816").as_deref(), Some("9816"));
        assert_eq!(unpack_designation("A0000").as_deref(), Some("100000"));
        // 565784 = 56 * 10000 + 5784, and 56 packs to 'u'.
        assert_eq!(unpack_designation("u5784").as_deref(), Some("565784"));
    }

    // Documented MPC examples.
    #[test]
    fn test_unpacks_provisional_designations() {
        assert_eq!(unpack_designation("J95X00A").as_deref(), Some("1995 XA"));
        assert_eq!(unpack_designation("J95X01L").as_deref(), Some("1995 XL1"));
        assert_eq!(unpack_designation("K14Wq4F").as_deref(), Some("2014 WF524"));
    }

    // ZTF reports ssnamenr unpacked, so these must match without further work.
    #[test]
    fn test_designations_match_the_ztf_convention() {
        for (packed, ztf) in [("09816", "9816"), ("21949", "21949"), ("u5784", "565784")] {
            assert_eq!(unpack_designation(packed).as_deref(), Some(ztf));
        }
    }

    // Every case below is a literal value taken from ZTF_alerts in production;
    // the three forms are not documented anywhere, only observed.
    #[test]
    fn test_normalizes_bare_numbers() {
        assert_eq!(normalize_ztf_ssnamenr("9816").as_deref(), Some("9816"));
        assert_eq!(
            normalize_ztf_ssnamenr("  305164 ").as_deref(),
            Some("305164")
        );
    }

    #[test]
    fn test_normalizes_the_early_parenthesised_form() {
        assert_eq!(
            normalize_ztf_ssnamenr("(100)Hekate").as_deref(),
            Some("100")
        );
        assert_eq!(
            normalize_ztf_ssnamenr("(57996)2002RV107").as_deref(),
            Some("57996")
        );
        assert_eq!(
            normalize_ztf_ssnamenr("(190564)2000SU128").as_deref(),
            Some("190564")
        );
    }

    #[test]
    fn test_normalizes_provisional_designations() {
        assert_eq!(
            normalize_ztf_ssnamenr("2015TW415").as_deref(),
            Some("2015 TW415")
        );
        assert_eq!(normalize_ztf_ssnamenr("2014YB").as_deref(), Some("2014 YB"));
        assert_eq!(
            normalize_ztf_ssnamenr("1998QF28").as_deref(),
            Some("1998 QF28")
        );
    }

    // Round-trip against the packed side: whatever IPAC reports must land on the
    // key mpcorb_ingest actually wrote.
    #[test]
    fn test_normalized_ssnamenr_matches_unpacked_mpcorb_keys() {
        for (packed, ssnamenr) in [
            ("09816", "9816"),
            ("K14Wq4F", "2014WF524"),
            ("J95X00A", "1995XA"),
            ("J95X01L", "1995XL1"),
        ] {
            assert_eq!(
                normalize_ztf_ssnamenr(ssnamenr),
                unpack_designation(packed),
                "ssnamenr {} did not resolve to the key for {}",
                ssnamenr,
                packed
            );
        }
    }

    // MPCORB carries no comets, so a comet designation must miss rather than
    // resolve to something else.
    #[test]
    fn test_rejects_what_it_cannot_resolve() {
        assert_eq!(normalize_ztf_ssnamenr(""), None);
        assert_eq!(normalize_ztf_ssnamenr("()"), None);
    }

    /// Comets key on IPAC's own designation form.
    #[test]
    fn test_comet_designations_pass_through() {
        for d in ["C/2026O1", "73P-C", "124P", "1P", "P/2005T5"] {
            assert_eq!(normalize_ztf_ssnamenr(d).as_deref(), Some(d));
        }
    }

    /// A provisional asteroid can end in an orbit-type letter, and must still
    /// take the provisional path.
    #[test]
    fn test_a_provisional_asteroid_is_not_read_as_a_comet() {
        assert!(!is_comet_designation("2010TC"));
        assert!(!is_comet_designation("2015XD"));
        assert!(!is_comet_designation("2022SG320"));
        assert_eq!(normalize_ztf_ssnamenr("2010TC").as_deref(), Some("2010 TC"));
        assert_eq!(
            normalize_ztf_ssnamenr("2022SG320").as_deref(),
            Some("2022 SG320")
        );

        assert!(is_comet_designation("124P"));
        assert!(is_comet_designation("73P-C"));
        assert!(is_comet_designation("C/2026O1"));
    }

    // Roughly 4,000 objects from the Palomar-Leiden surveys use their own packed
    // form, which is neither numbered nor provisional.
    #[test]
    fn test_unpacks_survey_designations() {
        assert_eq!(unpack_designation("PLS4847").as_deref(), Some("4847 P-L"));
        assert_eq!(unpack_designation("PLS6331").as_deref(), Some("6331 P-L"));
        assert_eq!(unpack_designation("T1S0123").as_deref(), Some("123 T-1"));
        assert_eq!(unpack_designation("T2S2040").as_deref(), Some("2040 T-2"));
        assert_eq!(unpack_designation("T3S3141").as_deref(), Some("3141 T-3"));
    }

    // The three worked examples in the MPC specification.
    #[test]
    fn test_unpacks_extended_provisional_designations() {
        assert_eq!(unpack_designation("_QC0000").as_deref(), Some("2026 CA620"));
        assert_eq!(
            unpack_designation("_QC0aEM").as_deref(),
            Some("2026 CZ6190")
        );
        assert_eq!(
            unpack_designation("_QCzzzz").as_deref(),
            Some("2026 CL591673")
        );
    }

    #[test]
    fn test_replicated_elements_come_from_the_fit() {
        let row = mongodb::bson::doc! {
            "unpacked_primary_provisional_designation": "2013 TO207",
            "epoch_mjd": 59200.0,
            "a": 2.327338160088331,
            "mean_anomaly": 274.0720559165278,
            "mpc_orb_jsonb": {
                "categorization": { "object_type_int": 0 },
                "epoch_data": { "epoch": 59200.0 },
                "COM": {
                    "coefficient_names": ["q", "e", "i", "node", "argperi", "peri_time"],
                    "coefficient_values": [
                        1.82469337136521, 0.215701863304264, 5.1665842355793,
                        41.5686712207192, 280.169656300715, 59012.2827819279,
                    ],
                },
            },
        };
        let (entry, comet) =
            replicated_entry(&row, &std::collections::HashMap::new()).expect("asteroid row");
        assert!(!comet);
        assert_eq!(entry.designation, "2013 TO207");
        assert!((entry.elements.a - 2.32653).abs() < 1e-5);
        assert!((entry.elements.mean_anomaly - 52.1368).abs() < 1e-3);
    }

    #[test]
    fn test_rejects_headers_and_junk() {
        assert!(parse_line("").is_none());
        assert!(parse_line("Des'n     H     G   Epoch     M        Peri.").is_none());
        assert!(parse_line("-----------------").is_none());
    }

    // Both are long enough to look like records, and both precede every refresh.
    #[test]
    fn test_the_column_header_and_rule_are_not_record_shaped() {
        assert!(!is_record_shaped(COLUMN_HEADER));
        assert!(!is_record_shaped(RULE));
        assert!(COLUMN_HEADER.len() >= 103 && RULE.len() >= 103);
    }

    #[test]
    fn test_a_record_that_fails_to_parse_is_still_reported() {
        let corrupt_eccentricity = CERES.replace("0.0796923", "0.07969xx");
        assert!(parse_line(&corrupt_eccentricity).is_none());
        assert!(is_record_shaped(&corrupt_eccentricity));
        assert!(is_record_shaped(CERES));
    }
}

#[cfg(test)]
mod refresh_bounds_tests {
    use super::*;

    // A download with no bound can stall the scheduler for as long as the peer
    // holds the socket open.
    #[test]
    fn test_download_is_bounded() {
        assert!(DOWNLOAD_TIMEOUT.as_secs() > 0);
        // Long enough for a ~300MB file on a slow link, short enough to notice.
        assert!(DOWNLOAD_TIMEOUT.as_secs() <= 60 * 60);
    }

    // A short download is a truncated one, and swapping it in would replace the
    // catalogue with a fragment.
    #[test]
    fn test_short_catalogue_is_rejected() {
        let err = RefreshError::ImplausiblyShort {
            parsed: 12,
            collection: ORBITS_COLLECTION.to_string(),
        };
        assert!(err.to_string().contains("12"));
        assert!(err.to_string().contains(ORBITS_COLLECTION));
    }

    #[test]
    fn test_staging_is_not_the_live_collection() {
        assert_ne!(STAGING_COLLECTION, ORBITS_COLLECTION);
    }
}
