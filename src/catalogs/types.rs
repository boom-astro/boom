//! Record types: one per catalog, defining both how a source row is parsed and
//! what the stored document looks like.
//!
//! Field names and renames are load-bearing -- the crossmatch projections in
//! `config.yaml` are written against them -- so they mirror each catalog's
//! published column names rather than being normalized to a house style.

use super::ingest::HasCoordinates;
use serde::{Deserialize, Serialize};

/// Parse a whitespace-trimmed field, treating blank as absent.
fn optional<T: std::str::FromStr>(field: &str) -> Option<T> {
    let trimmed = field.trim();
    (!trimmed.is_empty())
        .then(|| trimmed.parse().ok())
        .flatten()
}

/// Same, for strings, where `parse` would accept the empty string.
fn optional_string(field: &str) -> Option<String> {
    let trimmed = field.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_string())
}

/// A byte range of a fixed-width line, tolerating a line shorter than declared.
///
/// The published files pad to a fixed width, but a truncated final line should
/// produce a parse error naming the field rather than a panic.
fn column(line: &str, start: usize, end: usize) -> &str {
    if start >= line.len() {
        return "";
    }
    &line[start..end.min(line.len())]
}

// ---------------------------------------------------------------------------
// 2MASS -- ascii
// ---------------------------------------------------------------------------

/// One row of the 2MASS Point Source Catalog.
///
/// Format: <https://irsa.ipac.caltech.edu/2MASS/download/allsky/format_psc.html>
/// Pipe-delimited with 60 columns; the subset kept here is what the crossmatch
/// projections read.
#[derive(Debug, Serialize, Deserialize)]
pub struct TwoMass {
    #[serde(rename(serialize = "_id"))]
    pub designation: String,
    pub ra: f64,
    pub dec: f64,
    pub j_m: Option<f32>,
    pub j_cmsig: Option<f32>,
    pub j_msigcom: Option<f32>,
    pub j_snr: Option<f32>,
    pub h_m: Option<f32>,
    pub h_cmsig: Option<f32>,
    pub h_msigcom: Option<f32>,
    pub h_snr: Option<f32>,
    pub k_m: Option<f32>,
    pub k_cmsig: Option<f32>,
    pub k_msigcom: Option<f32>,
    pub k_snr: Option<f32>,
    pub ph_qual: Option<String>,
    pub rd_flg: Option<String>,
    pub bl_flg: Option<String>,
    pub cc_flg: Option<String>,
    pub ndet: Option<i32>,
}

/// Columns of the PSC record, by published position.
mod twomass_col {
    pub const RA: usize = 0;
    pub const DEC: usize = 1;
    pub const DESIGNATION: usize = 5;
    pub const J_M: usize = 6;
    pub const NDET: usize = 22;
    /// The published record has 60 fields; a shorter line is truncated, not a
    /// variant we should half-parse.
    pub const COUNT: usize = 60;
}

impl super::ascii::FromAsciiRow for TwoMass {
    fn from_line(line: &str) -> Result<Self, String> {
        let f: Vec<&str> = line.split('|').collect();
        if f.len() < twomass_col::COUNT {
            return Err(format!(
                "expected {} fields, found {}",
                twomass_col::COUNT,
                f.len()
            ));
        }
        // ra/dec are stored as f64 even though 2MASS publishes ~6 decimal
        // places, so the coordinates subdocument matches every other catalog.
        let ra = f[twomass_col::RA]
            .trim()
            .parse::<f64>()
            .map_err(|e| format!("ra {:?}: {}", f[twomass_col::RA], e))?;
        let dec = f[twomass_col::DEC]
            .trim()
            .parse::<f64>()
            .map_err(|e| format!("dec {:?}: {}", f[twomass_col::DEC], e))?;
        let designation = f[twomass_col::DESIGNATION].trim();
        if designation.is_empty() {
            return Err("empty designation".to_string());
        }
        let j = twomass_col::J_M;
        Ok(TwoMass {
            designation: designation.to_string(),
            ra,
            dec,
            j_m: optional(f[j]),
            j_cmsig: optional(f[j + 1]),
            j_msigcom: optional(f[j + 2]),
            j_snr: optional(f[j + 3]),
            h_m: optional(f[j + 4]),
            h_cmsig: optional(f[j + 5]),
            h_msigcom: optional(f[j + 6]),
            h_snr: optional(f[j + 7]),
            k_m: optional(f[j + 8]),
            k_cmsig: optional(f[j + 9]),
            k_msigcom: optional(f[j + 10]),
            k_snr: optional(f[j + 11]),
            ph_qual: optional_string(f[j + 12]),
            rd_flg: optional_string(f[j + 13]),
            bl_flg: optional_string(f[j + 14]),
            cc_flg: optional_string(f[j + 15]),
            ndet: optional(f[twomass_col::NDET]),
        })
    }
}

impl HasCoordinates for TwoMass {}

// ---------------------------------------------------------------------------
// NED-LVS -- parquet, converted from the published FITS table by boompy
// ---------------------------------------------------------------------------

/// One row of the NED Local Volume Sample.
///
/// Deliberately not `skip_serializing_none`: dropping absent fields entirely
/// makes consumers that project them error on a missing key, so every field is
/// present with an explicit null. Mongo keys mirror the published FITS column
/// names so a projection can be written against the column list.
#[derive(Debug, Default, Serialize, Deserialize)]
pub struct Ned {
    #[serde(rename(serialize = "_id"))]
    pub objname: String,
    pub ra: f64,
    pub dec: f64,
    pub objtype: String,
    pub z: Option<f64>,
    pub z_unc: Option<f64>,
    pub z_tech: String,
    pub z_qual: bool,
    pub z_refcode: String,
    /// Redshift-independent for only ~1.2% of rows; gate on `DistMpc_method`
    /// before treating this as anything but a converted redshift.
    #[serde(rename(serialize = "DistMpc"))]
    pub dist_mpc: Option<f64>,
    #[serde(rename(serialize = "DistMpc_unc"))]
    pub dist_mpc_unc: Option<f64>,
    #[serde(rename(serialize = "DistMpc_method"))]
    pub dist_mpc_method: String,
    /// Angular diameter ellipse, added to NED-LVS in the 2026-04-24 release.
    #[serde(rename(serialize = "Diam"))]
    pub diam: Option<f64>,
    #[serde(rename(serialize = "Diam_ra"))]
    pub diam_ra: Option<f64>,
    #[serde(rename(serialize = "Diam_dec"))]
    pub diam_dec: Option<f64>,
    #[serde(rename(serialize = "Diam_ba"))]
    pub diam_ba: Option<f64>,
    #[serde(rename(serialize = "Diam_pa"))]
    pub diam_pa: Option<f64>,
    #[serde(rename(serialize = "Diam_survey"))]
    pub diam_survey: String,
    #[serde(rename(serialize = "Diam_filt"))]
    pub diam_filt: String,
    #[serde(rename(serialize = "Diam_refcode"))]
    pub diam_refcode: String,
    #[serde(rename(serialize = "Diam_qual"))]
    pub diam_qual: bool,
    pub ebv: Option<f64>,
    #[serde(rename(serialize = "m_Ks"))]
    pub m_ks: Option<f64>,
    #[serde(rename(serialize = "m_Ks_unc"))]
    pub m_ks_unc: Option<f64>,
    /// 2MASS photometry provenance, e.g. "2MASX"; empty when no 2MASS match.
    #[serde(rename(serialize = "tMASSphot"))]
    pub tmass_phot: String,
    /// SFRs in solar masses per year: W4 alone, and FUV+W4 where both exist.
    #[serde(rename(serialize = "SFR_W4"))]
    pub sfr_w4: Option<f64>,
    #[serde(rename(serialize = "SFR_W4_unc"))]
    pub sfr_w4_unc: Option<f64>,
    #[serde(rename(serialize = "SFR_hybrid"))]
    pub sfr_hybrid: Option<f64>,
    #[serde(rename(serialize = "SFR_hybrid_unc"))]
    pub sfr_hybrid_unc: Option<f64>,
    /// Early-type colors, where NED-LVS warns both SFRs are overestimated.
    #[serde(rename(serialize = "ET_flag"))]
    pub et_flag: Option<bool>,
    #[serde(rename(serialize = "Mstar"))]
    pub m_star: Option<f64>,
    #[serde(rename(serialize = "Mstar_unc"))]
    pub m_star_unc: Option<f64>,
    #[serde(rename(serialize = "MLratio"))]
    pub ml_ratio: Option<f64>,
}

impl super::arrow::FromRecordBatch for Ned {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{bool_column, f64_column, string_column};

        // Column names are the published NED-LVS FITS ones, preserved through
        // the conversion in boompy so the projection here reads like the
        // catalog's own documentation.
        let objname = string_column(batch, "objname")?;
        let ra = f64_column(batch, "ra")?;
        let dec = f64_column(batch, "dec")?;
        let objtype = string_column(batch, "objtype")?;
        let z = f64_column(batch, "z")?;
        let z_unc = f64_column(batch, "z_unc")?;
        let z_tech = string_column(batch, "z_tech")?;
        let z_qual = bool_column(batch, "z_qual")?;
        let z_refcode = string_column(batch, "z_refcode")?;
        let dist_mpc = f64_column(batch, "DistMpc")?;
        let dist_mpc_unc = f64_column(batch, "DistMpc_unc")?;
        let dist_mpc_method = string_column(batch, "DistMpc_method")?;
        let diam = f64_column(batch, "Diam")?;
        let diam_ra = f64_column(batch, "Diam_ra")?;
        let diam_dec = f64_column(batch, "Diam_dec")?;
        let diam_ba = f64_column(batch, "Diam_ba")?;
        let diam_pa = f64_column(batch, "Diam_pa")?;
        let diam_survey = string_column(batch, "Diam_survey")?;
        let diam_filt = string_column(batch, "Diam_filt")?;
        let diam_refcode = string_column(batch, "Diam_refcode")?;
        let diam_qual = bool_column(batch, "Diam_qual")?;
        let ebv = f64_column(batch, "ebv")?;
        let m_ks = f64_column(batch, "m_Ks")?;
        let m_ks_unc = f64_column(batch, "m_Ks_unc")?;
        let tmass_phot = string_column(batch, "tMASSphot")?;
        let sfr_w4 = f64_column(batch, "SFR_W4")?;
        let sfr_w4_unc = f64_column(batch, "SFR_W4_unc")?;
        let sfr_hybrid = f64_column(batch, "SFR_hybrid")?;
        let sfr_hybrid_unc = f64_column(batch, "SFR_hybrid_unc")?;
        let et_flag = bool_column(batch, "ET_flag")?;
        let m_star = f64_column(batch, "Mstar")?;
        let m_star_unc = f64_column(batch, "Mstar_unc")?;
        let ml_ratio = f64_column(batch, "MLratio")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            // A galaxy with no name or no position cannot be crossmatched and
            // would be rejected by the 2dsphere index; skip rather than invent.
            let (Some(objname), Some(ra), Some(dec)) = (objname[i].clone(), ra[i], dec[i]) else {
                continue;
            };
            rows.push(Ned {
                objname,
                ra,
                dec,
                // The string fields are always present in the document, as
                // empty strings rather than nulls, because consumers project
                // them unconditionally.
                objtype: objtype[i].clone().unwrap_or_default(),
                z: z[i],
                z_unc: z_unc[i],
                z_tech: z_tech[i].clone().unwrap_or_default(),
                z_qual: z_qual[i].unwrap_or(false),
                z_refcode: z_refcode[i].clone().unwrap_or_default(),
                dist_mpc: dist_mpc[i],
                dist_mpc_unc: dist_mpc_unc[i],
                dist_mpc_method: dist_mpc_method[i].clone().unwrap_or_default(),
                diam: diam[i],
                diam_ra: diam_ra[i],
                diam_dec: diam_dec[i],
                diam_ba: diam_ba[i],
                diam_pa: diam_pa[i],
                diam_survey: diam_survey[i].clone().unwrap_or_default(),
                diam_filt: diam_filt[i].clone().unwrap_or_default(),
                diam_refcode: diam_refcode[i].clone().unwrap_or_default(),
                diam_qual: diam_qual[i].unwrap_or(false),
                ebv: ebv[i],
                m_ks: m_ks[i],
                m_ks_unc: m_ks_unc[i],
                tmass_phot: tmass_phot[i].clone().unwrap_or_default(),
                sfr_w4: sfr_w4[i],
                sfr_w4_unc: sfr_w4_unc[i],
                sfr_hybrid: sfr_hybrid[i],
                sfr_hybrid_unc: sfr_hybrid_unc[i],
                et_flag: et_flag[i],
                m_star: m_star[i],
                m_star_unc: m_star_unc[i],
                ml_ratio: ml_ratio[i],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for Ned {}

// ---------------------------------------------------------------------------
// LSPSC -- gzipped JSONL, exported from BOOM's own copy
// ---------------------------------------------------------------------------

/// One Legacy Survey point-source score.
///
/// The field names are the ones crossmatch config already projects (`score`,
/// `mag_white`), not the ones the upstream service returns (`xgboost`,
/// `white_mag`). The collection was loaded under these names before BOOM had a
/// definition for it, and renaming them now would break every deployment's
/// crossmatch projection and the filters reading them.
#[derive(Debug, Serialize, Deserialize)]
pub struct Lspsc {
    /// The Legacy Survey id, which the upstream service calls `lsid`.
    #[serde(rename = "_id")]
    pub id: i64,
    pub ra: f64,
    pub dec: f64,
    /// Probability the source is unresolved. Optional because an export of a
    /// collection loaded before the column existed would leave it empty rather
    /// than fail.
    pub score: Option<f64>,
    pub mag_white: Option<f64>,
}

impl HasCoordinates for Lspsc {}

#[derive(Debug, Serialize, Deserialize)]
pub struct ArchivalRepeatRv {
    #[serde(rename = "_id")]
    id: String,
    source_id: String,
    #[serde(default)]
    comparison: ArchiveRvComparison,
    #[serde(skip_serializing_if = "Option::is_none")]
    cross_pipeline: Option<CrossPipelineRv>,
    survey: String,
    release: String,
    product: String,
    method: String,
    ra: f64,
    dec: f64,
    n_visits: u32,
    delta_km_s: f64,
    pair_sigma: f64,
    baseline_days: f64,
    best_pair: [ArchivalRvVisit; 2],
}

impl HasCoordinates for ArchivalRepeatRv {}

#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct ArchivalSpectrumObject {
    #[serde(rename = "_id")]
    id: String,
    revision: i64,
    ra: f64,
    dec: f64,
    gaia_dr3_source_id: Option<String>,
    name: Option<String>,
    spectrum_records: u64,
    independent_visits: u64,
    lists: Vec<String>,
    review_status: Option<String>,
    next_spectrum_test: Option<String>,
    gains: Option<ArchiveObjectGains>,
}
impl HasCoordinates for ArchivalSpectrumObject {}

#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
struct ArchiveObjectGains {
    compared_at_utc: String,
    first_spectrum_id: Option<String>,
    new_rv_nights: u32,
    new_survey_spectra: u32,
    new_independent_visits: u32,
    new_phase_visits: u32,
}

#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct ArchivalSpectrumVisit {
    #[serde(rename = "_id")]
    id: String,
    revision: i64,
    object_id: String,
    ra: f64,
    dec: f64,
    survey: String,
    release: String,
    product: String,
    visit: Option<String>,
    mjd: Option<f64>,
    night: Option<String>,
    duration: Option<f64>,
    snr: Option<f64>,
    rv: Option<f64>,
    rv_error: Option<f64>,
    method: Option<String>,
    frame: Option<String>,
    redshift: Option<f64>,
    redshift_error: Option<f64>,
    quality: Option<mongodb::bson::Document>,
    details: Option<mongodb::bson::Document>,
    locator: Option<ArchiveSpectrumLocator>,
    watchlist_gain: Option<mongodb::bson::Document>,
}
impl HasCoordinates for ArchivalSpectrumVisit {}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ArchiveRvComparison {
    #[default]
    SamePipeline,
    CrossPipeline,
}

#[derive(Debug, Serialize, Deserialize)]
struct CrossPipelineRv {
    calibration_id: String,
    pipeline_b: String,
    raw_b_minus_a_km_s: f64,
    corrected_b_minus_a_km_s: f64,
    corrected_error_km_s: f64,
    offset_b_minus_a_km_s: f64,
    offset_error_km_s: f64,
    scatter_km_s: f64,
}

#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
struct ArchivalRvVisit {
    id: String,
    pipeline: Option<String>,
    ra: f64,
    dec: f64,
    mjd: f64,
    snr: f64,
    exptime_s: Option<f64>,
    rv_frame: Option<String>,
    rv_km_s: f64,
    rv_error_km_s: f64,
    effective_error_km_s: f64,
    spectrum: Option<ArchiveSpectrumLocator>,
    rv_reference_id: Option<String>,
    rv_metadata_url: Option<String>,
    physical_observation_id: Option<String>,
    archive_bmjd: Option<f64>,
    line_rvs: Option<mongodb::bson::Document>,
    sky_shift_km_s: Option<f64>,
}

#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
struct ArchiveSpectrumLocator {
    format: String,
    url: Option<String>,
    urls: Option<Vec<String>>,
    extensions: Option<Vec<String>>,
    target_id: Option<String>,
    layout: Option<String>,
    #[serde(flatten)]
    extra: mongodb::bson::Document,
}

// ---------------------------------------------------------------------------
// AllWISE -- parquet
// ---------------------------------------------------------------------------

/// One row of the AllWISE source catalog, as published in the LSDB HATS mirror
/// at <https://data.lsdb.io/hats/wise/allwise>.
///
/// Absent photometry is genuinely absent here (parquet has nulls), so unlike
/// NED the optional fields are omitted from the document rather than nulled.
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct AllWise {
    #[serde(rename(serialize = "_id"))]
    pub source_id: String,
    pub ra: f64,
    pub dec: f64,
    pub sigra: f64,
    pub sigdec: f64,
    pub w1mpro: Option<f64>,
    pub w2mpro: Option<f64>,
    pub w3mpro: Option<f64>,
    pub w4mpro: Option<f64>,
    pub w1sigmpro: Option<f64>,
    pub w2sigmpro: Option<f64>,
    pub w3sigmpro: Option<f64>,
    pub w4sigmpro: Option<f64>,
    pub w1rchi2: Option<f64>,
    pub w2rchi2: Option<f64>,
    pub pmra: Option<f64>,
    pub pmdec: Option<f64>,
    pub sigpmra: Option<f64>,
    pub sigpmdec: Option<f64>,
}

impl super::arrow::FromRecordBatch for AllWise {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, string_column};

        // boompy projects these out of the HATS catalog; naming them again here
        // is how the reader says what it needs, and a column the projection
        // stopped emitting fails loudly with the column name.
        let source_id = string_column(batch, "source_id")?;
        let ra = f64_column(batch, "ra")?;
        let dec = f64_column(batch, "dec")?;
        let sigra = f64_column(batch, "sigra")?;
        let sigdec = f64_column(batch, "sigdec")?;
        let w1mpro = f64_column(batch, "w1mpro")?;
        let w2mpro = f64_column(batch, "w2mpro")?;
        let w3mpro = f64_column(batch, "w3mpro")?;
        let w4mpro = f64_column(batch, "w4mpro")?;
        let w1sigmpro = f64_column(batch, "w1sigmpro")?;
        let w2sigmpro = f64_column(batch, "w2sigmpro")?;
        let w3sigmpro = f64_column(batch, "w3sigmpro")?;
        let w4sigmpro = f64_column(batch, "w4sigmpro")?;
        let w1rchi2 = f64_column(batch, "w1rchi2")?;
        let w2rchi2 = f64_column(batch, "w2rchi2")?;
        let pmra = f64_column(batch, "pmra")?;
        let pmdec = f64_column(batch, "pmdec")?;
        let sigpmra = f64_column(batch, "sigpmra")?;
        let sigpmdec = f64_column(batch, "sigpmdec")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            // A source with no id or no position cannot be crossmatched and
            // would fail the 2dsphere index; skip rather than fabricate.
            let (Some(source_id), Some(ra), Some(dec), Some(sigra), Some(sigdec)) =
                (source_id[i].clone(), ra[i], dec[i], sigra[i], sigdec[i])
            else {
                continue;
            };
            rows.push(AllWise {
                source_id,
                ra,
                dec,
                sigra,
                sigdec,
                w1mpro: w1mpro[i],
                w2mpro: w2mpro[i],
                w3mpro: w3mpro[i],
                w4mpro: w4mpro[i],
                w1sigmpro: w1sigmpro[i],
                w2sigmpro: w2sigmpro[i],
                w3sigmpro: w3sigmpro[i],
                w4sigmpro: w4sigmpro[i],
                w1rchi2: w1rchi2[i],
                w2rchi2: w2rchi2[i],
                pmra: pmra[i],
                pmdec: pmdec[i],
                sigpmra: sigpmra[i],
                sigpmdec: sigpmdec[i],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for AllWise {}

// ---------------------------------------------------------------------------
// Milliquas -- parquet, converted from the published FITS table by boompy
// ---------------------------------------------------------------------------

/// One row of the Million Quasars catalog.
///
/// <https://quasars.org/milliquas.htm>
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct Milliquas {
    #[serde(rename(serialize = "_id"))]
    pub name: String,
    pub ra: f64,
    pub dec: f64,
    pub objtype: String,
    pub rmag: Option<f64>,
    pub bmag: Option<f64>,
    pub comment: Option<String>,
    pub rclass: Option<String>,
    pub bclass: Option<String>,
    pub z: Option<f64>,
    pub xname: Option<String>,
    pub rname: Option<String>,
    pub lobe1: Option<String>,
    pub lobe2: Option<String>,
}

impl super::arrow::FromRecordBatch for Milliquas {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, string_column};

        let name = string_column(batch, "NAME")?;
        let ra = f64_column(batch, "RA")?;
        let dec = f64_column(batch, "DEC")?;
        let objtype = string_column(batch, "TYPE")?;
        let rmag = f64_column(batch, "RMAG")?;
        let bmag = f64_column(batch, "BMAG")?;
        let comment = string_column(batch, "COMMENT")?;
        // `R` and `B` in the published table; the struct names them for what
        // they are rather than repeating the file's one-letter columns.
        let rclass = string_column(batch, "R")?;
        let bclass = string_column(batch, "B")?;
        let z = f64_column(batch, "Z")?;
        let xname = string_column(batch, "XNAME")?;
        let rname = string_column(batch, "RNAME")?;
        let lobe1 = string_column(batch, "LOBE1")?;
        let lobe2 = string_column(batch, "LOBE2")?;

        // Empty strings are how the FITS table spells "absent" for the optional
        // text fields; storing "" would make a projection look populated.
        let blank_to_none = |v: &Option<String>| v.clone().filter(|s| !s.is_empty());

        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let (Some(name), Some(ra), Some(dec)) = (name[i].clone(), ra[i], dec[i]) else {
                continue;
            };
            rows.push(Milliquas {
                name,
                ra,
                dec,
                objtype: objtype[i].clone().unwrap_or_default(),
                rmag: rmag[i],
                bmag: bmag[i],
                comment: blank_to_none(&comment[i]),
                rclass: blank_to_none(&rclass[i]),
                bclass: blank_to_none(&bclass[i]),
                z: z[i],
                xname: blank_to_none(&xname[i]),
                rname: blank_to_none(&rname[i]),
                lobe1: blank_to_none(&lobe1[i]),
                lobe2: blank_to_none(&lobe2[i]),
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for Milliquas {}

// ---------------------------------------------------------------------------
// DESI DR1 -- parquet, converted from the iron zcatalog by boompy
// ---------------------------------------------------------------------------

/// One spectroscopic redshift from the DESI DR1 `zall-tilecumulative-iron`
/// catalog.
///
/// boompy applies the row filters before conversion: only `ZCAT_PRIMARY` rows
/// (one best spectrum per target) and only positive `TARGETID`s (negative ids
/// are sky fibers -- not unique, no real source, and often with non-finite
/// coordinates the 2dsphere index would reject).
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct DesiDr1 {
    #[serde(rename(serialize = "_id"))]
    pub targetid: i64,
    pub ra: f64,
    pub dec: f64,
    pub survey: String,
    pub program: String,
    pub z: f64,
    /// Absent rather than `NaN` when the pipeline did not report one.
    ///
    /// MongoDB sorts `NaN` below every number, so storing it would make a
    /// quality cut like `{zerr: {$lt: 0.001}}` match rows whose redshift error
    /// was never measured -- the same trap `arrow::f64_column` exists to avoid
    /// for every other column. Omitted from the document when absent, which is
    /// what the struct's `skip_serializing_none` does for `subtype` too.
    pub zerr: Option<f64>,
    pub zwarn: i64,
    pub chi2: Option<f64>,
    pub deltachi2: Option<f64>,
    pub spectype: String,
    pub subtype: Option<String>,
    pub zcat_nspec: i64,
}

impl super::arrow::FromRecordBatch for DesiDr1 {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column, string_column};

        let targetid = i64_column(batch, "TARGETID")?;
        let ra = f64_column(batch, "TARGET_RA")?;
        let dec = f64_column(batch, "TARGET_DEC")?;
        let survey = string_column(batch, "SURVEY")?;
        let program = string_column(batch, "PROGRAM")?;
        let z = f64_column(batch, "Z")?;
        let zerr = f64_column(batch, "ZERR")?;
        let zwarn = i64_column(batch, "ZWARN")?;
        let chi2 = f64_column(batch, "CHI2")?;
        let deltachi2 = f64_column(batch, "DELTACHI2")?;
        let spectype = string_column(batch, "SPECTYPE")?;
        let subtype = string_column(batch, "SUBTYPE")?;
        let zcat_nspec = i64_column(batch, "ZCAT_NSPEC")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let (Some(targetid), Some(ra), Some(dec), Some(z)) = (targetid[i], ra[i], dec[i], z[i])
            else {
                continue;
            };
            rows.push(DesiDr1 {
                targetid,
                ra,
                dec,
                survey: survey[i].clone().unwrap_or_default(),
                program: program[i].clone().unwrap_or_default(),
                z,
                zerr: zerr[i],
                zwarn: zwarn[i].unwrap_or_default(),
                chi2: chi2[i],
                deltachi2: deltachi2[i],
                spectype: spectype[i].clone().unwrap_or_default(),
                subtype: subtype[i].clone().filter(|s| !s.is_empty()),
                zcat_nspec: zcat_nspec[i].unwrap_or_default(),
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for DesiDr1 {}

#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct DesiDr1Dwarf {
    #[serde(rename(serialize = "_id"))]
    pub targetid: i64,
    pub ra: f64,
    pub dec: f64,
    pub desiname: String,
    pub survey: String,
    pub program: String,
    pub z: f64,
    pub z_cmb: Option<f64>,
    pub zwarn: i64,
    pub deltachi2: Option<f64>,
    pub lumi_dist_mpc: Option<f64>,
    pub dist_source: String,
    pub log_mstar_m24: Option<f64>,
    pub log_mstar_m24_err: Option<f64>,
    pub mag_g: Option<f64>,
    pub mag_r: Option<f64>,
    pub mag_z: Option<f64>,
    pub r50_r: Option<f64>,
    pub dwarf_maskbit: i64,
    pub mstar_maskbit: i64,
    pub in_sga_2020: bool,
}

impl super::arrow::FromRecordBatch for DesiDr1Dwarf {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{bool_column, f64_column, i64_column, string_column};

        let targetid = i64_column(batch, "TARGETID")?;
        let ra = f64_column(batch, "RA")?;
        let dec = f64_column(batch, "DEC")?;
        let desiname = string_column(batch, "DESINAME")?;
        let survey = string_column(batch, "SURVEY")?;
        let program = string_column(batch, "PROGRAM")?;
        let z = f64_column(batch, "Z")?;
        let z_cmb = f64_column(batch, "Z_CMB")?;
        let zwarn = i64_column(batch, "ZWARN")?;
        let deltachi2 = f64_column(batch, "DELTACHI2")?;
        let lumi_dist_mpc = f64_column(batch, "LUMI_DIST_MPC")?;
        let dist_source = string_column(batch, "DIST_SOURCE")?;
        let log_mstar_m24 = f64_column(batch, "LOG_MSTAR_M24")?;
        let log_mstar_m24_err = f64_column(batch, "LOG_MSTAR_M24_ERR")?;
        let mag_g = f64_column(batch, "MAG_G")?;
        let mag_r = f64_column(batch, "MAG_R")?;
        let mag_z = f64_column(batch, "MAG_Z")?;
        let r50_r = f64_column(batch, "R50_R")?;
        let dwarf_maskbit = i64_column(batch, "DWARF_MASKBIT")?;
        let mstar_maskbit = i64_column(batch, "MSTAR_MASKBIT")?;
        let in_sga_2020 = bool_column(batch, "IN_SGA_2020")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let (Some(targetid), Some(ra), Some(dec), Some(z)) = (targetid[i], ra[i], dec[i], z[i])
            else {
                continue;
            };
            rows.push(DesiDr1Dwarf {
                targetid,
                ra,
                dec,
                desiname: desiname[i].clone().unwrap_or_default(),
                survey: survey[i].clone().unwrap_or_default(),
                program: program[i].clone().unwrap_or_default(),
                z,
                z_cmb: z_cmb[i],
                zwarn: zwarn[i].unwrap_or_default(),
                deltachi2: deltachi2[i],
                lumi_dist_mpc: lumi_dist_mpc[i],
                dist_source: dist_source[i].clone().unwrap_or_default(),
                log_mstar_m24: log_mstar_m24[i],
                log_mstar_m24_err: log_mstar_m24_err[i],
                mag_g: mag_g[i],
                mag_r: mag_r[i],
                mag_z: mag_z[i],
                r50_r: r50_r[i],
                dwarf_maskbit: dwarf_maskbit[i].unwrap_or_default(),
                mstar_maskbit: mstar_maskbit[i].unwrap_or_default(),
                in_sga_2020: in_sga_2020[i].unwrap_or_default(),
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for DesiDr1Dwarf {}

// ---------------------------------------------------------------------------
// DESI DR1 CIGALE -- parquet, converted from slices of the published FITS table
// ---------------------------------------------------------------------------

/// One CIGALE SED fit from the DESI DR1 "cigale" VAC (Siudek et al. 2024), at
/// the spectrum's Redrock redshift. `_id` is the `TARGETID`, as in `DESI_DR1`.
/// boompy drops failed fits, so every row has a mass.
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct DesiDr1Cigale {
    #[serde(rename(serialize = "_id"))]
    pub targetid: i64,
    pub ra: f64,
    pub dec: f64,
    pub z: f64,
    pub spectype: String,
    /// Reduced chi-squared of the fit.
    pub chi2: Option<f64>,
    /// log10 stellar mass in solar masses, Chabrier IMF.
    pub logm: f64,
    pub logm_err: Option<f64>,
    /// log10 SFR over the last 10 Myr, solar masses per year.
    pub logsfr: Option<f64>,
    pub logsfr_err: Option<f64>,
    /// Fraction of the infrared luminosity from the AGN component.
    pub agnfrac: Option<f64>,
    /// Rest-frame U-V and V-J, AB.
    pub uv: Option<f64>,
    pub vj: Option<f64>,
    /// Best-fit over likelihood-weighted mass and SFR; DESI calls 0.2 to 5 clean.
    pub flag_masspdf: Option<f64>,
    pub flag_sfrpdf: Option<f64>,
    /// Bands with S/N >= 10 of g, r, z, and with S/N >= 3 of W1-W4.
    pub flagoptical: Option<i64>,
    pub flaginfrared: Option<i64>,
}

impl super::arrow::FromRecordBatch for DesiDr1Cigale {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column, string_column};

        let targetid = i64_column(batch, "TARGETID")?;
        let ra = f64_column(batch, "RA")?;
        let dec = f64_column(batch, "DEC")?;
        let z = f64_column(batch, "Z")?;
        let spectype = string_column(batch, "SPECTYPE")?;
        let chi2 = f64_column(batch, "CHI2")?;
        let logm = f64_column(batch, "LOGM")?;
        let logm_err = f64_column(batch, "LOGM_ERR")?;
        let logsfr = f64_column(batch, "LOGSFR")?;
        let logsfr_err = f64_column(batch, "LOGSFR_ERR")?;
        let agnfrac = f64_column(batch, "AGNFRAC")?;
        let uv = f64_column(batch, "UV")?;
        let vj = f64_column(batch, "VJ")?;
        let flag_masspdf = f64_column(batch, "FLAG_MASSPDF")?;
        let flag_sfrpdf = f64_column(batch, "FLAG_SFRPDF")?;
        let flagoptical = i64_column(batch, "FLAGOPTICAL")?;
        let flaginfrared = i64_column(batch, "FLAGINFRARED")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let (Some(targetid), Some(ra), Some(dec), Some(z), Some(logm)) =
                (targetid[i], ra[i], dec[i], z[i], logm[i])
            else {
                continue;
            };
            rows.push(DesiDr1Cigale {
                targetid,
                ra,
                dec,
                z,
                spectype: spectype[i].clone().unwrap_or_default(),
                chi2: chi2[i],
                logm,
                logm_err: logm_err[i],
                logsfr: logsfr[i],
                logsfr_err: logsfr_err[i],
                agnfrac: agnfrac[i],
                uv: uv[i],
                vj: vj[i],
                flag_masspdf: flag_masspdf[i],
                flag_sfrpdf: flag_sfrpdf[i],
                flagoptical: flagoptical[i],
                flaginfrared: flaginfrared[i],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for DesiDr1Cigale {}

// ---------------------------------------------------------------------------
// CatWISE2020 -- parquet, converted from the published .tbl tables by boompy
// ---------------------------------------------------------------------------

/// One row of the CatWISE2020 catalog.
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct CatWise2020 {
    #[serde(rename(serialize = "_id"))]
    pub source_id: String,
    pub source_name: String,
    pub ra: f64,
    pub dec: f64,
    pub sigra: f64,
    pub sigdec: f64,
    pub w1mpro: Option<f64>,
    pub w2mpro: Option<f64>,
    pub w1sigmpro: Option<f64>,
    pub w2sigmpro: Option<f64>,
    pub w1rchi2: Option<f64>,
    pub w2rchi2: Option<f64>,
    pub pmra: Option<f64>,
    pub pmdec: Option<f64>,
    pub sigpmra: Option<f64>,
    pub sigpmdec: Option<f64>,
    pub unwise_objid: Option<String>,
}

impl super::arrow::FromRecordBatch for CatWise2020 {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, string_column};

        let source_id = string_column(batch, "source_id")?;
        let source_name = string_column(batch, "source_name")?;
        let ra = f64_column(batch, "ra")?;
        let dec = f64_column(batch, "dec")?;
        let sigra = f64_column(batch, "sigra")?;
        let sigdec = f64_column(batch, "sigdec")?;
        let w1mpro = f64_column(batch, "w1mpro")?;
        let w2mpro = f64_column(batch, "w2mpro")?;
        let w1sigmpro = f64_column(batch, "w1sigmpro")?;
        let w2sigmpro = f64_column(batch, "w2sigmpro")?;
        let w1rchi2 = f64_column(batch, "w1rchi2")?;
        let w2rchi2 = f64_column(batch, "w2rchi2")?;
        let pmra = f64_column(batch, "pmra")?;
        let pmdec = f64_column(batch, "pmdec")?;
        let sigpmra = f64_column(batch, "sigpmra")?;
        let sigpmdec = f64_column(batch, "sigpmdec")?;
        let unwise_objid = string_column(batch, "unwise_objid")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let (Some(source_id), Some(ra), Some(dec)) = (source_id[i].clone(), ra[i], dec[i])
            else {
                continue;
            };
            rows.push(CatWise2020 {
                source_id,
                source_name: source_name[i].clone().unwrap_or_default(),
                ra,
                dec,
                sigra: sigra[i].unwrap_or_default(),
                sigdec: sigdec[i].unwrap_or_default(),
                w1mpro: w1mpro[i],
                w2mpro: w2mpro[i],
                w1sigmpro: w1sigmpro[i],
                w2sigmpro: w2sigmpro[i],
                w1rchi2: w1rchi2[i],
                w2rchi2: w2rchi2[i],
                pmra: pmra[i],
                pmdec: pmdec[i],
                sigpmra: sigpmra[i],
                sigpmdec: sigpmdec[i],
                unwise_objid: unwise_objid[i].clone().filter(|s| !s.is_empty()),
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for CatWise2020 {}

// ---------------------------------------------------------------------------
// Gaia DR3 -- csv, read directly from the published gzipped files
// ---------------------------------------------------------------------------

/// Empty and the literal "null" both mean absent in the Gaia CSV dumps.
///
/// Read through a string rather than with `Option<T>` directly because serde's
/// numeric parsers reject "null" outright, which would fail the whole file.
fn gaia_nullable<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: std::str::FromStr,
    <T as std::str::FromStr>::Err: std::fmt::Display,
{
    use serde::de::Error;
    let raw = String::deserialize(deserializer)?;
    if raw.is_empty() || raw == "null" {
        return Ok(None);
    }
    raw.parse().map(Some).map_err(D::Error::custom)
}

/// One source from Gaia DR3, as published in the `GaiaSource` CSV dumps.
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct Gaia {
    #[serde(rename(serialize = "_id"))]
    pub source_id: i64,
    pub ra: f64,
    pub dec: f64,
    #[serde(deserialize_with = "gaia_nullable")]
    pub ra_error: Option<f64>,
    #[serde(deserialize_with = "gaia_nullable")]
    pub dec_error: Option<f64>,
    #[serde(deserialize_with = "gaia_nullable")]
    pub parallax: Option<f64>,
    #[serde(deserialize_with = "gaia_nullable")]
    pub parallax_error: Option<f64>,
    #[serde(deserialize_with = "gaia_nullable")]
    pub pm: Option<f64>,
    #[serde(deserialize_with = "gaia_nullable")]
    pub pmra: Option<f64>,
    #[serde(deserialize_with = "gaia_nullable")]
    pub pmra_error: Option<f64>,
    #[serde(deserialize_with = "gaia_nullable")]
    pub pmdec: Option<f64>,
    #[serde(deserialize_with = "gaia_nullable")]
    pub pmdec_error: Option<f64>,
    #[serde(deserialize_with = "gaia_nullable")]
    pub phot_g_mean_mag: Option<f64>,
    #[serde(deserialize_with = "gaia_nullable")]
    pub phot_bp_mean_mag: Option<f64>,
    #[serde(deserialize_with = "gaia_nullable")]
    pub phot_rp_mean_mag: Option<f64>,
    #[serde(deserialize_with = "gaia_nullable")]
    pub ruwe: Option<f64>,
    #[serde(deserialize_with = "gaia_nullable")]
    pub phot_bp_rp_excess_factor: Option<f64>,
}

impl HasCoordinates for Gaia {}

/// One source from Gaia DR4, as boompy reads it from ESA's `gaia_source`
/// parquet files. DR4 has no `phot_bp_rp_excess_factor`.
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct GaiaDr4 {
    #[serde(rename(serialize = "_id"))]
    pub source_id: i64,
    pub ra: f64,
    pub dec: f64,
    pub ra_error: Option<f64>,
    pub dec_error: Option<f64>,
    pub parallax: Option<f64>,
    pub parallax_error: Option<f64>,
    pub pm: Option<f64>,
    pub pmra: Option<f64>,
    pub pmra_error: Option<f64>,
    pub pmdec: Option<f64>,
    pub pmdec_error: Option<f64>,
    pub phot_g_mean_mag: Option<f64>,
    pub phot_bp_mean_mag: Option<f64>,
    pub phot_rp_mean_mag: Option<f64>,
    pub phot_g_n_obs: Option<i32>,
    pub phot_bp_n_obs: Option<i32>,
    pub phot_rp_n_obs: Option<i32>,
    pub ruwe: Option<f64>,
    pub bp_rp: Option<f64>,
    /// `NON_VARIABLE`, `POSSIBLE` or `VARIABLE`; absent where Gaia has
    /// `NOT_AVAILABLE`.
    pub phot_variable_flag: Option<String>,
    pub classprob_dsc_combmod_quasar: Option<f64>,
    pub classprob_dsc_combmod_galaxy: Option<f64>,
    pub classprob_dsc_combmod_star: Option<f64>,
}

impl super::arrow::FromRecordBatch for GaiaDr4 {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column, string_column};

        let source_id = i64_column(batch, "source_id")?;
        let ra = f64_column(batch, "ra")?;
        let dec = f64_column(batch, "dec")?;
        let ra_error = f64_column(batch, "ra_error")?;
        let dec_error = f64_column(batch, "dec_error")?;
        let parallax = f64_column(batch, "parallax")?;
        let parallax_error = f64_column(batch, "parallax_error")?;
        let pm = f64_column(batch, "pm")?;
        let pmra = f64_column(batch, "pmra")?;
        let pmra_error = f64_column(batch, "pmra_error")?;
        let pmdec = f64_column(batch, "pmdec")?;
        let pmdec_error = f64_column(batch, "pmdec_error")?;
        let phot_g_mean_mag = f64_column(batch, "phot_g_mean_mag")?;
        let phot_bp_mean_mag = f64_column(batch, "phot_bp_mean_mag")?;
        let phot_rp_mean_mag = f64_column(batch, "phot_rp_mean_mag")?;
        let phot_g_n_obs = i64_column(batch, "phot_g_n_obs")?;
        let phot_bp_n_obs = i64_column(batch, "phot_bp_n_obs")?;
        let phot_rp_n_obs = i64_column(batch, "phot_rp_n_obs")?;
        let ruwe = f64_column(batch, "ruwe")?;
        let bp_rp = f64_column(batch, "bp_rp")?;
        let phot_variable_flag = string_column(batch, "phot_variable_flag")?;
        let quasar = f64_column(batch, "classprob_dsc_combmod_quasar")?;
        let galaxy = f64_column(batch, "classprob_dsc_combmod_galaxy")?;
        let star = f64_column(batch, "classprob_dsc_combmod_star")?;

        let count = |v: Option<i64>| v.and_then(|v| i32::try_from(v).ok());
        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let (Some(source_id), Some(ra), Some(dec)) = (source_id[i], ra[i], dec[i]) else {
                continue;
            };
            rows.push(GaiaDr4 {
                source_id,
                ra,
                dec,
                ra_error: ra_error[i],
                dec_error: dec_error[i],
                parallax: parallax[i],
                parallax_error: parallax_error[i],
                pm: pm[i],
                pmra: pmra[i],
                pmra_error: pmra_error[i],
                pmdec: pmdec[i],
                pmdec_error: pmdec_error[i],
                phot_g_mean_mag: phot_g_mean_mag[i],
                phot_bp_mean_mag: phot_bp_mean_mag[i],
                phot_rp_mean_mag: phot_rp_mean_mag[i],
                phot_g_n_obs: count(phot_g_n_obs[i]),
                phot_bp_n_obs: count(phot_bp_n_obs[i]),
                phot_rp_n_obs: count(phot_rp_n_obs[i]),
                ruwe: ruwe[i],
                bp_rp: bp_rp[i],
                phot_variable_flag: phot_variable_flag[i]
                    .clone()
                    .filter(|flag| flag != "NOT_AVAILABLE"),
                classprob_dsc_combmod_quasar: quasar[i],
                classprob_dsc_combmod_galaxy: galaxy[i],
                classprob_dsc_combmod_star: star[i],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for GaiaDr4 {}

/// Stellar parameters and chemical abundances for Gaia DR4 XP sources (All The
/// Stars, Ji et al. v0.7A, Zenodo 25803138). `_id` is the Gaia DR4 `source_id`,
/// matching `Gaia_DR4`.
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct GaiaDr4XpParams {
    #[serde(rename(serialize = "_id"))]
    pub source_id: i64,
    /// Matched Gaia DR3 `source_id`; absent where DR4 has no DR3 match (-1).
    pub dr3_source_id: Option<i64>,
    pub ra: f64,
    pub dec: f64,
    pub phot_g_mean_mag: Option<f64>,
    /// Adopted step-1 effective temperature [K], blended toward the hot gate above 8.5 kK.
    pub teff: Option<f64>,
    /// Adopted step-1 surface gravity [dex].
    pub logg: Option<f64>,
    /// Adopted step-1 metallicity [M/H] [dex]; absent on the hot branch.
    pub mh: Option<f64>,
    /// Calibrated 1-sigma uncertainties for step-1 parameters; absent on the hot branch.
    pub teff_sigma: Option<f64>,
    pub logg_sigma: Option<f64>,
    pub mh_sigma: Option<f64>,
    /// 5-fold ensemble spreads for step-1 parameters (reliability rankers, not error bars).
    pub teff_std: Option<f64>,
    pub logg_std: Option<f64>,
    pub mh_cool_std: Option<f64>,
    pub hot_branch: Option<bool>,
    /// OB-star refinement parameters (>10 kK with WISE); absent for cooler stars.
    pub teff_ob: Option<f64>,
    pub logg_ob: Option<f64>,
    pub av_ob: Option<f64>,
    pub rv_ob: Option<f64>,
    /// Step-2 ASPCAP-scale stellar parameters, calibrated 1-sigma errors and quality tiers (1 best, 3 lowest).
    pub s2_teff: Option<f64>,
    pub s2_teff_sigma: Option<f64>,
    pub s2_teff_tier: Option<i32>,
    pub s2_logg: Option<f64>,
    pub s2_logg_sigma: Option<f64>,
    pub s2_logg_tier: Option<i32>,
    pub s2_mh: Option<f64>,
    pub s2_mh_sigma: Option<f64>,
    pub s2_mh_tier: Option<i32>,
    pub s2_alpha_m: Option<f64>,
    pub s2_alpha_m_sigma: Option<f64>,
    pub s2_alpha_m_tier: Option<i32>,
    pub s2_c_m: Option<f64>,
    pub s2_c_m_sigma: Option<f64>,
    pub s2_c_m_tier: Option<i32>,
    pub s2_n_m: Option<f64>,
    pub s2_n_m_sigma: Option<f64>,
    pub s2_n_m_tier: Option<i32>,
    pub wise_used: Option<bool>,
    pub tmass_used: Option<bool>,
    /// SFD98 and merged 3D-map E(B-V) reddening [mag].
    pub ebv_sfd: Option<f64>,
    pub ebvm2_d0: Option<f64>,
    /// Clean BP/RP flux excess flag (|c_star_z_pop| <= 3).
    pub c_star_clean: Option<bool>,
    /// Flags mid/late-M dwarfs where step-1/step-2 Teff is unreliable.
    pub cool_dwarf_flag: Option<bool>,
    pub p_wd: Option<f64>,
    /// White-dwarf subtype (`DA`, `DB`, `DC`, `DO`, `DQ`, `DZ`, `WD+MS`, `CV`); absent for `NOT_WD`.
    pub wd_class: Option<String>,
    pub p_qso: Option<f64>,
    pub qso: Option<bool>,
    pub p_yso: Option<f64>,
    pub yso_flag: Option<bool>,
    /// Gaia DR4 `phot_variable_best_class`; absent when unclassified.
    pub vclass: Option<String>,
}

impl super::arrow::FromRecordBatch for GaiaDr4XpParams {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{bool_column, f64_column, i64_column, string_column};

        let source_id = i64_column(batch, "source_id")?;
        let dr3_source_id = i64_column(batch, "dr3_source_id")?;
        let ra = f64_column(batch, "ra")?;
        let dec = f64_column(batch, "dec")?;
        let phot_g_mean_mag = f64_column(batch, "phot_g_mean_mag")?;
        let teff = f64_column(batch, "teff")?;
        let logg = f64_column(batch, "logg")?;
        let mh = f64_column(batch, "mh")?;
        let teff_sigma = f64_column(batch, "teff_sigma")?;
        let logg_sigma = f64_column(batch, "logg_sigma")?;
        let mh_sigma = f64_column(batch, "mh_sigma")?;
        let teff_std = f64_column(batch, "teff_std")?;
        let logg_std = f64_column(batch, "logg_std")?;
        let mh_cool_std = f64_column(batch, "mh_cool_std")?;
        let hot_branch = bool_column(batch, "hot_branch")?;
        let teff_ob = f64_column(batch, "teff_ob")?;
        let logg_ob = f64_column(batch, "logg_ob")?;
        let av_ob = f64_column(batch, "av_ob")?;
        let rv_ob = f64_column(batch, "rv_ob")?;
        let s2_teff = f64_column(batch, "s2_teff")?;
        let s2_teff_sigma = f64_column(batch, "s2_teff_sigma")?;
        let s2_teff_tier = i64_column(batch, "s2_teff_tier")?;
        let s2_logg = f64_column(batch, "s2_logg")?;
        let s2_logg_sigma = f64_column(batch, "s2_logg_sigma")?;
        let s2_logg_tier = i64_column(batch, "s2_logg_tier")?;
        let s2_mh = f64_column(batch, "s2_mh")?;
        let s2_mh_sigma = f64_column(batch, "s2_mh_sigma")?;
        let s2_mh_tier = i64_column(batch, "s2_mh_tier")?;
        let s2_alpha_m = f64_column(batch, "s2_alpha_m")?;
        let s2_alpha_m_sigma = f64_column(batch, "s2_alpha_m_sigma")?;
        let s2_alpha_m_tier = i64_column(batch, "s2_alpha_m_tier")?;
        let s2_c_m = f64_column(batch, "s2_c_m")?;
        let s2_c_m_sigma = f64_column(batch, "s2_c_m_sigma")?;
        let s2_c_m_tier = i64_column(batch, "s2_c_m_tier")?;
        let s2_n_m = f64_column(batch, "s2_n_m")?;
        let s2_n_m_sigma = f64_column(batch, "s2_n_m_sigma")?;
        let s2_n_m_tier = i64_column(batch, "s2_n_m_tier")?;
        let wise_used = bool_column(batch, "wise_used")?;
        let tmass_used = bool_column(batch, "tmass_used")?;
        let ebv_sfd = f64_column(batch, "ebv_sfd")?;
        let ebvm2_d0 = f64_column(batch, "ebvm2_d0")?;
        let c_star_clean = bool_column(batch, "c_star_clean")?;
        let cool_dwarf_flag = bool_column(batch, "cool_dwarf_flag")?;
        let p_wd = f64_column(batch, "p_wd")?;
        let wd_class = string_column(batch, "wd_class")?;
        let p_qso = f64_column(batch, "p_qso")?;
        let qso = bool_column(batch, "qso")?;
        let p_yso = f64_column(batch, "p_yso")?;
        let yso_flag = bool_column(batch, "yso_flag")?;
        let vclass = string_column(batch, "vclass")?;

        let tier = |v: Option<i64>| v.and_then(|v| i32::try_from(v).ok());
        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let (Some(source_id), Some(ra), Some(dec)) = (source_id[i], ra[i], dec[i]) else {
                continue;
            };
            rows.push(GaiaDr4XpParams {
                source_id,
                dr3_source_id: dr3_source_id[i].filter(|id| *id >= 0),
                ra,
                dec,
                phot_g_mean_mag: phot_g_mean_mag[i],
                teff: teff[i],
                logg: logg[i],
                mh: mh[i],
                teff_sigma: teff_sigma[i],
                logg_sigma: logg_sigma[i],
                mh_sigma: mh_sigma[i],
                teff_std: teff_std[i],
                logg_std: logg_std[i],
                mh_cool_std: mh_cool_std[i],
                hot_branch: hot_branch[i],
                teff_ob: teff_ob[i],
                logg_ob: logg_ob[i],
                av_ob: av_ob[i],
                rv_ob: rv_ob[i],
                s2_teff: s2_teff[i],
                s2_teff_sigma: s2_teff_sigma[i],
                s2_teff_tier: tier(s2_teff_tier[i]),
                s2_logg: s2_logg[i],
                s2_logg_sigma: s2_logg_sigma[i],
                s2_logg_tier: tier(s2_logg_tier[i]),
                s2_mh: s2_mh[i],
                s2_mh_sigma: s2_mh_sigma[i],
                s2_mh_tier: tier(s2_mh_tier[i]),
                s2_alpha_m: s2_alpha_m[i],
                s2_alpha_m_sigma: s2_alpha_m_sigma[i],
                s2_alpha_m_tier: tier(s2_alpha_m_tier[i]),
                s2_c_m: s2_c_m[i],
                s2_c_m_sigma: s2_c_m_sigma[i],
                s2_c_m_tier: tier(s2_c_m_tier[i]),
                s2_n_m: s2_n_m[i],
                s2_n_m_sigma: s2_n_m_sigma[i],
                s2_n_m_tier: tier(s2_n_m_tier[i]),
                wise_used: wise_used[i],
                tmass_used: tmass_used[i],
                ebv_sfd: ebv_sfd[i],
                ebvm2_d0: ebvm2_d0[i],
                c_star_clean: c_star_clean[i],
                cool_dwarf_flag: cool_dwarf_flag[i],
                p_wd: p_wd[i],
                wd_class: wd_class[i]
                    .clone()
                    .filter(|c| !c.is_empty() && c != "NOT_WD"),
                p_qso: p_qso[i],
                qso: qso[i],
                p_yso: p_yso[i],
                yso_flag: yso_flag[i],
                vclass: vclass[i].clone().filter(|c| !c.is_empty()),
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for GaiaDr4XpParams {}

// ---------------------------------------------------------------------------
// GALEX -- csv, read directly from the published GUVcat AIS files
// ---------------------------------------------------------------------------

/// GALEX writes -999 rather than leaving a magnitude blank.
///
/// Stored as an explicit absence: -999 as a magnitude would be an absurdly
/// bright source, and a crossmatch has no way to tell it from a real one.
fn galex_sentinel<'de, D>(deserializer: D) -> Result<Option<f64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value: Option<f64> = gaia_nullable(deserializer)?;
    Ok(value.filter(|v| *v > -999.0))
}

/// One row of the GALEX GUVcat_AIS catalog.
///
/// <https://iopscience.iop.org/article/10.3847/1538-4365/aa7053/meta>
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct Galex {
    #[serde(rename(serialize = "_id"))]
    pub objid: i64,
    pub ra: f64,
    pub dec: f64,
    #[serde(deserialize_with = "galex_sentinel")]
    pub fuv_mag: Option<f64>,
    #[serde(deserialize_with = "galex_sentinel")]
    pub fuv_magerr: Option<f64>,
    #[serde(deserialize_with = "galex_sentinel")]
    pub nuv_mag: Option<f64>,
    #[serde(deserialize_with = "galex_sentinel")]
    pub nuv_magerr: Option<f64>,
    #[serde(alias = "fexptime", deserialize_with = "gaia_nullable")]
    pub fuv_exp: Option<f64>,
    #[serde(alias = "nexptime", deserialize_with = "gaia_nullable")]
    pub nuv_exp: Option<f64>,
}

impl HasCoordinates for Galex {}

// ---------------------------------------------------------------------------
// VSX -- fixed-width text
// ---------------------------------------------------------------------------

/// One row of the AAVSO International Variable Star Index.
///
/// Published as a single fixed-width `vsx.dat`. Column positions are the file's
/// own and are not self-describing, so they are named once here.
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct Vsx {
    #[serde(rename(serialize = "_id"))]
    pub oid: i64,
    pub name: String,
    pub var_flag: i32,
    pub ra: f64,
    pub dec: f64,
    /// Variability types, which the file separates with `|`.
    pub types: Vec<String>,
    pub max: Option<f64>,
    pub max_band: Option<String>,
    /// Whether `min` is an amplitude rather than a magnitude.
    pub min_is_amplitude: bool,
    pub min: Option<f64>,
    pub min_band: Option<String>,
    pub epoch: Option<f64>,
    pub period: Option<f64>,
    pub spectral_type: Option<String>,
}

/// Byte offsets of each field in `vsx.dat`.
mod vsx_col {
    pub const OID: (usize, usize) = (0, 8);
    pub const NAME: (usize, usize) = (8, 40);
    pub const VAR_FLAG: (usize, usize) = (40, 42);
    pub const RA: (usize, usize) = (42, 52);
    pub const DEC: (usize, usize) = (52, 62);
    pub const TYPES: (usize, usize) = (62, 96);
    pub const MAX: (usize, usize) = (96, 105);
    pub const MAX_BAND: (usize, usize) = (105, 110);
    pub const MIN_IS_AMPLITUDE: (usize, usize) = (110, 118);
    pub const MIN: (usize, usize) = (118, 127);
    pub const MIN_BAND: (usize, usize) = (127, 137);
    pub const EPOCH: (usize, usize) = (137, 156);
    pub const PERIOD: (usize, usize) = (156, 174);
    pub const SPECTRAL_TYPE: (usize, usize) = (174, 204);
}

impl super::ascii::FromAsciiRow for Vsx {
    fn from_line(line: &str) -> Result<Self, String> {
        let field = |(start, end): (usize, usize)| column(line, start, end).trim();

        let oid = field(vsx_col::OID)
            .parse()
            .map_err(|e| format!("oid {:?}: {}", field(vsx_col::OID), e))?;
        let name = field(vsx_col::NAME);
        if name.is_empty() {
            // The name is the only human-readable identifier on the record.
            return Err("empty name".to_string());
        }
        let ra = field(vsx_col::RA)
            .parse()
            .map_err(|e| format!("ra {:?}: {}", field(vsx_col::RA), e))?;
        let dec = field(vsx_col::DEC)
            .parse()
            .map_err(|e| format!("dec {:?}: {}", field(vsx_col::DEC), e))?;

        Ok(Vsx {
            oid,
            name: name.to_string(),
            // Absent rather than fatal: the flag is metadata about the record,
            // not the star, and a blank one should not drop a real variable.
            var_flag: optional(field(vsx_col::VAR_FLAG)).unwrap_or_default(),
            ra,
            dec,
            types: optional_string(field(vsx_col::TYPES))
                .map(|t| t.split('|').map(|s| s.trim().to_string()).collect())
                .unwrap_or_default(),
            max: optional(field(vsx_col::MAX)),
            max_band: optional_string(field(vsx_col::MAX_BAND)),
            min_is_amplitude: matches!(
                field(vsx_col::MIN_IS_AMPLITUDE)
                    .to_ascii_lowercase()
                    .as_str(),
                "1" | "true" | "yes" | "y"
            ),
            min: optional(field(vsx_col::MIN)),
            min_band: optional_string(field(vsx_col::MIN_BAND)),
            epoch: optional(field(vsx_col::EPOCH)),
            period: optional(field(vsx_col::PERIOD)),
            spectral_type: optional_string(field(vsx_col::SPECTRAL_TYPE)),
        })
    }
}

impl HasCoordinates for Vsx {}

// ---------------------------------------------------------------------------
// Pan-STARRS -- parquet, from the HATS mirror on S3
// ---------------------------------------------------------------------------

/// One object from the Pan-STARRS "otmo" (object-mean) table.
///
/// Stored keys are the survey's own camelCase column names, which the
/// crossmatch projections are written against; `raMean`/`decMean` are stored as
/// plain `ra`/`dec` so the shared coordinate handling applies.
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct PanStarrs {
    #[serde(rename(serialize = "_id"))]
    pub obj_id: i64,
    pub ra: f64,
    pub dec: f64,
    #[serde(rename(serialize = "gMeanPSFMag"))]
    pub g_mean_psf_mag: Option<f64>,
    #[serde(rename(serialize = "gMeanPSFMagErr"))]
    pub g_mean_psf_mag_err: Option<f64>,
    #[serde(rename(serialize = "rMeanPSFMag"))]
    pub r_mean_psf_mag: Option<f64>,
    #[serde(rename(serialize = "rMeanPSFMagErr"))]
    pub r_mean_psf_mag_err: Option<f64>,
    #[serde(rename(serialize = "iMeanPSFMag"))]
    pub i_mean_psf_mag: Option<f64>,
    #[serde(rename(serialize = "iMeanPSFMagErr"))]
    pub i_mean_psf_mag_err: Option<f64>,
    #[serde(rename(serialize = "zMeanPSFMag"))]
    pub z_mean_psf_mag: Option<f64>,
    #[serde(rename(serialize = "zMeanPSFMagErr"))]
    pub z_mean_psf_mag_err: Option<f64>,
    #[serde(rename(serialize = "yMeanPSFMag"))]
    pub y_mean_psf_mag: Option<f64>,
    #[serde(rename(serialize = "yMeanPSFMagErr"))]
    pub y_mean_psf_mag_err: Option<f64>,
}

impl super::arrow::FromRecordBatch for PanStarrs {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column};

        let obj_id = i64_column(batch, "objID")?;
        let ra = f64_column(batch, "raMean")?;
        let dec = f64_column(batch, "decMean")?;
        let g = f64_column(batch, "gMeanPSFMag")?;
        let g_err = f64_column(batch, "gMeanPSFMagErr")?;
        let r = f64_column(batch, "rMeanPSFMag")?;
        let r_err = f64_column(batch, "rMeanPSFMagErr")?;
        let i_band = f64_column(batch, "iMeanPSFMag")?;
        let i_err = f64_column(batch, "iMeanPSFMagErr")?;
        let z = f64_column(batch, "zMeanPSFMag")?;
        let z_err = f64_column(batch, "zMeanPSFMagErr")?;
        let y = f64_column(batch, "yMeanPSFMag")?;
        let y_err = f64_column(batch, "yMeanPSFMagErr")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            // Pan-STARRS writes -999 for an unmeasured mean position, which
            // f64_column keeps as a number; a source without a real position
            // cannot be crossmatched and would fail the 2dsphere index.
            let (Some(obj_id), Some(ra), Some(dec)) = (obj_id[row], ra[row], dec[row]) else {
                continue;
            };
            if !(0.0..=360.0).contains(&ra) || !(-90.0..=90.0).contains(&dec) {
                continue;
            }
            rows.push(PanStarrs {
                obj_id,
                ra,
                dec,
                g_mean_psf_mag: g[row],
                g_mean_psf_mag_err: g_err[row],
                r_mean_psf_mag: r[row],
                r_mean_psf_mag_err: r_err[row],
                i_mean_psf_mag: i_band[row],
                i_mean_psf_mag_err: i_err[row],
                z_mean_psf_mag: z[row],
                z_mean_psf_mag_err: z_err[row],
                y_mean_psf_mag: y[row],
                y_mean_psf_mag_err: y_err[row],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for PanStarrs {}

/// DR2 stack morphology joined to PS1-STRM by objID.
#[derive(Debug, Serialize, Deserialize)]
pub struct Ps1Host {
    #[serde(rename = "_id")]
    pub id: i64,
    pub ra: f64,
    pub dec: f64,
    #[serde(rename = "rKronRad")]
    pub kron_radius_arcsec: f64,
    #[serde(rename = "rExtNSigma")]
    pub extendedness_sigma: f64,
    pub strm_class: String,
    pub strm_prob_galaxy: f64,
    pub strm_z_phot: Option<f64>,
    pub strm_z_phot_err: Option<f64>,
}

impl HasCoordinates for Ps1Host {}

// ---------------------------------------------------------------------------
// Legacy Survey DR9 -- parquet, merged from the published sweep and photo-z
// FITS pairs by boompy
// ---------------------------------------------------------------------------

/// The Legacy Survey composite id: `objid + (brickid << N) + (release << 40)`.
///
/// A brick id occupies 16 bits before DR10 (release < 10000) and 20 from DR10
/// on, which is the packing the `LSDR10` collection's ids were built with. The
/// release sits above both, so a DR9 and a DR10 source sharing a brick and an
/// object number still get different ids -- which is what lets a deployment
/// hold both releases without either one's documents landing on the other's.
fn legacy_survey_id(release: i64, brickid: i64, objid: i64) -> i64 {
    let shift = if release >= 10_000 { 20 } else { 16 };
    objid + (brickid << shift) + (release << 40)
}

/// One Legacy Survey DR9 source, with the photo-z columns merged in.
///
/// Field names are DR10's, because the crossmatch projections and the
/// host-galaxy association are written against those and a DR9 row has to
/// answer to the same names. `flux_i` is the exception and is absent rather
/// than null: DR9 predates the i-band, so there is no such column upstream.
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct LsDr9 {
    #[serde(rename(serialize = "_id"))]
    pub id: i64,
    pub ra: f64,
    pub dec: f64,
    /// Tractor morphological type: `PSF`, `REX`, `EXP`, `DEV`, `SER` or `DUP`.
    /// Stored as `objtype` because `type` is what the sweeps call it and a
    /// document key of that name reads as a BSON type to anyone skimming.
    pub objtype: String,
    pub ebv: Option<f64>,
    pub z_spec: Option<f64>,
    /// Which survey contributed the spectroscopic redshift, absent when none
    /// did.
    pub survey: Option<String>,
    pub z_phot_mean: Option<f64>,
    pub z_phot_median: Option<f64>,
    pub z_phot_std: Option<f64>,
    pub z_phot_l95: Option<f64>,
    pub z_phot_u95: Option<f64>,
    pub flux_g: Option<f64>,
    pub flux_r: Option<f64>,
    pub flux_z: Option<f64>,
    pub flux_w1: Option<f64>,
    pub flux_w2: Option<f64>,
    pub flux_w3: Option<f64>,
    pub flux_w4: Option<f64>,
    /// Tractor ellipse: half-light radius in arcsec and the two ellipticity
    /// components. `shape_r` is 0 for point sources, which have no extent.
    pub shape_r: Option<f64>,
    pub shape_e1: Option<f64>,
    pub shape_e2: Option<f64>,
    /// Sersic index, fit only for `SER` objects. Putting the half-light radius
    /// on an isophotal scale needs it; `REX` and `EXP` are n = 1 and `DEV` is
    /// n = 4 by definition, so its absence is not a missing measurement there.
    pub sersic: Option<f64>,
    /// Per-band inverse variances. `flux_r * sqrt(flux_ivar_r)` is the r-band
    /// signal-to-noise that separates a marginal `REX` detection from a real
    /// galaxy; g and z give that cut a fallback when r is missing.
    pub flux_ivar_g: Option<f64>,
    pub flux_ivar_r: Option<f64>,
    pub flux_ivar_z: Option<f64>,
    pub flux_ivar_w1: Option<f64>,
    pub flux_ivar_w2: Option<f64>,
    pub flux_ivar_w3: Option<f64>,
    /// Fraction of the flux in this object's aperture contributed by its
    /// neighbors. A high value marks a shredded fragment of a larger galaxy
    /// rather than a host.
    pub fracflux_g: Option<f64>,
    pub fracflux_r: Option<f64>,
    pub fracflux_z: Option<f64>,
    /// Exposures per band. A zero distinguishes "not observed in this band"
    /// from "observed and not detected", which otherwise both read as a
    /// missing flux.
    pub nobs_g: Option<i64>,
    pub nobs_r: Option<i64>,
    pub nobs_z: Option<i64>,
}

impl super::arrow::FromRecordBatch for LsDr9 {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column, string_column};

        // boompy writes exactly these columns out of each sweep and photo-z
        // pair. Naming them again here is how the reader says what it needs,
        // and a column that stopped being written fails with its own name
        // rather than becoming a collection of null fields.
        let release = i64_column(batch, "release")?;
        let brickid = i64_column(batch, "brickid")?;
        let objid = i64_column(batch, "objid")?;
        let ra = f64_column(batch, "ra")?;
        let dec = f64_column(batch, "dec")?;
        let objtype = string_column(batch, "type")?;
        let ebv = f64_column(batch, "ebv")?;
        let z_spec = f64_column(batch, "z_spec")?;
        let survey = string_column(batch, "survey")?;
        let z_phot_mean = f64_column(batch, "z_phot_mean")?;
        let z_phot_median = f64_column(batch, "z_phot_median")?;
        let z_phot_std = f64_column(batch, "z_phot_std")?;
        let z_phot_l95 = f64_column(batch, "z_phot_l95")?;
        let z_phot_u95 = f64_column(batch, "z_phot_u95")?;
        let flux_g = f64_column(batch, "flux_g")?;
        let flux_r = f64_column(batch, "flux_r")?;
        let flux_z = f64_column(batch, "flux_z")?;
        let flux_w1 = f64_column(batch, "flux_w1")?;
        let flux_w2 = f64_column(batch, "flux_w2")?;
        let flux_w3 = f64_column(batch, "flux_w3")?;
        let flux_w4 = f64_column(batch, "flux_w4")?;
        let shape_r = f64_column(batch, "shape_r")?;
        let shape_e1 = f64_column(batch, "shape_e1")?;
        let shape_e2 = f64_column(batch, "shape_e2")?;
        let sersic = f64_column(batch, "sersic")?;
        let flux_ivar_g = f64_column(batch, "flux_ivar_g")?;
        let flux_ivar_r = f64_column(batch, "flux_ivar_r")?;
        let flux_ivar_z = f64_column(batch, "flux_ivar_z")?;
        let flux_ivar_w1 = f64_column(batch, "flux_ivar_w1")?;
        let flux_ivar_w2 = f64_column(batch, "flux_ivar_w2")?;
        let flux_ivar_w3 = f64_column(batch, "flux_ivar_w3")?;
        let fracflux_g = f64_column(batch, "fracflux_g")?;
        let fracflux_r = f64_column(batch, "fracflux_r")?;
        let fracflux_z = f64_column(batch, "fracflux_z")?;
        let nobs_g = i64_column(batch, "nobs_g")?;
        let nobs_r = i64_column(batch, "nobs_r")?;
        let nobs_z = i64_column(batch, "nobs_z")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            // Without all three id columns there is no stable `_id`, so a
            // resumed ingest would duplicate the row rather than overwrite it;
            // without a position it cannot be crossmatched at all. Skip either
            // rather than fabricate the missing half.
            let (Some(release), Some(brickid), Some(objid), Some(ra), Some(dec), Some(objtype)) = (
                release[row],
                brickid[row],
                objid[row],
                ra[row],
                dec[row],
                objtype[row].clone(),
            ) else {
                continue;
            };
            rows.push(LsDr9 {
                id: legacy_survey_id(release, brickid, objid),
                ra,
                dec,
                objtype,
                ebv: ebv[row],
                z_spec: z_spec[row],
                survey: survey[row].clone(),
                z_phot_mean: z_phot_mean[row],
                z_phot_median: z_phot_median[row],
                z_phot_std: z_phot_std[row],
                z_phot_l95: z_phot_l95[row],
                z_phot_u95: z_phot_u95[row],
                flux_g: flux_g[row],
                flux_r: flux_r[row],
                flux_z: flux_z[row],
                flux_w1: flux_w1[row],
                flux_w2: flux_w2[row],
                flux_w3: flux_w3[row],
                flux_w4: flux_w4[row],
                shape_r: shape_r[row],
                shape_e1: shape_e1[row],
                shape_e2: shape_e2[row],
                sersic: sersic[row],
                flux_ivar_g: flux_ivar_g[row],
                flux_ivar_r: flux_ivar_r[row],
                flux_ivar_z: flux_ivar_z[row],
                flux_ivar_w1: flux_ivar_w1[row],
                flux_ivar_w2: flux_ivar_w2[row],
                flux_ivar_w3: flux_ivar_w3[row],
                fracflux_g: fracflux_g[row],
                fracflux_r: fracflux_r[row],
                fracflux_z: fracflux_z[row],
                nobs_g: nobs_g[row],
                nobs_r: nobs_r[row],
                nobs_z: nobs_z[row],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for LsDr9 {}

#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct LsDr10 {
    #[serde(rename(serialize = "_id"))]
    pub id: i64,
    pub ra: f64,
    pub dec: f64,
    pub objtype: String,
    pub ebv: Option<f64>,
    pub z_spec: Option<f64>,
    pub survey: Option<String>,
    pub z_phot_mean: Option<f64>,
    pub z_phot_median: Option<f64>,
    pub z_phot_std: Option<f64>,
    pub z_phot_l95: Option<f64>,
    pub z_phot_u95: Option<f64>,
    pub flux_g: Option<f64>,
    pub flux_r: Option<f64>,
    pub flux_i: Option<f64>,
    pub flux_z: Option<f64>,
    pub flux_w1: Option<f64>,
    pub flux_w2: Option<f64>,
    pub flux_w3: Option<f64>,
    pub flux_w4: Option<f64>,
    pub shape_r: Option<f64>,
    pub shape_e1: Option<f64>,
    pub shape_e2: Option<f64>,
    pub sersic: Option<f64>,
    pub flux_ivar_g: Option<f64>,
    pub flux_ivar_r: Option<f64>,
    pub flux_ivar_i: Option<f64>,
    pub flux_ivar_z: Option<f64>,
    pub flux_ivar_w1: Option<f64>,
    pub flux_ivar_w2: Option<f64>,
    pub flux_ivar_w3: Option<f64>,
    pub fracflux_g: Option<f64>,
    pub fracflux_r: Option<f64>,
    pub fracflux_i: Option<f64>,
    pub fracflux_z: Option<f64>,
    pub fracflux_w1: Option<f64>,
    pub nobs_g: Option<i64>,
    pub nobs_r: Option<i64>,
    pub nobs_i: Option<i64>,
    pub nobs_z: Option<i64>,
}

impl super::arrow::FromRecordBatch for LsDr10 {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column, string_column};

        let release = i64_column(batch, "release")?;
        let brickid = i64_column(batch, "brickid")?;
        let objid = i64_column(batch, "objid")?;
        let ra = f64_column(batch, "ra")?;
        let dec = f64_column(batch, "dec")?;
        let objtype = string_column(batch, "type")?;
        let ebv = f64_column(batch, "ebv")?;
        let z_spec = f64_column(batch, "z_spec")?;
        let survey = string_column(batch, "survey")?;
        let z_phot_mean = f64_column(batch, "z_phot_mean")?;
        let z_phot_median = f64_column(batch, "z_phot_median")?;
        let z_phot_std = f64_column(batch, "z_phot_std")?;
        let z_phot_l95 = f64_column(batch, "z_phot_l95")?;
        let z_phot_u95 = f64_column(batch, "z_phot_u95")?;
        let flux_g = f64_column(batch, "flux_g")?;
        let flux_r = f64_column(batch, "flux_r")?;
        let flux_i = f64_column(batch, "flux_i")?;
        let flux_z = f64_column(batch, "flux_z")?;
        let flux_w1 = f64_column(batch, "flux_w1")?;
        let flux_w2 = f64_column(batch, "flux_w2")?;
        let flux_w3 = f64_column(batch, "flux_w3")?;
        let flux_w4 = f64_column(batch, "flux_w4")?;
        let shape_r = f64_column(batch, "shape_r")?;
        let shape_e1 = f64_column(batch, "shape_e1")?;
        let shape_e2 = f64_column(batch, "shape_e2")?;
        let sersic = f64_column(batch, "sersic")?;
        let flux_ivar_g = f64_column(batch, "flux_ivar_g")?;
        let flux_ivar_r = f64_column(batch, "flux_ivar_r")?;
        let flux_ivar_i = f64_column(batch, "flux_ivar_i")?;
        let flux_ivar_z = f64_column(batch, "flux_ivar_z")?;
        let flux_ivar_w1 = f64_column(batch, "flux_ivar_w1")?;
        let flux_ivar_w2 = f64_column(batch, "flux_ivar_w2")?;
        let flux_ivar_w3 = f64_column(batch, "flux_ivar_w3")?;
        let fracflux_g = f64_column(batch, "fracflux_g")?;
        let fracflux_r = f64_column(batch, "fracflux_r")?;
        let fracflux_i = f64_column(batch, "fracflux_i")?;
        let fracflux_z = f64_column(batch, "fracflux_z")?;
        let fracflux_w1 = f64_column(batch, "fracflux_w1")?;
        let nobs_g = i64_column(batch, "nobs_g")?;
        let nobs_r = i64_column(batch, "nobs_r")?;
        let nobs_i = i64_column(batch, "nobs_i")?;
        let nobs_z = i64_column(batch, "nobs_z")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let (Some(release), Some(brickid), Some(objid), Some(ra), Some(dec), Some(objtype)) = (
                release[row],
                brickid[row],
                objid[row],
                ra[row],
                dec[row],
                objtype[row].clone(),
            ) else {
                continue;
            };
            rows.push(LsDr10 {
                id: legacy_survey_id(release, brickid, objid),
                ra,
                dec,
                objtype,
                ebv: ebv[row],
                z_spec: z_spec[row],
                survey: survey[row].clone(),
                z_phot_mean: z_phot_mean[row],
                z_phot_median: z_phot_median[row],
                z_phot_std: z_phot_std[row],
                z_phot_l95: z_phot_l95[row],
                z_phot_u95: z_phot_u95[row],
                flux_g: flux_g[row],
                flux_r: flux_r[row],
                flux_i: flux_i[row],
                flux_z: flux_z[row],
                flux_w1: flux_w1[row],
                flux_w2: flux_w2[row],
                flux_w3: flux_w3[row],
                flux_w4: flux_w4[row],
                shape_r: shape_r[row],
                shape_e1: shape_e1[row],
                shape_e2: shape_e2[row],
                sersic: sersic[row],
                flux_ivar_g: flux_ivar_g[row],
                flux_ivar_r: flux_ivar_r[row],
                flux_ivar_i: flux_ivar_i[row],
                flux_ivar_z: flux_ivar_z[row],
                flux_ivar_w1: flux_ivar_w1[row],
                flux_ivar_w2: flux_ivar_w2[row],
                flux_ivar_w3: flux_ivar_w3[row],
                fracflux_g: fracflux_g[row],
                fracflux_r: fracflux_r[row],
                fracflux_i: fracflux_i[row],
                fracflux_z: fracflux_z[row],
                fracflux_w1: fracflux_w1[row],
                nobs_g: nobs_g[row],
                nobs_r: nobs_r[row],
                nobs_i: nobs_i[row],
                nobs_z: nobs_z[row],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for LsDr10 {}

#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct Erass1 {
    #[serde(rename(serialize = "_id"))]
    pub uid: i64,
    pub iauname: String,
    pub ra: f64,
    pub dec: f64,
    pub pos_err: Option<f64>,
    pub mjd_min: Option<f64>,
    pub mjd_max: Option<f64>,
    pub ext: Option<f64>,
    pub ext_like: Option<f64>,
    pub det_like_0: Option<f64>,
    pub ml_rate_1: Option<f64>,
    pub ml_rate_err_1: Option<f64>,
    pub ml_flux_1: Option<f64>,
    pub ml_flux_err_1: Option<f64>,
    pub ml_rate_p1: Option<f64>,
    pub ml_rate_err_p1: Option<f64>,
    pub ml_rate_p2: Option<f64>,
    pub ml_rate_err_p2: Option<f64>,
    pub ml_rate_p3: Option<f64>,
    pub ml_rate_err_p3: Option<f64>,
    pub flag_sp_snr: Option<i64>,
    pub flag_sp_bps: Option<i64>,
    pub flag_sp_scl: Option<i64>,
    pub flag_sp_lga: Option<i64>,
    pub flag_sp_gc_cons: Option<i64>,
    pub flag_opt: Option<i64>,
}

impl super::arrow::FromRecordBatch for Erass1 {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column, string_column};

        let uid = i64_column(batch, "UID")?;
        let iauname = string_column(batch, "IAUNAME")?;
        let ra = f64_column(batch, "RA")?;
        let dec = f64_column(batch, "DEC")?;
        let pos_err = f64_column(batch, "POS_ERR")?;
        let mjd_min = f64_column(batch, "MJD_MIN")?;
        let mjd_max = f64_column(batch, "MJD_MAX")?;
        let ext = f64_column(batch, "EXT")?;
        let ext_like = f64_column(batch, "EXT_LIKE")?;
        let det_like_0 = f64_column(batch, "DET_LIKE_0")?;
        let ml_rate_1 = f64_column(batch, "ML_RATE_1")?;
        let ml_rate_err_1 = f64_column(batch, "ML_RATE_ERR_1")?;
        let ml_flux_1 = f64_column(batch, "ML_FLUX_1")?;
        let ml_flux_err_1 = f64_column(batch, "ML_FLUX_ERR_1")?;
        let ml_rate_p1 = f64_column(batch, "ML_RATE_P1")?;
        let ml_rate_err_p1 = f64_column(batch, "ML_RATE_ERR_P1")?;
        let ml_rate_p2 = f64_column(batch, "ML_RATE_P2")?;
        let ml_rate_err_p2 = f64_column(batch, "ML_RATE_ERR_P2")?;
        let ml_rate_p3 = f64_column(batch, "ML_RATE_P3")?;
        let ml_rate_err_p3 = f64_column(batch, "ML_RATE_ERR_P3")?;
        let flag_sp_snr = i64_column(batch, "FLAG_SP_SNR")?;
        let flag_sp_bps = i64_column(batch, "FLAG_SP_BPS")?;
        let flag_sp_scl = i64_column(batch, "FLAG_SP_SCL")?;
        let flag_sp_lga = i64_column(batch, "FLAG_SP_LGA")?;
        let flag_sp_gc_cons = i64_column(batch, "FLAG_SP_GC_CONS")?;
        let flag_opt = i64_column(batch, "FLAG_OPT")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let (Some(uid), Some(ra), Some(dec)) = (uid[row], ra[row], dec[row]) else {
                continue;
            };
            rows.push(Erass1 {
                uid,
                iauname: iauname[row].clone().unwrap_or_default(),
                ra,
                dec,
                pos_err: pos_err[row],
                mjd_min: mjd_min[row],
                mjd_max: mjd_max[row],
                ext: ext[row],
                ext_like: ext_like[row],
                det_like_0: det_like_0[row],
                ml_rate_1: ml_rate_1[row],
                ml_rate_err_1: ml_rate_err_1[row],
                ml_flux_1: ml_flux_1[row],
                ml_flux_err_1: ml_flux_err_1[row],
                ml_rate_p1: ml_rate_p1[row],
                ml_rate_err_p1: ml_rate_err_p1[row],
                ml_rate_p2: ml_rate_p2[row],
                ml_rate_err_p2: ml_rate_err_p2[row],
                ml_rate_p3: ml_rate_p3[row],
                ml_rate_err_p3: ml_rate_err_p3[row],
                flag_sp_snr: flag_sp_snr[row],
                flag_sp_bps: flag_sp_bps[row],
                flag_sp_scl: flag_sp_scl[row],
                flag_sp_lga: flag_sp_lga[row],
                flag_sp_gc_cons: flag_sp_gc_cons[row],
                flag_opt: flag_opt[row],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for Erass1 {}

#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct FiveXmm {
    #[serde(rename(serialize = "_id"))]
    pub srcid: i64,
    pub iauname: String,
    pub ra: f64,
    pub dec: f64,
    pub radec_err: Option<f64>,
    pub n_obs: Option<i64>,
    pub mjd_first: Option<f64>,
    pub mjd_last: Option<f64>,
    pub ep_flux: Option<f64>,
    pub ep_flux_err: Option<f64>,
    pub ep_det_ml: Option<f64>,
    pub ep_hr1: Option<f64>,
    pub ep_hr2: Option<f64>,
    pub ep_hr3: Option<f64>,
    pub ep_hr4: Option<f64>,
    pub extent: Option<f64>,
    pub extent_ml: Option<f64>,
    pub sum_flag: Option<i64>,
    pub var_flag: Option<bool>,
    pub fvar: Option<f64>,
    pub var_prob: Option<f64>,
    pub fratio: Option<f64>,
    pub classx_class: Option<String>,
    pub classx_prob_agn: Option<f64>,
    pub classx_prob_star: Option<f64>,
    pub classx_prob_gal_xrb: Option<f64>,
    pub classx_prob_gal_cv: Option<f64>,
}

impl super::arrow::FromRecordBatch for FiveXmm {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{bool_column, f64_column, i64_column, string_column};

        let srcid = i64_column(batch, "SRCID")?;
        let iauname = string_column(batch, "IAUNAME")?;
        let ra = f64_column(batch, "RA")?;
        let dec = f64_column(batch, "DEC")?;
        let radec_err = f64_column(batch, "RADEC_ERR")?;
        let n_obs = i64_column(batch, "N_OBS")?;
        let mjd_first = f64_column(batch, "MJD_FIRST")?;
        let mjd_last = f64_column(batch, "MJD_LAST")?;
        let ep_flux = f64_column(batch, "EP_FLUX")?;
        let ep_flux_err = f64_column(batch, "EP_FLUX_ERR")?;
        let ep_det_ml = f64_column(batch, "EP_DET_ML")?;
        let ep_hr1 = f64_column(batch, "EP_HR1")?;
        let ep_hr2 = f64_column(batch, "EP_HR2")?;
        let ep_hr3 = f64_column(batch, "EP_HR3")?;
        let ep_hr4 = f64_column(batch, "EP_HR4")?;
        let extent = f64_column(batch, "EXTENT")?;
        let extent_ml = f64_column(batch, "EXTENT_ML")?;
        let sum_flag = i64_column(batch, "SUM_FLAG")?;
        let var_flag = bool_column(batch, "VAR_FLAG")?;
        let fvar = f64_column(batch, "FVAR")?;
        let var_prob = f64_column(batch, "VAR_PROB")?;
        let fratio = f64_column(batch, "FRATIO")?;
        let classx_class = string_column(batch, "CLASSX_CLASS")?;
        let classx_prob_agn = f64_column(batch, "CLASSX_PROB_AGN")?;
        let classx_prob_star = f64_column(batch, "CLASSX_PROB_STAR")?;
        let classx_prob_gal_xrb = f64_column(batch, "CLASSX_PROB_GAL_XRB")?;
        let classx_prob_gal_cv = f64_column(batch, "CLASSX_PROB_GAL_CV")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let (Some(srcid), Some(ra), Some(dec)) = (srcid[row], ra[row], dec[row]) else {
                continue;
            };
            rows.push(FiveXmm {
                srcid,
                iauname: iauname[row].clone().unwrap_or_default(),
                ra,
                dec,
                radec_err: radec_err[row],
                n_obs: n_obs[row],
                mjd_first: mjd_first[row],
                mjd_last: mjd_last[row],
                ep_flux: ep_flux[row],
                ep_flux_err: ep_flux_err[row],
                ep_det_ml: ep_det_ml[row],
                ep_hr1: ep_hr1[row],
                ep_hr2: ep_hr2[row],
                ep_hr3: ep_hr3[row],
                ep_hr4: ep_hr4[row],
                extent: extent[row],
                extent_ml: extent_ml[row],
                sum_flag: sum_flag[row],
                var_flag: var_flag[row],
                fvar: fvar[row],
                var_prob: var_prob[row],
                fratio: fratio[row],
                classx_class: classx_class[row].clone().filter(|s| !s.is_empty()),
                classx_prob_agn: classx_prob_agn[row],
                classx_prob_star: classx_prob_star[row],
                classx_prob_gal_xrb: classx_prob_gal_xrb[row],
                classx_prob_gal_cv: classx_prob_gal_cv[row],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for FiveXmm {}

#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct TwoSxps {
    #[serde(rename(serialize = "_id"))]
    pub id: i64,
    #[serde(rename(serialize = "IAUName"))]
    pub iau_name: String,
    pub ra: f64,
    pub dec: f64,
    #[serde(rename(serialize = "Err90"))]
    pub err90: Option<f64>,
    #[serde(rename(serialize = "AstromType"))]
    pub astrom_type: Option<i64>,
    #[serde(rename(serialize = "DetFlag"))]
    pub det_flag: Option<i64>,
    #[serde(rename(serialize = "FieldFlag"))]
    pub field_flag: Option<i64>,
    #[serde(rename(serialize = "NumObs"))]
    pub num_obs: Option<i64>,
    #[serde(rename(serialize = "NumDetObs"))]
    pub num_det_obs: Option<i64>,
    #[serde(rename(serialize = "FirstDetDate"))]
    pub first_det_date: Option<String>,
    #[serde(rename(serialize = "LastDetDate"))]
    pub last_det_date: Option<String>,
    #[serde(rename(serialize = "Rate_band0"))]
    pub rate_band0: Option<f64>,
    #[serde(rename(serialize = "Rate_band0_pos"))]
    pub rate_band0_pos: Option<f64>,
    #[serde(rename(serialize = "Rate_band0_neg"))]
    pub rate_band0_neg: Option<f64>,
    #[serde(rename(serialize = "PeakRate_band0"))]
    pub peak_rate_band0: Option<f64>,
    #[serde(rename(serialize = "HR1"))]
    pub hr1: Option<f64>,
    #[serde(rename(serialize = "HR2"))]
    pub hr2: Option<f64>,
    #[serde(rename(serialize = "PvarPchiSnapshot_band0"))]
    pub pvar_pchi_snapshot_band0: Option<f64>,
    #[serde(rename(serialize = "PvarPchiObsID_band0"))]
    pub pvar_pchi_obsid_band0: Option<f64>,
    #[serde(rename(serialize = "PowFlux"))]
    pub pow_flux: Option<f64>,
    #[serde(rename(serialize = "PowFlux_pos"))]
    pub pow_flux_pos: Option<f64>,
    #[serde(rename(serialize = "PowFlux_neg"))]
    pub pow_flux_neg: Option<f64>,
}

impl super::arrow::FromRecordBatch for TwoSxps {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column, string_column};

        let id = i64_column(batch, "2SXPS_ID")?;
        let iau_name = string_column(batch, "IAUName")?;
        let ra = f64_column(batch, "RA")?;
        let dec = f64_column(batch, "Decl")?;
        let err90 = f64_column(batch, "Err90")?;
        let astrom_type = i64_column(batch, "AstromType")?;
        let det_flag = i64_column(batch, "DetFlag")?;
        let field_flag = i64_column(batch, "FieldFlag")?;
        let num_obs = i64_column(batch, "NumObs")?;
        let num_det_obs = i64_column(batch, "NumDetObs")?;
        let first_det_date = string_column(batch, "FirstDetDate")?;
        let last_det_date = string_column(batch, "LastDetDate")?;
        let rate_band0 = f64_column(batch, "Rate_band0")?;
        let rate_band0_pos = f64_column(batch, "Rate_band0_pos")?;
        let rate_band0_neg = f64_column(batch, "Rate_band0_neg")?;
        let peak_rate_band0 = f64_column(batch, "PeakRate_band0")?;
        let hr1 = f64_column(batch, "HR1")?;
        let hr2 = f64_column(batch, "HR2")?;
        let pvar_pchi_snapshot_band0 = f64_column(batch, "PvarPchiSnapshot_band0")?;
        let pvar_pchi_obsid_band0 = f64_column(batch, "PvarPchiObsID_band0")?;
        let pow_flux = f64_column(batch, "PowFlux")?;
        let pow_flux_pos = f64_column(batch, "PowFlux_pos")?;
        let pow_flux_neg = f64_column(batch, "PowFlux_neg")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let (Some(id), Some(ra), Some(dec)) = (id[row], ra[row], dec[row]) else {
                continue;
            };
            rows.push(TwoSxps {
                id,
                iau_name: iau_name[row].clone().unwrap_or_default(),
                ra,
                dec,
                err90: err90[row],
                astrom_type: astrom_type[row],
                det_flag: det_flag[row],
                field_flag: field_flag[row],
                num_obs: num_obs[row],
                num_det_obs: num_det_obs[row],
                first_det_date: first_det_date[row].clone().filter(|s| !s.is_empty()),
                last_det_date: last_det_date[row].clone().filter(|s| !s.is_empty()),
                rate_band0: rate_band0[row],
                rate_band0_pos: rate_band0_pos[row],
                rate_band0_neg: rate_band0_neg[row],
                peak_rate_band0: peak_rate_band0[row],
                hr1: hr1[row],
                hr2: hr2[row],
                pvar_pchi_snapshot_band0: pvar_pchi_snapshot_band0[row],
                pvar_pchi_obsid_band0: pvar_pchi_obsid_band0[row],
                pow_flux: pow_flux[row],
                pow_flux_pos: pow_flux_pos[row],
                pow_flux_neg: pow_flux_neg[row],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for TwoSxps {}

#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct FourFgl {
    #[serde(rename(serialize = "_id"))]
    pub source_name: String,
    pub ra: f64,
    pub dec: f64,
    #[serde(rename(serialize = "DataRelease"))]
    pub data_release: Option<i64>,
    #[serde(rename(serialize = "Conf_95_SemiMajor"))]
    pub conf_95_semi_major: Option<f64>,
    #[serde(rename(serialize = "Conf_95_SemiMinor"))]
    pub conf_95_semi_minor: Option<f64>,
    #[serde(rename(serialize = "Conf_95_PosAng"))]
    pub conf_95_pos_ang: Option<f64>,
    #[serde(rename(serialize = "Signif_Avg"))]
    pub signif_avg: Option<f64>,
    #[serde(rename(serialize = "Flux1000"))]
    pub flux1000: Option<f64>,
    #[serde(rename(serialize = "Unc_Flux1000"))]
    pub unc_flux1000: Option<f64>,
    #[serde(rename(serialize = "Energy_Flux100"))]
    pub energy_flux100: Option<f64>,
    #[serde(rename(serialize = "Unc_Energy_Flux100"))]
    pub unc_energy_flux100: Option<f64>,
    #[serde(rename(serialize = "SpectrumType"))]
    pub spectrum_type: Option<String>,
    #[serde(rename(serialize = "PL_Index"))]
    pub pl_index: Option<f64>,
    #[serde(rename(serialize = "Variability_Index"))]
    pub variability_index: Option<f64>,
    #[serde(rename(serialize = "Frac_Variability"))]
    pub frac_variability: Option<f64>,
    #[serde(rename(serialize = "Flags"))]
    pub flags: Option<i64>,
    #[serde(rename(serialize = "CLASS1"))]
    pub class1: Option<String>,
    #[serde(rename(serialize = "CLASS2"))]
    pub class2: Option<String>,
    #[serde(rename(serialize = "ASSOC1"))]
    pub assoc1: Option<String>,
    #[serde(rename(serialize = "ASSOC2"))]
    pub assoc2: Option<String>,
    #[serde(rename(serialize = "ASSOC_PROB_BAY"))]
    pub assoc_prob_bay: Option<f64>,
    #[serde(rename(serialize = "ASSOC_PROB_LR"))]
    pub assoc_prob_lr: Option<f64>,
    #[serde(rename(serialize = "RA_Counterpart"))]
    pub ra_counterpart: Option<f64>,
    #[serde(rename(serialize = "DEC_Counterpart"))]
    pub dec_counterpart: Option<f64>,
}

impl super::arrow::FromRecordBatch for FourFgl {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column, string_column};

        let source_name = string_column(batch, "Source_Name")?;
        let ra = f64_column(batch, "RAJ2000")?;
        let dec = f64_column(batch, "DEJ2000")?;
        let data_release = i64_column(batch, "DataRelease")?;
        let conf_95_semi_major = f64_column(batch, "Conf_95_SemiMajor")?;
        let conf_95_semi_minor = f64_column(batch, "Conf_95_SemiMinor")?;
        let conf_95_pos_ang = f64_column(batch, "Conf_95_PosAng")?;
        let signif_avg = f64_column(batch, "Signif_Avg")?;
        let flux1000 = f64_column(batch, "Flux1000")?;
        let unc_flux1000 = f64_column(batch, "Unc_Flux1000")?;
        let energy_flux100 = f64_column(batch, "Energy_Flux100")?;
        let unc_energy_flux100 = f64_column(batch, "Unc_Energy_Flux100")?;
        let spectrum_type = string_column(batch, "SpectrumType")?;
        let pl_index = f64_column(batch, "PL_Index")?;
        let variability_index = f64_column(batch, "Variability_Index")?;
        let frac_variability = f64_column(batch, "Frac_Variability")?;
        let flags = i64_column(batch, "Flags")?;
        let class1 = string_column(batch, "CLASS1")?;
        let class2 = string_column(batch, "CLASS2")?;
        let assoc1 = string_column(batch, "ASSOC1")?;
        let assoc2 = string_column(batch, "ASSOC2")?;
        let assoc_prob_bay = f64_column(batch, "ASSOC_PROB_BAY")?;
        let assoc_prob_lr = f64_column(batch, "ASSOC_PROB_LR")?;
        let ra_counterpart = f64_column(batch, "RA_Counterpart")?;
        let dec_counterpart = f64_column(batch, "DEC_Counterpart")?;

        let text = |v: &Option<String>| v.clone().filter(|s| !s.is_empty());

        let mut rows = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let (Some(source_name), Some(ra), Some(dec)) =
                (source_name[row].clone(), ra[row], dec[row])
            else {
                continue;
            };
            rows.push(FourFgl {
                source_name,
                ra,
                dec,
                data_release: data_release[row],
                conf_95_semi_major: conf_95_semi_major[row],
                conf_95_semi_minor: conf_95_semi_minor[row],
                conf_95_pos_ang: conf_95_pos_ang[row],
                signif_avg: signif_avg[row],
                flux1000: flux1000[row],
                unc_flux1000: unc_flux1000[row],
                energy_flux100: energy_flux100[row],
                unc_energy_flux100: unc_energy_flux100[row],
                spectrum_type: text(&spectrum_type[row]),
                pl_index: pl_index[row],
                variability_index: variability_index[row],
                frac_variability: frac_variability[row],
                flags: flags[row],
                class1: text(&class1[row]),
                class2: text(&class2[row]),
                assoc1: text(&assoc1[row]),
                assoc2: text(&assoc2[row]),
                assoc_prob_bay: assoc_prob_bay[row],
                assoc_prob_lr: assoc_prob_lr[row],
                ra_counterpart: ra_counterpart[row],
                dec_counterpart: dec_counterpart[row],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for FourFgl {}

// ---------------------------------------------------------------------------
// REGALADE v2 -- parquet, converted from slices of the published FITS table
// ---------------------------------------------------------------------------

/// One galaxy of REGALADE v2 (Tranin et al. 2026), as host association reads
/// it: `D` in Mpc and `R1`, the ellipse's semi-major axis, in arcseconds.
///
/// `_id` is the row's position in `regalade_v2.fits`. Some galaxies have two
/// rows with different distances, and so different masses; both are kept.
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct Regalade {
    #[serde(rename(serialize = "_id"))]
    pub row: i64,
    pub ra: f64,
    pub dec: f64,
    #[serde(rename(serialize = "D"))]
    pub dist_mpc: Option<f64>,
    pub z: Option<f64>,
    /// Input catalog the redshift came from.
    pub ref_z_in: Option<i64>,
    #[serde(rename(serialize = "R1"))]
    pub r1: Option<f64>,
    /// log10 of the stellar mass in solar masses, computed at `D`.
    #[serde(rename(serialize = "logM"))]
    pub log_mstar: Option<f64>,
}

impl super::arrow::FromRecordBatch for Regalade {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column};

        let row = i64_column(batch, "row")?;
        let ra = f64_column(batch, "gal_ra")?;
        let dec = f64_column(batch, "gal_dec")?;
        let dist_mpc = f64_column(batch, "D")?;
        let z = f64_column(batch, "z")?;
        let ref_z_in = i64_column(batch, "ref_z_in")?;
        let r1 = f64_column(batch, "R1")?;
        let log_mstar = f64_column(batch, "logM")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let (Some(row), Some(ra), Some(dec)) = (row[i], ra[i], dec[i]) else {
                continue;
            };
            rows.push(Regalade {
                row,
                ra,
                dec,
                dist_mpc: dist_mpc[i],
                z: z[i],
                ref_z_in: ref_z_in[i],
                r1: r1[i],
                log_mstar: log_mstar[i],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for Regalade {}

// ---------------------------------------------------------------------------
// Euclid DR1 -- parquet, joined and filtered by boompy from IRSA's HATS tables
// ---------------------------------------------------------------------------

/// One Euclid DR1 object with a reliable spectroscopic redshift: a galaxy or
/// QSO whose rank-0 redshift for its SPE class has `spe_z_prob` >= 0.99.
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct EuclidSpe {
    #[serde(rename(serialize = "_id"))]
    pub object_id: i64,
    pub ra: f64,
    pub dec: f64,
    /// `wide` or `deep`.
    pub survey: String,
    /// `galaxy` or `qso`, the class the redshift was fitted for.
    pub spe_class: String,
    pub spe_star_prob: Option<f64>,
    pub spe_gal_prob: Option<f64>,
    pub spe_qso_prob: Option<f64>,
    pub spe_z: f64,
    pub spe_z_err: Option<f64>,
    pub spe_z_prob: Option<f64>,
    pub spe_z_rel: Option<f64>,
    pub spe_subclass: Option<String>,
}

impl super::arrow::FromRecordBatch for EuclidSpe {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column, string_column};

        let object_id = i64_column(batch, "object_id")?;
        let ra = f64_column(batch, "ra")?;
        let dec = f64_column(batch, "dec")?;
        let survey = string_column(batch, "survey")?;
        let spe_class = string_column(batch, "spe_class")?;
        let spe_star_prob = f64_column(batch, "spe_star_prob")?;
        let spe_gal_prob = f64_column(batch, "spe_gal_prob")?;
        let spe_qso_prob = f64_column(batch, "spe_qso_prob")?;
        let spe_z = f64_column(batch, "spe_z")?;
        let spe_z_err = f64_column(batch, "spe_z_err")?;
        let spe_z_prob = f64_column(batch, "spe_z_prob")?;
        let spe_z_rel = f64_column(batch, "spe_z_rel")?;
        let spe_subclass = string_column(batch, "spe_subclass")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let (Some(object_id), Some(ra), Some(dec), Some(spe_z)) =
                (object_id[i], ra[i], dec[i], spe_z[i])
            else {
                continue;
            };
            rows.push(EuclidSpe {
                object_id,
                ra,
                dec,
                survey: survey[i].clone().unwrap_or_default(),
                spe_class: spe_class[i].clone().unwrap_or_default(),
                spe_star_prob: spe_star_prob[i],
                spe_gal_prob: spe_gal_prob[i],
                spe_qso_prob: spe_qso_prob[i],
                spe_z,
                spe_z_err: spe_z_err[i],
                spe_z_prob: spe_z_prob[i],
                spe_z_rel: spe_z_rel[i],
                spe_subclass: spe_subclass[i].clone(),
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for EuclidSpe {}

/// One Euclid DR1 galaxy photometric redshift, for rows with `phz_flags` 0
/// that PHZ accepts as a galaxy and not as a star. Fluxes are in µJy;
/// `r_half_arcsec` is the MER morphology half-light radius and `mag_vis` the VIS
/// flux as an AB magnitude.
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct EuclidPhz {
    #[serde(rename(serialize = "_id"))]
    pub object_id: i64,
    pub ra: f64,
    pub dec: f64,
    pub survey: String,
    pub phz_median: Option<f64>,
    pub phz_70_int_1: Option<f64>,
    pub phz_70_int_2: Option<f64>,
    pub phz_90_int_1: Option<f64>,
    pub phz_90_int_2: Option<f64>,
    pub phz_mode_1: Option<f64>,
    pub phz_mode_1_area: Option<f64>,
    pub phz_mode_2: Option<f64>,
    pub phz_mode_2_area: Option<f64>,
    pub phz_classification: Option<i64>,
    pub phz_flags: Option<i64>,
    pub phz_weight: Option<f64>,
    pub best_chi2: Option<f64>,
    pub flux_vis_unif: Option<f64>,
    pub flux_y_unif: Option<f64>,
    pub flux_j_unif: Option<f64>,
    pub flux_h_unif: Option<f64>,
    pub r_half_arcsec: Option<f64>,
    pub mag_vis: Option<f64>,
}

impl super::arrow::FromRecordBatch for EuclidPhz {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column, string_column};

        let object_id = i64_column(batch, "object_id")?;
        let ra = f64_column(batch, "ra")?;
        let dec = f64_column(batch, "dec")?;
        let survey = string_column(batch, "survey")?;
        let phz_median = f64_column(batch, "phz_median")?;
        let phz_70_int_1 = f64_column(batch, "phz_70_int_1")?;
        let phz_70_int_2 = f64_column(batch, "phz_70_int_2")?;
        let phz_90_int_1 = f64_column(batch, "phz_90_int_1")?;
        let phz_90_int_2 = f64_column(batch, "phz_90_int_2")?;
        let phz_mode_1 = f64_column(batch, "phz_mode_1")?;
        let phz_mode_1_area = f64_column(batch, "phz_mode_1_area")?;
        let phz_mode_2 = f64_column(batch, "phz_mode_2")?;
        let phz_mode_2_area = f64_column(batch, "phz_mode_2_area")?;
        let phz_classification = i64_column(batch, "phz_classification")?;
        let phz_flags = i64_column(batch, "phz_flags")?;
        let phz_weight = f64_column(batch, "phz_weight")?;
        let best_chi2 = f64_column(batch, "best_chi2")?;
        let flux_vis_unif = f64_column(batch, "flux_vis_unif")?;
        let flux_y_unif = f64_column(batch, "flux_y_unif")?;
        let flux_j_unif = f64_column(batch, "flux_j_unif")?;
        let flux_h_unif = f64_column(batch, "flux_h_unif")?;
        let r_half_arcsec = f64_column(batch, "r_half_arcsec")?;
        let mag_vis = f64_column(batch, "mag_vis")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let (Some(object_id), Some(ra), Some(dec)) = (object_id[i], ra[i], dec[i]) else {
                continue;
            };
            rows.push(EuclidPhz {
                object_id,
                ra,
                dec,
                survey: survey[i].clone().unwrap_or_default(),
                phz_median: phz_median[i],
                phz_70_int_1: phz_70_int_1[i],
                phz_70_int_2: phz_70_int_2[i],
                phz_90_int_1: phz_90_int_1[i],
                phz_90_int_2: phz_90_int_2[i],
                phz_mode_1: phz_mode_1[i],
                phz_mode_1_area: phz_mode_1_area[i],
                phz_mode_2: phz_mode_2[i],
                phz_mode_2_area: phz_mode_2_area[i],
                phz_classification: phz_classification[i],
                phz_flags: phz_flags[i],
                phz_weight: phz_weight[i],
                best_chi2: best_chi2[i],
                flux_vis_unif: flux_vis_unif[i],
                flux_y_unif: flux_y_unif[i],
                flux_j_unif: flux_j_unif[i],
                flux_h_unif: flux_h_unif[i],
                r_half_arcsec: r_half_arcsec[i],
                mag_vis: mag_vis[i],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for EuclidPhz {}

// ---------------------------------------------------------------------------
// COSMOS deep fields -- parquet written by boompy
// ---------------------------------------------------------------------------

/// One clean COSMOS2020 Classic galaxy. Masses and SFRs are log10 (Msun,
/// Msun/yr); `r_half_arcsec` is `flux_radius` in arcseconds.
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct Cosmos2020 {
    #[serde(rename(serialize = "_id"))]
    pub id: i64,
    pub ra: f64,
    pub dec: f64,
    pub lp_zpdf: Option<f64>,
    pub lp_zpdf_l68: Option<f64>,
    pub lp_zpdf_u68: Option<f64>,
    pub lp_mass_med: Option<f64>,
    pub lp_sfr_med: Option<f64>,
    pub hsc_i_mag_auto: Option<f64>,
    pub uvista_ks_mag_auto: Option<f64>,
    pub r_half_arcsec: Option<f64>,
}

impl super::arrow::FromRecordBatch for Cosmos2020 {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column};

        let id = i64_column(batch, "id")?;
        let ra = f64_column(batch, "ra")?;
        let dec = f64_column(batch, "dec")?;
        let lp_zpdf = f64_column(batch, "lp_zpdf")?;
        let lp_zpdf_l68 = f64_column(batch, "lp_zpdf_l68")?;
        let lp_zpdf_u68 = f64_column(batch, "lp_zpdf_u68")?;
        let lp_mass_med = f64_column(batch, "lp_mass_med")?;
        let lp_sfr_med = f64_column(batch, "lp_sfr_med")?;
        let hsc_i_mag_auto = f64_column(batch, "hsc_i_mag_auto")?;
        let uvista_ks_mag_auto = f64_column(batch, "uvista_ks_mag_auto")?;
        let r_half_arcsec = f64_column(batch, "r_half_arcsec")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let (Some(id), Some(ra), Some(dec)) = (id[i], ra[i], dec[i]) else {
                continue;
            };
            rows.push(Cosmos2020 {
                id,
                ra,
                dec,
                lp_zpdf: lp_zpdf[i],
                lp_zpdf_l68: lp_zpdf_l68[i],
                lp_zpdf_u68: lp_zpdf_u68[i],
                lp_mass_med: lp_mass_med[i],
                lp_sfr_med: lp_sfr_med[i],
                hsc_i_mag_auto: hsc_i_mag_auto[i],
                uvista_ks_mag_auto: uvista_ks_mag_auto[i],
                r_half_arcsec: r_half_arcsec[i],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for Cosmos2020 {}

/// One clean COSMOS-Web DR1 galaxy. Masses and SFRs are log10; magnitudes are
/// Sersic-model AB; `r_half_arcsec` is the Sersic half-light radius circularised
/// by `sqrt(axratio_sersic)`.
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct CosmosWeb {
    #[serde(rename(serialize = "_id"))]
    pub id: i64,
    pub ra: f64,
    pub dec: f64,
    pub zfinal: Option<f64>,
    pub zpdf_med: Option<f64>,
    pub zpdf_l68: Option<f64>,
    pub zpdf_u68: Option<f64>,
    pub mass_med: Option<f64>,
    pub sfr_med: Option<f64>,
    pub mag_model_f277w: Option<f64>,
    pub mag_model_f444w: Option<f64>,
    pub radius_sersic_arcsec: Option<f64>,
    pub axratio_sersic: Option<f64>,
    pub r_half_arcsec: Option<f64>,
}

impl super::arrow::FromRecordBatch for CosmosWeb {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column};

        let id = i64_column(batch, "id")?;
        let ra = f64_column(batch, "ra")?;
        let dec = f64_column(batch, "dec")?;
        let zfinal = f64_column(batch, "zfinal")?;
        let zpdf_med = f64_column(batch, "zpdf_med")?;
        let zpdf_l68 = f64_column(batch, "zpdf_l68")?;
        let zpdf_u68 = f64_column(batch, "zpdf_u68")?;
        let mass_med = f64_column(batch, "mass_med")?;
        let sfr_med = f64_column(batch, "sfr_med")?;
        let mag_model_f277w = f64_column(batch, "mag_model_f277w")?;
        let mag_model_f444w = f64_column(batch, "mag_model_f444w")?;
        let radius_sersic_arcsec = f64_column(batch, "radius_sersic_arcsec")?;
        let axratio_sersic = f64_column(batch, "axratio_sersic")?;
        let r_half_arcsec = f64_column(batch, "r_half_arcsec")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let (Some(id), Some(ra), Some(dec)) = (id[i], ra[i], dec[i]) else {
                continue;
            };
            rows.push(CosmosWeb {
                id,
                ra,
                dec,
                zfinal: zfinal[i],
                zpdf_med: zpdf_med[i],
                zpdf_l68: zpdf_l68[i],
                zpdf_u68: zpdf_u68[i],
                mass_med: mass_med[i],
                sfr_med: sfr_med[i],
                mag_model_f277w: mag_model_f277w[i],
                mag_model_f444w: mag_model_f444w[i],
                radius_sersic_arcsec: radius_sersic_arcsec[i],
                axratio_sersic: axratio_sersic[i],
                r_half_arcsec: r_half_arcsec[i],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for CosmosWeb {}

// ---------------------------------------------------------------------------
// ZTF SCoPe -- parquet from Zenodo record 20057104 archives
// ---------------------------------------------------------------------------

/// One light-curve row of the ZTF Source Classification Project (SCoPe) catalog.
///
/// Carries all 99 published columns verbatim: ZTF light-curve `_id`, crossmatch
/// identifiers (`Gaia_EDR3___id`, `AllWISE___id`, `PS1_DR1___id`), position,
/// Lomb-Scargle `period`, ZTF `field`/`ccd`/`quad`/`filter`, and the 44 DNN and
/// 44 XGBoost class probabilities.
#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct Scope {
    #[serde(rename(serialize = "_id"))]
    pub id: i64,
    #[serde(rename(serialize = "Gaia_EDR3___id"))]
    pub gaia_edr3_id: Option<i64>,
    #[serde(rename(serialize = "AllWISE___id"))]
    pub allwise_id: Option<i64>,
    #[serde(rename(serialize = "PS1_DR1___id"))]
    pub ps1_dr1_id: Option<i64>,
    pub ra: f64,
    pub dec: f64,
    pub period: Option<f64>,
    pub field: Option<i32>,
    pub ccd: Option<i32>,
    pub quad: Option<i32>,
    pub filter: Option<i32>,
    pub agn_dnn: Option<f64>,
    pub bis_dnn: Option<f64>,
    pub blend_dnn: Option<f64>,
    pub blher_dnn: Option<f64>,
    pub blyr_dnn: Option<f64>,
    pub bogus_dnn: Option<f64>,
    pub bright_dnn: Option<f64>,
    pub ceph_dnn: Option<f64>,
    pub ceph2_dnn: Option<f64>,
    pub cv_dnn: Option<f64>,
    pub dip_dnn: Option<f64>,
    pub dp_dnn: Option<f64>,
    pub dscu_dnn: Option<f64>,
    pub e_dnn: Option<f64>,
    pub ea_dnn: Option<f64>,
    pub eb_dnn: Option<f64>,
    pub el_dnn: Option<f64>,
    pub emsms_dnn: Option<f64>,
    pub ew_dnn: Option<f64>,
    pub ext_dnn: Option<f64>,
    pub fla_dnn: Option<f64>,
    pub hp_dnn: Option<f64>,
    pub i_dnn: Option<f64>,
    pub longt_dnn: Option<f64>,
    pub lpv_dnn: Option<f64>,
    pub mir_dnn: Option<f64>,
    pub mp_dnn: Option<f64>,
    pub osarg_dnn: Option<f64>,
    pub pnp_dnn: Option<f64>,
    pub puls_dnn: Option<f64>,
    pub rrab_dnn: Option<f64>,
    pub rrblz_dnn: Option<f64>,
    pub rrc_dnn: Option<f64>,
    pub rrd_dnn: Option<f64>,
    pub rrlyr_dnn: Option<f64>,
    pub rscvn_dnn: Option<f64>,
    pub saw_dnn: Option<f64>,
    pub sin_dnn: Option<f64>,
    pub srv_dnn: Option<f64>,
    pub vnv_dnn: Option<f64>,
    pub wp_dnn: Option<f64>,
    pub wuma_dnn: Option<f64>,
    pub wvir_dnn: Option<f64>,
    pub yso_dnn: Option<f64>,
    pub agn_xgb: Option<f64>,
    pub bis_xgb: Option<f64>,
    pub blend_xgb: Option<f64>,
    pub blher_xgb: Option<f64>,
    pub blyr_xgb: Option<f64>,
    pub bogus_xgb: Option<f64>,
    pub bright_xgb: Option<f64>,
    pub ceph_xgb: Option<f64>,
    pub ceph2_xgb: Option<f64>,
    pub cv_xgb: Option<f64>,
    pub dip_xgb: Option<f64>,
    pub dp_xgb: Option<f64>,
    pub dscu_xgb: Option<f64>,
    pub e_xgb: Option<f64>,
    pub ea_xgb: Option<f64>,
    pub eb_xgb: Option<f64>,
    pub el_xgb: Option<f64>,
    pub emsms_xgb: Option<f64>,
    pub ew_xgb: Option<f64>,
    pub ext_xgb: Option<f64>,
    pub fla_xgb: Option<f64>,
    pub hp_xgb: Option<f64>,
    pub i_xgb: Option<f64>,
    pub longt_xgb: Option<f64>,
    pub lpv_xgb: Option<f64>,
    pub mir_xgb: Option<f64>,
    pub mp_xgb: Option<f64>,
    pub osarg_xgb: Option<f64>,
    pub pnp_xgb: Option<f64>,
    pub puls_xgb: Option<f64>,
    pub rrab_xgb: Option<f64>,
    pub rrblz_xgb: Option<f64>,
    pub rrc_xgb: Option<f64>,
    pub rrd_xgb: Option<f64>,
    pub rrlyr_xgb: Option<f64>,
    pub rscvn_xgb: Option<f64>,
    pub saw_xgb: Option<f64>,
    pub sin_xgb: Option<f64>,
    pub srv_xgb: Option<f64>,
    pub vnv_xgb: Option<f64>,
    pub wp_xgb: Option<f64>,
    pub wuma_xgb: Option<f64>,
    pub wvir_xgb: Option<f64>,
    pub yso_xgb: Option<f64>,
}

impl super::arrow::FromRecordBatch for Scope {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column};

        let id = i64_column(batch, "_id")?;
        let gaia_edr3_id = i64_column(batch, "Gaia_EDR3___id")?;
        let allwise_id = i64_column(batch, "AllWISE___id")?;
        let ps1_dr1_id = i64_column(batch, "PS1_DR1___id")?;
        let ra = f64_column(batch, "ra")?;
        let dec = f64_column(batch, "dec")?;
        let period = f64_column(batch, "period")?;
        // Read through `f64_column` so both float-formatted (`202.0`) and
        // integer-formatted (`295`) parquets coerce cleanly to i32.
        let field = f64_column(batch, "field")?;
        let ccd = f64_column(batch, "ccd")?;
        let quad = f64_column(batch, "quad")?;
        let filter = f64_column(batch, "filter")?;

        let agn_dnn = f64_column(batch, "agn_dnn")?;
        let bis_dnn = f64_column(batch, "bis_dnn")?;
        let blend_dnn = f64_column(batch, "blend_dnn")?;
        let blher_dnn = f64_column(batch, "blher_dnn")?;
        let blyr_dnn = f64_column(batch, "blyr_dnn")?;
        let bogus_dnn = f64_column(batch, "bogus_dnn")?;
        let bright_dnn = f64_column(batch, "bright_dnn")?;
        let ceph_dnn = f64_column(batch, "ceph_dnn")?;
        let ceph2_dnn = f64_column(batch, "ceph2_dnn")?;
        let cv_dnn = f64_column(batch, "cv_dnn")?;
        let dip_dnn = f64_column(batch, "dip_dnn")?;
        let dp_dnn = f64_column(batch, "dp_dnn")?;
        let dscu_dnn = f64_column(batch, "dscu_dnn")?;
        let e_dnn = f64_column(batch, "e_dnn")?;
        let ea_dnn = f64_column(batch, "ea_dnn")?;
        let eb_dnn = f64_column(batch, "eb_dnn")?;
        let el_dnn = f64_column(batch, "el_dnn")?;
        let emsms_dnn = f64_column(batch, "emsms_dnn")?;
        let ew_dnn = f64_column(batch, "ew_dnn")?;
        let ext_dnn = f64_column(batch, "ext_dnn")?;
        let fla_dnn = f64_column(batch, "fla_dnn")?;
        let hp_dnn = f64_column(batch, "hp_dnn")?;
        let i_dnn = f64_column(batch, "i_dnn")?;
        let longt_dnn = f64_column(batch, "longt_dnn")?;
        let lpv_dnn = f64_column(batch, "lpv_dnn")?;
        let mir_dnn = f64_column(batch, "mir_dnn")?;
        let mp_dnn = f64_column(batch, "mp_dnn")?;
        let osarg_dnn = f64_column(batch, "osarg_dnn")?;
        let pnp_dnn = f64_column(batch, "pnp_dnn")?;
        let puls_dnn = f64_column(batch, "puls_dnn")?;
        let rrab_dnn = f64_column(batch, "rrab_dnn")?;
        let rrblz_dnn = f64_column(batch, "rrblz_dnn")?;
        let rrc_dnn = f64_column(batch, "rrc_dnn")?;
        let rrd_dnn = f64_column(batch, "rrd_dnn")?;
        let rrlyr_dnn = f64_column(batch, "rrlyr_dnn")?;
        let rscvn_dnn = f64_column(batch, "rscvn_dnn")?;
        let saw_dnn = f64_column(batch, "saw_dnn")?;
        let sin_dnn = f64_column(batch, "sin_dnn")?;
        let srv_dnn = f64_column(batch, "srv_dnn")?;
        let vnv_dnn = f64_column(batch, "vnv_dnn")?;
        let wp_dnn = f64_column(batch, "wp_dnn")?;
        let wuma_dnn = f64_column(batch, "wuma_dnn")?;
        let wvir_dnn = f64_column(batch, "wvir_dnn")?;
        let yso_dnn = f64_column(batch, "yso_dnn")?;

        let agn_xgb = f64_column(batch, "agn_xgb")?;
        let bis_xgb = f64_column(batch, "bis_xgb")?;
        let blend_xgb = f64_column(batch, "blend_xgb")?;
        let blher_xgb = f64_column(batch, "blher_xgb")?;
        let blyr_xgb = f64_column(batch, "blyr_xgb")?;
        let bogus_xgb = f64_column(batch, "bogus_xgb")?;
        let bright_xgb = f64_column(batch, "bright_xgb")?;
        let ceph_xgb = f64_column(batch, "ceph_xgb")?;
        let ceph2_xgb = f64_column(batch, "ceph2_xgb")?;
        let cv_xgb = f64_column(batch, "cv_xgb")?;
        let dip_xgb = f64_column(batch, "dip_xgb")?;
        let dp_xgb = f64_column(batch, "dp_xgb")?;
        let dscu_xgb = f64_column(batch, "dscu_xgb")?;
        let e_xgb = f64_column(batch, "e_xgb")?;
        let ea_xgb = f64_column(batch, "ea_xgb")?;
        let eb_xgb = f64_column(batch, "eb_xgb")?;
        let el_xgb = f64_column(batch, "el_xgb")?;
        let emsms_xgb = f64_column(batch, "emsms_xgb")?;
        let ew_xgb = f64_column(batch, "ew_xgb")?;
        let ext_xgb = f64_column(batch, "ext_xgb")?;
        let fla_xgb = f64_column(batch, "fla_xgb")?;
        let hp_xgb = f64_column(batch, "hp_xgb")?;
        let i_xgb = f64_column(batch, "i_xgb")?;
        let longt_xgb = f64_column(batch, "longt_xgb")?;
        let lpv_xgb = f64_column(batch, "lpv_xgb")?;
        let mir_xgb = f64_column(batch, "mir_xgb")?;
        let mp_xgb = f64_column(batch, "mp_xgb")?;
        let osarg_xgb = f64_column(batch, "osarg_xgb")?;
        let pnp_xgb = f64_column(batch, "pnp_xgb")?;
        let puls_xgb = f64_column(batch, "puls_xgb")?;
        let rrab_xgb = f64_column(batch, "rrab_xgb")?;
        let rrblz_xgb = f64_column(batch, "rrblz_xgb")?;
        let rrc_xgb = f64_column(batch, "rrc_xgb")?;
        let rrd_xgb = f64_column(batch, "rrd_xgb")?;
        let rrlyr_xgb = f64_column(batch, "rrlyr_xgb")?;
        let rscvn_xgb = f64_column(batch, "rscvn_xgb")?;
        let saw_xgb = f64_column(batch, "saw_xgb")?;
        let sin_xgb = f64_column(batch, "sin_xgb")?;
        let srv_xgb = f64_column(batch, "srv_xgb")?;
        let vnv_xgb = f64_column(batch, "vnv_xgb")?;
        let wp_xgb = f64_column(batch, "wp_xgb")?;
        let wuma_xgb = f64_column(batch, "wuma_xgb")?;
        let wvir_xgb = f64_column(batch, "wvir_xgb")?;
        let yso_xgb = f64_column(batch, "yso_xgb")?;

        let to_i32 = |v: Option<f64>| v.map(|x| x.round() as i32);

        let mut rows = Vec::with_capacity(batch.num_rows());
        for row in 0..batch.num_rows() {
            let (Some(id), Some(ra), Some(dec)) = (id[row], ra[row], dec[row]) else {
                continue;
            };
            rows.push(Scope {
                id,
                gaia_edr3_id: gaia_edr3_id[row].filter(|&v| v != 0),
                allwise_id: allwise_id[row].filter(|&v| v != 0),
                ps1_dr1_id: ps1_dr1_id[row].filter(|&v| v != 0),
                ra,
                dec,
                period: period[row],
                field: to_i32(field[row]),
                ccd: to_i32(ccd[row]),
                quad: to_i32(quad[row]),
                filter: to_i32(filter[row]),
                agn_dnn: agn_dnn[row],
                bis_dnn: bis_dnn[row],
                blend_dnn: blend_dnn[row],
                blher_dnn: blher_dnn[row],
                blyr_dnn: blyr_dnn[row],
                bogus_dnn: bogus_dnn[row],
                bright_dnn: bright_dnn[row],
                ceph_dnn: ceph_dnn[row],
                ceph2_dnn: ceph2_dnn[row],
                cv_dnn: cv_dnn[row],
                dip_dnn: dip_dnn[row],
                dp_dnn: dp_dnn[row],
                dscu_dnn: dscu_dnn[row],
                e_dnn: e_dnn[row],
                ea_dnn: ea_dnn[row],
                eb_dnn: eb_dnn[row],
                el_dnn: el_dnn[row],
                emsms_dnn: emsms_dnn[row],
                ew_dnn: ew_dnn[row],
                ext_dnn: ext_dnn[row],
                fla_dnn: fla_dnn[row],
                hp_dnn: hp_dnn[row],
                i_dnn: i_dnn[row],
                longt_dnn: longt_dnn[row],
                lpv_dnn: lpv_dnn[row],
                mir_dnn: mir_dnn[row],
                mp_dnn: mp_dnn[row],
                osarg_dnn: osarg_dnn[row],
                pnp_dnn: pnp_dnn[row],
                puls_dnn: puls_dnn[row],
                rrab_dnn: rrab_dnn[row],
                rrblz_dnn: rrblz_dnn[row],
                rrc_dnn: rrc_dnn[row],
                rrd_dnn: rrd_dnn[row],
                rrlyr_dnn: rrlyr_dnn[row],
                rscvn_dnn: rscvn_dnn[row],
                saw_dnn: saw_dnn[row],
                sin_dnn: sin_dnn[row],
                srv_dnn: srv_dnn[row],
                vnv_dnn: vnv_dnn[row],
                wp_dnn: wp_dnn[row],
                wuma_dnn: wuma_dnn[row],
                wvir_dnn: wvir_dnn[row],
                yso_dnn: yso_dnn[row],
                agn_xgb: agn_xgb[row],
                bis_xgb: bis_xgb[row],
                blend_xgb: blend_xgb[row],
                blher_xgb: blher_xgb[row],
                blyr_xgb: blyr_xgb[row],
                bogus_xgb: bogus_xgb[row],
                bright_xgb: bright_xgb[row],
                ceph_xgb: ceph_xgb[row],
                ceph2_xgb: ceph2_xgb[row],
                cv_xgb: cv_xgb[row],
                dip_xgb: dip_xgb[row],
                dp_xgb: dp_xgb[row],
                dscu_xgb: dscu_xgb[row],
                e_xgb: e_xgb[row],
                ea_xgb: ea_xgb[row],
                eb_xgb: eb_xgb[row],
                el_xgb: el_xgb[row],
                emsms_xgb: emsms_xgb[row],
                ew_xgb: ew_xgb[row],
                ext_xgb: ext_xgb[row],
                fla_xgb: fla_xgb[row],
                hp_xgb: hp_xgb[row],
                i_xgb: i_xgb[row],
                longt_xgb: longt_xgb[row],
                lpv_xgb: lpv_xgb[row],
                mir_xgb: mir_xgb[row],
                mp_xgb: mp_xgb[row],
                osarg_xgb: osarg_xgb[row],
                pnp_xgb: pnp_xgb[row],
                puls_xgb: puls_xgb[row],
                rrab_xgb: rrab_xgb[row],
                rrblz_xgb: rrblz_xgb[row],
                rrc_xgb: rrc_xgb[row],
                rrd_xgb: rrd_xgb[row],
                rrlyr_xgb: rrlyr_xgb[row],
                rscvn_xgb: rscvn_xgb[row],
                saw_xgb: saw_xgb[row],
                sin_xgb: sin_xgb[row],
                srv_xgb: srv_xgb[row],
                vnv_xgb: vnv_xgb[row],
                wp_xgb: wp_xgb[row],
                wuma_xgb: wuma_xgb[row],
                wvir_xgb: wvir_xgb[row],
                yso_xgb: yso_xgb[row],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for Scope {}

#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct NedObjectDir {
    #[serde(rename(serialize = "_id"))]
    pub prefname: String,
    pub ra: f64,
    pub dec: f64,
    pub ptype: Option<String>,
    pub z: Option<f64>,
    pub zunc: Option<f64>,
    pub zflag: Option<String>,
    pub z_bibcode: Option<String>,
    pub uncmaja: Option<f64>,
    pub n_ref: Option<i64>,
}

impl super::arrow::FromRecordBatch for NedObjectDir {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column, string_column};

        let prefname = string_column(batch, "prefname")?;
        let ra = f64_column(batch, "ra")?;
        let dec = f64_column(batch, "dec")?;
        let ptype = string_column(batch, "ptype")?;
        let z = f64_column(batch, "z")?;
        let zunc = f64_column(batch, "zunc")?;
        let zflag = string_column(batch, "zflag")?;
        let z_bibcode = string_column(batch, "z_bibcode")?;
        let uncmaja = f64_column(batch, "uncmaja")?;
        let n_ref = i64_column(batch, "n_ref")?;
        let text = |v: &Option<String>| v.clone().filter(|s| !s.is_empty());

        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let (Some(prefname), Some(ra), Some(dec)) = (text(&prefname[i]), ra[i], dec[i]) else {
                continue;
            };
            rows.push(NedObjectDir {
                prefname,
                ra,
                dec,
                ptype: text(&ptype[i]),
                z: z[i],
                zunc: zunc[i],
                zflag: text(&zflag[i]),
                z_bibcode: text(&z_bibcode[i]),
                uncmaja: uncmaja[i],
                n_ref: n_ref[i],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for NedObjectDir {}

#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct EuclidLens {
    #[serde(rename(serialize = "_id"))]
    pub unique_identifier: String,
    pub ra: f64,
    pub dec: f64,
    pub euclj_name: Option<String>,
    pub expert_grade: Option<String>,
    pub expert_score: Option<f64>,
    pub mer_object_id: Option<i64>,
    pub desi_deflector_specz: Option<f64>,
    pub large_system_warning: Option<bool>,
    pub earliest_publication: Option<String>,
}

impl super::arrow::FromRecordBatch for EuclidLens {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{bool_column, f64_column, i64_column, string_column};

        let unique_identifier = string_column(batch, "Unique_Identifier")?;
        let ra = f64_column(batch, "RA_obj")?;
        let dec = f64_column(batch, "DEC_obj")?;
        let euclj_name = string_column(batch, "euclj_name")?;
        let expert_grade = string_column(batch, "Expert_Grade")?;
        let expert_score = f64_column(batch, "Expert_Score")?;
        let mer_object_id = i64_column(batch, "MER_object_id")?;
        let desi_deflector_specz = f64_column(batch, "desi_deflector_specz")?;
        let large_system_warning = bool_column(batch, "large_system_warning")?;
        let earliest_publication = string_column(batch, "earliest_publication")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let (Some(unique_identifier), Some(ra), Some(dec)) =
                (unique_identifier[i].clone(), ra[i], dec[i])
            else {
                continue;
            };
            rows.push(EuclidLens {
                unique_identifier,
                ra,
                dec,
                euclj_name: euclj_name[i].clone().filter(|s| !s.is_empty()),
                expert_grade: expert_grade[i].clone().filter(|s| !s.is_empty()),
                expert_score: expert_score[i],
                mer_object_id: mer_object_id[i],
                desi_deflector_specz: desi_deflector_specz[i],
                large_system_warning: large_system_warning[i],
                earliest_publication: earliest_publication[i].clone().filter(|s| !s.is_empty()),
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for EuclidLens {}

#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct RomanLens {
    #[serde(rename(serialize = "_id"))]
    pub name: String,
    pub ra: f64,
    pub dec: f64,
    pub grade: Option<String>,
    pub n_probable: Option<i64>,
    pub n_possible: Option<i64>,
    pub n_no: Option<i64>,
    pub prior_publication: Option<String>,
}

impl super::arrow::FromRecordBatch for RomanLens {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column, string_column};

        let name = string_column(batch, "name")?;
        let ra = f64_column(batch, "ra")?;
        let dec = f64_column(batch, "dec")?;
        let grade = string_column(batch, "grade")?;
        let n_probable = i64_column(batch, "n_probable")?;
        let n_possible = i64_column(batch, "n_possible")?;
        let n_no = i64_column(batch, "n_no")?;
        let prior_publication = string_column(batch, "prior_publication")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let (Some(name), Some(ra), Some(dec)) = (name[i].clone(), ra[i], dec[i]) else {
                continue;
            };
            rows.push(RomanLens {
                name,
                ra,
                dec,
                grade: grade[i].clone().filter(|s| !s.is_empty()),
                n_probable: n_probable[i],
                n_possible: n_possible[i],
                n_no: n_no[i],
                prior_publication: prior_publication[i].clone().filter(|s| !s.is_empty()),
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for RomanLens {}

#[serde_with::skip_serializing_none]
#[derive(Debug, Serialize, Deserialize)]
pub struct GaiaLens {
    #[serde(rename(serialize = "_id"))]
    pub name: String,
    pub ra: f64,
    pub dec: f64,
    pub source_id_1: Option<i64>,
    pub source_id_2: Option<i64>,
    pub plens: Option<f64>,
    pub time_delay: Option<f64>,
    pub time_delay_err: Option<f64>,
}

impl super::arrow::FromRecordBatch for GaiaLens {
    fn from_batch(
        batch: &::arrow::array::RecordBatch,
    ) -> Result<Vec<Self>, super::arrow::ColumnError> {
        use super::arrow::{f64_column, i64_column, string_column};

        let name = string_column(batch, "name")?;
        let ra = f64_column(batch, "ra")?;
        let dec = f64_column(batch, "dec")?;
        let source_id_1 = i64_column(batch, "source_id_1")?;
        let source_id_2 = i64_column(batch, "source_id_2")?;
        let plens = f64_column(batch, "plens")?;
        let time_delay = f64_column(batch, "time_delay")?;
        let time_delay_err = f64_column(batch, "time_delay_err")?;

        let mut rows = Vec::with_capacity(batch.num_rows());
        for i in 0..batch.num_rows() {
            let (Some(name), Some(ra), Some(dec)) = (name[i].clone(), ra[i], dec[i]) else {
                continue;
            };
            rows.push(GaiaLens {
                name,
                ra,
                dec,
                source_id_1: source_id_1[i],
                source_id_2: source_id_2[i],
                plens: plens[i],
                time_delay: time_delay[i],
                time_delay_err: time_delay_err[i],
            });
        }
        Ok(rows)
    }
}

impl HasCoordinates for GaiaLens {}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalogs::ascii::FromAsciiRow;

    /// A 2MASS PSC record with the fields this reader uses filled in and the
    /// rest blank, at the published width.
    fn psc_line(overrides: &[(usize, &str)]) -> String {
        let mut fields = vec![""; twomass_col::COUNT];
        fields[twomass_col::RA] = "12.345678";
        fields[twomass_col::DEC] = "-9.876543";
        fields[twomass_col::DESIGNATION] = "00494236-0552438";
        fields[twomass_col::J_M] = "15.123";
        fields[twomass_col::J_M + 12] = "AAA"; // ph_qual
        fields[twomass_col::NDET] = "666";
        for (index, value) in overrides {
            fields[*index] = value;
        }
        fields.join("|")
    }

    #[test]
    fn twomass_parses_a_published_record() {
        let record = TwoMass::from_line(&psc_line(&[])).expect("should parse");
        assert_eq!(record.designation, "00494236-0552438");
        assert_eq!(record.ra, 12.345678);
        assert_eq!(record.dec, -9.876543);
        assert_eq!(record.j_m, Some(15.123));
        assert_eq!(record.ph_qual.as_deref(), Some("AAA"));
        assert_eq!(record.ndet, Some(666));
    }

    #[test]
    fn twomass_reads_blank_photometry_as_absent() {
        // The PSC leaves a band blank rather than writing a sentinel, and a
        // magnitude parsed as 0.0 would be a very bright source.
        let record =
            TwoMass::from_line(&psc_line(&[(twomass_col::J_M, "   ")])).expect("should parse");
        assert_eq!(record.j_m, None);
    }

    #[test]
    fn twomass_rejects_a_truncated_line() {
        let short = "12.3|4.5|not|enough|fields";
        assert!(TwoMass::from_line(short)
            .unwrap_err()
            .contains("expected 60 fields"));
    }

    #[test]
    fn twomass_rejects_an_unparseable_position() {
        // Ingesting this with a defaulted position would place a real source at
        // the wrong point on the sky, which a crossmatch cannot detect.
        let err = TwoMass::from_line(&psc_line(&[(twomass_col::RA, "null")])).unwrap_err();
        assert!(err.starts_with("ra "), "{err}");
    }

    #[test]
    fn twomass_rejects_a_record_with_no_designation() {
        // The designation becomes `_id`; an empty one would collapse every such
        // record onto a single document.
        let err = TwoMass::from_line(&psc_line(&[(twomass_col::DESIGNATION, " ")])).unwrap_err();
        assert_eq!(err, "empty designation");
    }

    /// A vsx.dat line built from the file's own column offsets.
    fn vsx_line(overrides: &[((usize, usize), &str)]) -> String {
        let mut line = vec![b' '; 204];
        // Blank the whole field before writing, or an override shorter than
        // the value it replaces leaves the previous tail behind.
        let mut put = |(start, end): (usize, usize), value: &str| {
            line[start..end].fill(b' ');
            let bytes = value.as_bytes();
            let width = (end - start).min(bytes.len());
            line[start..start + width].copy_from_slice(&bytes[..width]);
        };
        put(vsx_col::OID, "12345");
        put(vsx_col::NAME, "RR Lyr");
        put(vsx_col::VAR_FLAG, "0");
        put(vsx_col::RA, "291.36630");
        put(vsx_col::DEC, "42.784390");
        put(vsx_col::TYPES, "RRAB|SR");
        put(vsx_col::MAX, "7.06");
        put(vsx_col::PERIOD, "0.566783");
        for (range, value) in overrides {
            put(*range, value);
        }
        String::from_utf8(line).expect("ascii")
    }

    #[test]
    fn vsx_parses_a_published_row() {
        let record = Vsx::from_line(&vsx_line(&[])).expect("should parse");
        assert_eq!(record.oid, 12345);
        assert_eq!(record.name, "RR Lyr");
        assert_eq!(record.ra, 291.36630);
        assert_eq!(record.dec, 42.784390);
        assert_eq!(record.period, Some(0.566783));
    }

    #[test]
    fn vsx_splits_the_pipe_separated_types() {
        // A star can carry several variability classifications, and storing
        // "RRAB|SR" as one string would make a type query miss it.
        let record = Vsx::from_line(&vsx_line(&[])).expect("should parse");
        assert_eq!(record.types, vec!["RRAB", "SR"]);
    }

    #[test]
    fn vsx_reads_a_blank_optional_column_as_absent() {
        let record = Vsx::from_line(&vsx_line(&[(vsx_col::MAX, "   ")])).expect("should parse");
        assert_eq!(record.max, None);
    }

    #[test]
    fn vsx_rejects_an_unparseable_position() {
        let err = Vsx::from_line(&vsx_line(&[(vsx_col::RA, "not-a-number")])).unwrap_err();
        assert!(err.starts_with("ra "), "{err}");
    }

    #[test]
    fn vsx_tolerates_a_line_shorter_than_the_declared_width() {
        // A truncated final line should be a parse error naming the field, not
        // a panic that takes the whole chunk down.
        let short = "12345   RR Lyr";
        assert!(Vsx::from_line(short).is_err());
    }

    #[test]
    fn panstarrs_document_uses_the_surveys_own_column_names() {
        // The crossmatch projections are written against these camelCase keys,
        // so renaming them to a house style would silently empty a projection.
        let doc = mongodb::bson::to_document(&PanStarrs {
            obj_id: 1,
            ra: 10.0,
            dec: 20.0,
            g_mean_psf_mag: Some(19.0),
            g_mean_psf_mag_err: None,
            r_mean_psf_mag: None,
            r_mean_psf_mag_err: None,
            i_mean_psf_mag: None,
            i_mean_psf_mag_err: None,
            z_mean_psf_mag: None,
            z_mean_psf_mag_err: None,
            y_mean_psf_mag: None,
            y_mean_psf_mag_err: None,
        })
        .expect("serializes");
        assert!(doc.contains_key("_id"));
        assert!(doc.contains_key("gMeanPSFMag"));
        // raMean/decMean are stored plainly so the shared coordinate handling
        // in `ingest` finds them.
        assert!(doc.contains_key("ra") && doc.contains_key("dec"));
        assert!(!doc.contains_key("raMean"));
    }

    #[test]
    fn ned_document_keeps_absent_values_as_explicit_nulls() {
        // Not skip_serializing_none, deliberately: consumers project these keys
        // and error when they are missing entirely.
        let doc = mongodb::bson::to_document(&Ned::default()).expect("serializes");
        assert_eq!(doc.get("z"), Some(&mongodb::bson::Bson::Null));
        assert!(doc.contains_key("DistMpc"));
        assert!(doc.contains_key("Diam_ba"));
        assert_eq!(doc.get("SFR_hybrid"), Some(&mongodb::bson::Bson::Null));
        assert_eq!(doc.get("ET_flag"), Some(&mongodb::bson::Bson::Null));
    }

    #[test]
    fn allwise_document_keys_match_the_published_column_names() {
        // boompy projects exactly these columns out of the HATS catalog, so a
        // field added to the struct without adding the column here would read
        // back as missing.
        let doc = mongodb::bson::to_document(&AllWise {
            source_id: "x".into(),
            ra: 1.0,
            dec: 2.0,
            sigra: 0.1,
            sigdec: 0.1,
            w1mpro: Some(1.0),
            w2mpro: Some(1.0),
            w3mpro: Some(1.0),
            w4mpro: Some(1.0),
            w1sigmpro: Some(1.0),
            w2sigmpro: Some(1.0),
            w3sigmpro: Some(1.0),
            w4sigmpro: Some(1.0),
            w1rchi2: Some(1.0),
            w2rchi2: Some(1.0),
            pmra: Some(1.0),
            pmdec: Some(1.0),
            sigpmra: Some(1.0),
            sigpmdec: Some(1.0),
        })
        .expect("serializes");
        // source_id is stored as _id; the other 18 keep their published names,
        // which the crossmatch projections in config.yaml are written against.
        assert!(doc.contains_key("_id"));
        assert!(!doc.contains_key("source_id"));
        assert!(doc.contains_key("w4sigmpro"));
        assert_eq!(doc.len(), 19);
    }

    /// Every record type must serialize an `_id` taken from a source
    /// identifier.
    ///
    /// The ingest's whole resume story rests on this: an interrupted chunk is
    /// re-ingested from the start, and what makes that safe rather than
    /// duplicating is that each record lands on the same `_id` and the
    /// duplicate-key error is read as "already there". A record type that let
    /// Mongo generate an `ObjectId` instead would resume by inserting every
    /// row again, silently, with no error anywhere.
    ///
    /// Reads the source rather than instances because there is nothing
    /// generic to iterate: the types share no trait, and a twelfth catalog is
    /// added by writing a twelfth struct.
    /// One DR9 row with every column boompy writes, filled with plausible
    /// values; the names in `absent` are written as nulls instead.
    fn lsdr9_batch(absent: &[&str]) -> ::arrow::array::RecordBatch {
        use ::arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
        use ::arrow::datatypes::{Field, Schema};
        use std::sync::Arc;

        const INTS: [(&str, i64); 6] = [
            ("release", 9011),
            ("brickid", 7),
            ("objid", 3),
            ("nobs_g", 2),
            ("nobs_r", 3),
            ("nobs_z", 0),
        ];
        const STRINGS: [(&str, &str); 2] = [("type", "SER"), ("survey", "SDSS")];
        const FLOATS: [(&str, f64); 29] = [
            ("ra", 10.5),
            ("dec", 40.25),
            ("ebv", 0.02),
            ("z_spec", 0.11),
            ("z_phot_mean", 0.12),
            ("z_phot_median", 0.13),
            ("z_phot_std", 0.01),
            ("z_phot_l95", 0.05),
            ("z_phot_u95", 0.2),
            ("flux_g", 10.0),
            ("flux_r", 20.0),
            ("flux_z", 30.0),
            ("flux_w1", 40.0),
            ("flux_w2", 41.0),
            ("flux_w3", 42.0),
            ("flux_w4", 43.0),
            ("shape_r", 1.5),
            ("shape_e1", 0.1),
            ("shape_e2", -0.2),
            ("sersic", 2.0),
            ("flux_ivar_g", 100.0),
            ("flux_ivar_r", 200.0),
            ("flux_ivar_z", 300.0),
            ("flux_ivar_w1", 1.0),
            ("flux_ivar_w2", 0.5),
            ("flux_ivar_w3", 0.1),
            ("fracflux_g", 0.01),
            ("fracflux_r", 0.02),
            ("fracflux_z", 0.03),
        ];

        let mut fields = Vec::new();
        let mut columns: Vec<ArrayRef> = Vec::new();
        for (name, value) in INTS {
            let value = (!absent.contains(&name)).then_some(value);
            fields.push(Field::new(name, ::arrow::datatypes::DataType::Int64, true));
            columns.push(Arc::new(Int64Array::from(vec![value])));
        }
        for (name, value) in STRINGS {
            let value = (!absent.contains(&name)).then_some(value);
            fields.push(Field::new(name, ::arrow::datatypes::DataType::Utf8, true));
            columns.push(Arc::new(StringArray::from(vec![value])));
        }
        for (name, value) in FLOATS {
            let value = (!absent.contains(&name)).then_some(value);
            fields.push(Field::new(
                name,
                ::arrow::datatypes::DataType::Float64,
                true,
            ));
            columns.push(Arc::new(Float64Array::from(vec![value])));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("valid batch")
    }

    fn one_lsdr9_row(absent: &[&str]) -> Vec<LsDr9> {
        use crate::catalogs::arrow::FromRecordBatch;
        LsDr9::from_batch(&lsdr9_batch(absent)).expect("every column is present")
    }

    #[test]
    fn lsdr9_id_keeps_the_releases_apart() {
        // Same brick and object number in two releases: the shift rule is what
        // makes those two different documents rather than one overwriting the
        // other if a deployment holds both.
        assert_ne!(
            legacy_survey_id(9011, 7, 3),
            legacy_survey_id(10000, 7, 3),
            "DR9 and DR10 ids collide"
        );
        // The survey's own rule: 16 bits for the brick before DR10, 20 from
        // DR10 on, and the release above both.
        assert_eq!(legacy_survey_id(9011, 1, 3), 3 + (1 << 16) + (9011 << 40));
        assert_eq!(legacy_survey_id(10000, 1, 3), 3 + (1 << 20) + (10000 << 40));
    }

    #[test]
    fn lsdr9_document_keys_are_the_ones_the_crossmatch_projections_read() {
        // These are DR10's column names, and config.yaml's LSDR10 projection
        // plus the host-galaxy association are written against them. A DR9 row
        // that answered to different names would store fine and then project
        // to nothing.
        let doc = mongodb::bson::to_document(&one_lsdr9_row(&[])[0]).expect("serializes");
        for key in [
            "_id",
            "ra",
            "dec",
            "objtype",
            "ebv",
            "z_spec",
            "z_phot_mean",
            "z_phot_median",
            "shape_r",
            "shape_e1",
            "shape_e2",
            "sersic",
            "flux_r",
            "flux_ivar_r",
            "fracflux_r",
            "nobs_r",
        ] {
            assert!(doc.contains_key(key), "{key} is missing from the document");
        }
        // `type` is the sweep's name for it, and would read as a BSON type.
        assert!(!doc.contains_key("type"));
        // DR9 predates the i-band, so this is absent rather than null.
        assert!(!doc.contains_key("flux_i"));
        assert_eq!(doc.get_str("objtype").ok(), Some("SER"));
        assert_eq!(doc.get_i64("_id").ok(), Some(legacy_survey_id(9011, 7, 3)));
    }

    #[test]
    fn desi_omits_a_quality_figure_the_pipeline_did_not_report() {
        // Not `NaN`: MongoDB sorts NaN below every number, so a cut like
        // `{zerr: {$lt: 0.001}}` -- and `zerr` is projected by all three
        // shipped crossmatch configs -- would match rows whose redshift error
        // was never measured.
        let row = DesiDr1 {
            targetid: 1,
            ra: 10.0,
            dec: 20.0,
            survey: "main".into(),
            program: "dark".into(),
            z: 0.5,
            zerr: None,
            zwarn: 0,
            chi2: None,
            deltachi2: None,
            spectype: "GALAXY".into(),
            subtype: None,
            zcat_nspec: 1,
        };
        let doc = mongodb::bson::to_document(&row).expect("serializes");
        for absent in ["zerr", "chi2", "deltachi2"] {
            assert!(!doc.contains_key(absent), "{absent} was stored");
        }
        assert_eq!(doc.get_f64("z").expect("z is stored"), 0.5);
    }

    #[test]
    fn lsdr9_omits_a_measurement_the_survey_does_not_have() {
        // boompy turns the photo-z sweeps' -99 into a null. Storing it as a key
        // with no value would be read as a redshift by anything that projects
        // the field and checks only for its presence.
        let doc = mongodb::bson::to_document(&one_lsdr9_row(&["z_spec", "survey"])[0])
            .expect("serializes");
        assert!(!doc.contains_key("z_spec"));
        assert!(!doc.contains_key("survey"));
        assert!(doc.contains_key("z_phot_mean"));
    }

    #[test]
    fn lsdr9_skips_a_row_that_cannot_be_identified_or_placed() {
        // No id means a resumed chunk inserts the row again instead of
        // overwriting it; no position means nothing can crossmatch against it.
        for absent in [
            vec!["objid"],
            vec!["brickid"],
            vec!["release"],
            vec!["ra"],
            vec!["dec"],
            vec!["type"],
        ] {
            assert!(
                one_lsdr9_row(&absent).is_empty(),
                "a row with no {absent:?} was kept"
            );
        }
    }

    fn one_row(ints: &[&str], floats: &[&str], strings: &[&str]) -> ::arrow::array::RecordBatch {
        use ::arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
        use ::arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;

        let mut fields = Vec::new();
        let mut columns: Vec<ArrayRef> = Vec::new();
        for name in ints {
            fields.push(Field::new(*name, DataType::Int64, true));
            columns.push(Arc::new(Int64Array::from(vec![1])));
        }
        for name in floats {
            fields.push(Field::new(*name, DataType::Float64, true));
            columns.push(Arc::new(Float64Array::from(vec![1.0])));
        }
        for name in strings {
            fields.push(Field::new(*name, DataType::Utf8, true));
            columns.push(Arc::new(StringArray::from(vec!["x"])));
        }
        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("valid batch")
    }

    #[test]
    fn documents_have_every_key_their_crossmatch_projects() {
        use crate::catalogs::arrow::FromRecordBatch;
        use mongodb::bson::Document;

        fn first<T: FromRecordBatch + serde::Serialize>(
            batch: ::arrow::array::RecordBatch,
        ) -> Document {
            let rows = T::from_batch(&batch).expect("every column is present");
            mongodb::bson::to_document(&rows[0]).expect("serializes")
        }

        let documents = [
            (
                "eRASS1_Main",
                first::<Erass1>(one_row(
                    &[
                        "UID",
                        "FLAG_SP_SNR",
                        "FLAG_SP_BPS",
                        "FLAG_SP_SCL",
                        "FLAG_SP_LGA",
                        "FLAG_SP_GC_CONS",
                        "FLAG_OPT",
                    ],
                    &[
                        "RA",
                        "DEC",
                        "POS_ERR",
                        "MJD_MIN",
                        "MJD_MAX",
                        "EXT",
                        "EXT_LIKE",
                        "DET_LIKE_0",
                        "ML_RATE_1",
                        "ML_RATE_ERR_1",
                        "ML_FLUX_1",
                        "ML_FLUX_ERR_1",
                        "ML_RATE_P1",
                        "ML_RATE_ERR_P1",
                        "ML_RATE_P2",
                        "ML_RATE_ERR_P2",
                        "ML_RATE_P3",
                        "ML_RATE_ERR_P3",
                    ],
                    &["IAUNAME"],
                )),
            ),
            (
                "5XMM_DR15",
                first::<FiveXmm>(one_row(
                    &["SRCID", "N_OBS", "SUM_FLAG", "VAR_FLAG"],
                    &[
                        "RA",
                        "DEC",
                        "RADEC_ERR",
                        "MJD_FIRST",
                        "MJD_LAST",
                        "EP_FLUX",
                        "EP_FLUX_ERR",
                        "EP_DET_ML",
                        "EP_HR1",
                        "EP_HR2",
                        "EP_HR3",
                        "EP_HR4",
                        "EXTENT",
                        "EXTENT_ML",
                        "FVAR",
                        "VAR_PROB",
                        "FRATIO",
                        "CLASSX_PROB_AGN",
                        "CLASSX_PROB_STAR",
                        "CLASSX_PROB_GAL_XRB",
                        "CLASSX_PROB_GAL_CV",
                    ],
                    &["IAUNAME", "CLASSX_CLASS"],
                )),
            ),
            (
                "2SXPS",
                first::<TwoSxps>(one_row(
                    &[
                        "2SXPS_ID",
                        "AstromType",
                        "DetFlag",
                        "FieldFlag",
                        "NumObs",
                        "NumDetObs",
                    ],
                    &[
                        "RA",
                        "Decl",
                        "Err90",
                        "Rate_band0",
                        "Rate_band0_pos",
                        "Rate_band0_neg",
                        "PeakRate_band0",
                        "HR1",
                        "HR2",
                        "PvarPchiSnapshot_band0",
                        "PvarPchiObsID_band0",
                        "PowFlux",
                        "PowFlux_pos",
                        "PowFlux_neg",
                    ],
                    &["IAUName", "FirstDetDate", "LastDetDate"],
                )),
            ),
            (
                "4FGL_DR4",
                first::<FourFgl>(one_row(
                    &["DataRelease", "Flags"],
                    &[
                        "RAJ2000",
                        "DEJ2000",
                        "Conf_95_SemiMajor",
                        "Conf_95_SemiMinor",
                        "Conf_95_PosAng",
                        "Signif_Avg",
                        "Flux1000",
                        "Unc_Flux1000",
                        "Energy_Flux100",
                        "Unc_Energy_Flux100",
                        "PL_Index",
                        "Variability_Index",
                        "Frac_Variability",
                        "ASSOC_PROB_BAY",
                        "ASSOC_PROB_LR",
                        "RA_Counterpart",
                        "DEC_Counterpart",
                    ],
                    &[
                        "Source_Name",
                        "SpectrumType",
                        "CLASS1",
                        "CLASS2",
                        "ASSOC1",
                        "ASSOC2",
                    ],
                )),
            ),
            (
                "Euclid_DR1_SPE",
                first::<EuclidSpe>(one_row(
                    &["object_id"],
                    &[
                        "ra",
                        "dec",
                        "spe_star_prob",
                        "spe_gal_prob",
                        "spe_qso_prob",
                        "spe_z",
                        "spe_z_err",
                        "spe_z_prob",
                        "spe_z_rel",
                    ],
                    &["survey", "spe_class", "spe_subclass"],
                )),
            ),
            (
                "Euclid_DR1_PHZ",
                first::<EuclidPhz>(one_row(
                    &["object_id", "phz_classification", "phz_flags"],
                    &[
                        "ra",
                        "dec",
                        "phz_median",
                        "phz_70_int_1",
                        "phz_70_int_2",
                        "phz_90_int_1",
                        "phz_90_int_2",
                        "phz_mode_1",
                        "phz_mode_1_area",
                        "phz_mode_2",
                        "phz_mode_2_area",
                        "phz_weight",
                        "best_chi2",
                        "flux_vis_unif",
                        "flux_y_unif",
                        "flux_j_unif",
                        "flux_h_unif",
                        "r_half_arcsec",
                        "mag_vis",
                    ],
                    &["survey"],
                )),
            ),
            (
                "COSMOS2020_Classic",
                first::<Cosmos2020>(one_row(
                    &["id"],
                    &[
                        "ra",
                        "dec",
                        "lp_zpdf",
                        "lp_zpdf_l68",
                        "lp_zpdf_u68",
                        "lp_mass_med",
                        "lp_sfr_med",
                        "hsc_i_mag_auto",
                        "uvista_ks_mag_auto",
                        "r_half_arcsec",
                    ],
                    &[],
                )),
            ),
            (
                "COSMOS_Web_DR1",
                first::<CosmosWeb>(one_row(
                    &["id"],
                    &[
                        "ra",
                        "dec",
                        "zfinal",
                        "zpdf_med",
                        "zpdf_l68",
                        "zpdf_u68",
                        "mass_med",
                        "sfr_med",
                        "mag_model_f277w",
                        "mag_model_f444w",
                        "radius_sersic_arcsec",
                        "axratio_sersic",
                        "r_half_arcsec",
                    ],
                    &[],
                )),
            ),
            (
                "Euclid_DR1_Lenses",
                first::<EuclidLens>(one_row(
                    &["MER_object_id", "large_system_warning"],
                    &["RA_obj", "DEC_obj", "Expert_Score", "desi_deflector_specz"],
                    &[
                        "Unique_Identifier",
                        "euclj_name",
                        "Expert_Grade",
                        "earliest_publication",
                    ],
                )),
            ),
            (
                "Roman_Lenses",
                first::<RomanLens>(one_row(
                    &["n_probable", "n_possible", "n_no"],
                    &["ra", "dec"],
                    &["name", "grade", "prior_publication"],
                )),
            ),
            (
                "Gaia_DR4_Lenses",
                first::<GaiaLens>(one_row(
                    &["source_id_1", "source_id_2"],
                    &["ra", "dec", "plens", "time_delay", "time_delay_err"],
                    &["name"],
                )),
            ),
        ];

        let config =
            crate::catalogs::config_from(concat!(env!("CARGO_MANIFEST_DIR"), "/config.yaml"));
        for (collection, doc) in &documents {
            let entries: Vec<_> = config
                .crossmatch
                .values()
                .flatten()
                .filter(|entry| entry.catalog == *collection)
                .collect();
            assert!(
                !entries.is_empty(),
                "config.yaml does not crossmatch {collection}"
            );
            for entry in entries {
                for key in entry.projection.keys() {
                    assert!(
                        doc.contains_key(key),
                        "{collection} projects {key}, which its documents do not have"
                    );
                }
            }
        }
    }

    #[test]
    fn every_record_type_serializes_an_id() {
        let source = include_str!("types.rs");
        let mut structs = Vec::new();
        let mut current: Option<(&str, bool)> = None;
        for line in source.lines() {
            if let Some(rest) = line.strip_prefix("pub struct ") {
                let name = rest.trim_end_matches(" {").trim_end_matches(';');
                current = Some((name, false));
                continue;
            }
            if let Some((name, found)) = current {
                if line.contains(r#""_id""#) {
                    current = Some((name, true));
                } else if line == "}" {
                    structs.push((name, found));
                    current = None;
                }
            }
        }

        assert!(
            structs.len() >= 11,
            "expected a record type per catalog, found {}",
            structs.len()
        );
        let missing: Vec<&str> = structs
            .iter()
            .filter(|(_, found)| !found)
            .map(|(name, _)| *name)
            .collect();
        assert!(
            missing.is_empty(),
            "these record types do not serialize an _id, so a resumed ingest \
             would duplicate every row: {missing:?}"
        );
    }

    #[test]
    fn desi_cigale_reads_the_column_types_the_fits_conversion_writes() {
        use ::arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch, StringArray};
        use ::arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;

        use crate::catalogs::arrow::FromRecordBatch;

        let mut fields = vec![
            Field::new("TARGETID", DataType::Int64, false),
            Field::new("SPECTYPE", DataType::Utf8, false),
            Field::new("FLAGOPTICAL", DataType::Int64, false),
            Field::new("FLAGINFRARED", DataType::Int64, false),
        ];
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![39627357526427438, 39627397439430768])),
            Arc::new(StringArray::from(vec!["GALAXY ", "QSO"])),
            Arc::new(Int64Array::from(vec![3, 3])),
            Arc::new(Int64Array::from(vec![4, 2])),
        ];
        let doubles = [
            ("RA", 51.21),
            ("DEC", -18.07),
            ("Z", 0.7565),
            ("CHI2", 2.26),
            ("LOGM", 10.79),
            ("LOGM_ERR", 0.28),
            ("LOGSFR", 1.82),
            ("LOGSFR_ERR", 2.09),
            ("AGNFRAC", 0.18),
            ("UV", 0.36),
            ("VJ", 1.11),
            ("FLAG_MASSPDF", 1.08),
            ("FLAG_SFRPDF", 2.63),
        ];
        for (name, value) in doubles {
            fields.push(Field::new(name, DataType::Float64, true));
            // FITS has no null, so a value the fit did not produce arrives as NaN.
            let second = if name == "LOGM" || name == "AGNFRAC" {
                f64::NAN
            } else {
                value
            };
            columns.push(Arc::new(Float64Array::from(vec![value, second])));
        }
        let batch =
            RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("valid batch");

        let rows = DesiDr1Cigale::from_batch(&batch).expect("every column is present");
        assert_eq!(rows.len(), 1, "a row without a mass is not stored");
        let doc = mongodb::bson::to_document(&rows[0]).expect("serializes");
        assert_eq!(doc.get_i64("_id").unwrap(), 39627357526427438);
        assert_eq!(doc.get_str("spectype").unwrap(), "GALAXY");
        assert_eq!(doc.get_f64("logm").unwrap(), 10.79);
        assert_eq!(doc.get_f64("logsfr").unwrap(), 1.82);
        assert_eq!(doc.get_f64("flag_masspdf").unwrap(), 1.08);
        assert_eq!(doc.get_i64("flaginfrared").unwrap(), 4);
        assert!(!doc.contains_key("targetid") && !doc.contains_key("LOGM"));
    }

    #[test]
    fn regalade_reads_the_column_types_the_fits_conversion_writes() {
        use ::arrow::array::{ArrayRef, Float32Array, Int32Array, Int64Array, RecordBatch};
        use ::arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;

        use crate::catalogs::arrow::FromRecordBatch;

        let mut fields = vec![
            Field::new("row", DataType::Int64, false),
            Field::new("ref_z_in", DataType::Int32, false),
        ];
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![71_480_000, 71_480_001])),
            Arc::new(Int32Array::from(vec![4, 15])),
        ];
        for name in ["gal_ra", "gal_dec", "D", "z", "R1", "logM"] {
            fields.push(Field::new(name, DataType::Float32, true));
            // FITS has no null, so a missing stellar mass arrives as NaN.
            let missing = if name == "logM" { f32::NAN } else { 2.5 };
            columns.push(Arc::new(Float32Array::from(vec![missing, 2.5])));
        }
        let batch =
            RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("valid batch");

        let rows = Regalade::from_batch(&batch).expect("every column is present");
        assert_eq!(rows.len(), 2, "both rows of a duplicate are kept");
        let doc = mongodb::bson::to_document(&rows[0]).expect("serializes");
        assert_eq!(doc.get_i64("_id").unwrap(), 71_480_000);
        assert_eq!(doc.get_f64("ra").unwrap(), 2.5);
        assert_eq!(doc.get_f64("D").unwrap(), 2.5);
        assert_eq!(doc.get_f64("R1").unwrap(), 2.5);
        assert_eq!(doc.get_i64("ref_z_in").unwrap(), 4);
        assert!(!doc.contains_key("logM"));
        assert!(!doc.contains_key("row") && !doc.contains_key("gal_ra"));
    }

    #[test]
    fn gaia_dr4_reads_esa_types_and_drops_an_unavailable_variability_flag() {
        use crate::catalogs::arrow::FromRecordBatch;
        use ::arrow::array::{
            ArrayRef, Float32Array, Float64Array, Int32Array, Int64Array, RecordBatch, StringArray,
        };
        use ::arrow::datatypes::{DataType, Field, Schema};
        use mongodb::bson::Bson;
        use std::sync::Arc;

        const DOUBLES: [&str; 5] = ["ra", "dec", "parallax", "pmra", "pmdec"];
        const COUNTS: [&str; 3] = ["phot_g_n_obs", "phot_bp_n_obs", "phot_rp_n_obs"];
        const FLOATS: [&str; 15] = [
            "ra_error",
            "dec_error",
            "parallax_error",
            "pm",
            "pmra_error",
            "pmdec_error",
            "phot_g_mean_mag",
            "phot_bp_mean_mag",
            "phot_rp_mean_mag",
            "ruwe",
            "bp_rp",
            "classprob_dsc_combmod_quasar",
            "classprob_dsc_combmod_galaxy",
            "classprob_dsc_combmod_star",
            // Published, not stored.
            "phot_variable_score",
        ];

        let mut fields = vec![
            Field::new("source_id", DataType::Int64, false),
            Field::new("phot_variable_flag", DataType::Utf8, true),
        ];
        let mut columns: Vec<ArrayRef> = vec![
            Arc::new(Int64Array::from(vec![4295806720, 38655544960])),
            Arc::new(StringArray::from(vec!["VARIABLE", "NOT_AVAILABLE"])),
        ];
        for name in DOUBLES {
            fields.push(Field::new(name, DataType::Float64, true));
            columns.push(Arc::new(Float64Array::from(vec![Some(45.0), Some(45.0)])));
        }
        for name in COUNTS {
            fields.push(Field::new(name, DataType::Int32, true));
            columns.push(Arc::new(Int32Array::from(vec![Some(538), None])));
        }
        for name in FLOATS {
            fields.push(Field::new(name, DataType::Float32, true));
            columns.push(Arc::new(Float32Array::from(vec![Some(0.5), None])));
        }
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("valid");
        let rows = GaiaDr4::from_batch(&batch).expect("every column is present");

        let doc = mongodb::bson::to_document(&rows[0]).expect("serializes");
        assert_eq!(doc.get("_id"), Some(&Bson::Int64(4295806720)));
        assert_eq!(doc.get("phot_g_n_obs"), Some(&Bson::Int32(538)));
        assert_eq!(
            doc.get("phot_variable_flag"),
            Some(&Bson::String("VARIABLE".into()))
        );
        assert_eq!(
            doc.get("classprob_dsc_combmod_star"),
            Some(&Bson::Double(0.5))
        );
        assert!(!doc.contains_key("phot_variable_score"));

        let doc = mongodb::bson::to_document(&rows[1]).expect("serializes");
        for absent in ["phot_variable_flag", "parallax_error", "phot_g_n_obs"] {
            assert!(!doc.contains_key(absent), "{absent} should be left out");
        }
    }

    const SCOPE_CLASSES: &[&str] = &[
        "agn", "bis", "blend", "blher", "blyr", "bogus", "bright", "ceph", "ceph2", "cv", "dip",
        "dp", "dscu", "e", "ea", "eb", "el", "emsms", "ew", "ext", "fla", "hp", "i", "longt",
        "lpv", "mir", "mp", "osarg", "pnp", "puls", "rrab", "rrblz", "rrc", "rrd", "rrlyr",
        "rscvn", "saw", "sin", "srv", "vnv", "wp", "wuma", "wvir", "yso",
    ];

    fn scope_batch(int_meta: bool, null_cols: &[&str]) -> ::arrow::array::RecordBatch {
        use ::arrow::array::{ArrayRef, Float64Array, Int64Array, RecordBatch};
        use ::arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;

        let mut fields = Vec::with_capacity(99);
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(99);

        for (name, val) in [
            ("_id", 10245001000003_i64),
            ("Gaia_EDR3___id", 5023215495374808192_i64),
            ("AllWISE___id", 260030301351059008_i64),
            ("PS1_DR1___id", 0_i64),
        ] {
            let v = (!null_cols.contains(&name)).then_some(val);
            fields.push(Field::new(name, DataType::Int64, true));
            columns.push(Arc::new(Int64Array::from(vec![v])));
        }

        for (name, val) in [
            ("ra", 25.5850811),
            ("dec", -29.602603),
            ("period", 0.04339247),
        ] {
            let v = (!null_cols.contains(&name)).then_some(val);
            fields.push(Field::new(name, DataType::Float64, true));
            columns.push(Arc::new(Float64Array::from(vec![v])));
        }

        for (name, val) in [("field", 245_i64), ("ccd", 10), ("quad", 1), ("filter", 2)] {
            if int_meta {
                let v = (!null_cols.contains(&name)).then_some(val);
                fields.push(Field::new(name, DataType::Int64, true));
                columns.push(Arc::new(Int64Array::from(vec![v])));
            } else {
                let v = (!null_cols.contains(&name)).then_some(val as f64);
                fields.push(Field::new(name, DataType::Float64, true));
                columns.push(Arc::new(Float64Array::from(vec![v])));
            }
        }

        for suffix in ["dnn", "xgb"] {
            for class in SCOPE_CLASSES {
                let name = format!("{class}_{suffix}");
                let val = if name == "vnv_dnn" {
                    0.93
                } else if name == "vnv_xgb" {
                    0.87
                } else {
                    0.0
                };
                let v = (!null_cols.contains(&name.as_str())).then_some(val);
                fields.push(Field::new(name, DataType::Float64, true));
                columns.push(Arc::new(Float64Array::from(vec![v])));
            }
        }

        RecordBatch::try_new(Arc::new(Schema::new(fields)), columns).expect("valid batch")
    }

    #[test]
    fn scope_serializes_the_published_fields_and_drops_zero_ids() {
        use crate::catalogs::arrow::FromRecordBatch;

        for int_meta in [false, true] {
            let rows = Scope::from_batch(&scope_batch(int_meta, &[])).expect("parses");
            assert_eq!(rows.len(), 1);
            let doc = mongodb::bson::to_document(&rows[0]).expect("serializes");
            assert_eq!(doc.len(), 98);
            assert_eq!(doc.get_i64("_id").ok(), Some(10245001000003));
            assert_eq!(
                doc.get_i64("Gaia_EDR3___id").ok(),
                Some(5023215495374808192)
            );
            assert!(!doc.contains_key("PS1_DR1___id"));
            assert_eq!(doc.get_i32("field").ok(), Some(245));
            assert_eq!(doc.get_i32("filter").ok(), Some(2));
            assert_eq!(doc.get_f64("vnv_dnn").ok(), Some(0.93));
            assert_eq!(doc.get_f64("vnv_xgb").ok(), Some(0.87));
            assert_eq!(doc.get_f64("agn_dnn").ok(), Some(0.0));
            assert_eq!(doc.get_f64("yso_xgb").ok(), Some(0.0));
        }
    }

    #[test]
    fn scope_skips_rows_without_id_or_position_and_omits_null_scores() {
        use crate::catalogs::arrow::FromRecordBatch;

        for required in ["_id", "ra", "dec"] {
            let rows = Scope::from_batch(&scope_batch(false, &[required])).expect("parses");
            assert!(rows.is_empty(), "row without {required} should be skipped");
        }

        let rows = Scope::from_batch(&scope_batch(false, &["period", "field", "vnv_xgb"]))
            .expect("parses");
        let doc = mongodb::bson::to_document(&rows[0]).expect("serializes");
        assert!(!doc.contains_key("period"));
        assert!(!doc.contains_key("field"));
        assert!(!doc.contains_key("vnv_xgb"));
        assert_eq!(doc.get_f64("vnv_dnn").ok(), Some(0.93));
    }

    #[test]
    fn gaia_dr4_xp_params_reads_boompy_types_and_omits_sentinels() {
        use crate::catalogs::arrow::FromRecordBatch;
        use ::arrow::array::{
            ArrayRef, BooleanArray, Float32Array, Float64Array, Int32Array, Int64Array,
            RecordBatch, StringArray,
        };
        use ::arrow::datatypes::{DataType, Field, Schema};
        use std::sync::Arc;

        let f32_col = |name: &str, vals: Vec<Option<f32>>| -> (Field, ArrayRef) {
            (
                Field::new(name, DataType::Float32, true),
                Arc::new(Float32Array::from(vals)),
            )
        };
        let i32_col = |name: &str, vals: Vec<Option<i32>>| -> (Field, ArrayRef) {
            (
                Field::new(name, DataType::Int32, true),
                Arc::new(Int32Array::from(vals)),
            )
        };
        let bool_col = |name: &str, vals: Vec<Option<bool>>| -> (Field, ArrayRef) {
            (
                Field::new(name, DataType::Boolean, true),
                Arc::new(BooleanArray::from(vals)),
            )
        };

        let cols: Vec<(Field, ArrayRef)> = vec![
            (
                Field::new("source_id", DataType::Int64, true),
                Arc::new(Int64Array::from(vec![
                    Some(4295806720),
                    Some(34361129088),
                    None,
                ])),
            ),
            (
                Field::new("dr3_source_id", DataType::Int64, true),
                Arc::new(Int64Array::from(vec![Some(4295806720), Some(-1), Some(-1)])),
            ),
            (
                Field::new("ra", DataType::Float64, true),
                Arc::new(Float64Array::from(vec![
                    Some(44.996),
                    Some(45.004),
                    Some(10.0),
                ])),
            ),
            (
                Field::new("dec", DataType::Float64, true),
                Arc::new(Float64Array::from(vec![
                    Some(0.005),
                    Some(0.021),
                    Some(0.0),
                ])),
            ),
            f32_col(
                "phot_g_mean_mag",
                vec![Some(14.125), Some(17.5), Some(15.0)],
            ),
            f32_col("teff", vec![Some(4724.6875), Some(14200.0), Some(5000.0)]),
            f32_col("logg", vec![Some(4.5), Some(7.9), Some(4.0)]),
            f32_col("mh", vec![Some(-0.25), Some(f32::NAN), Some(0.0)]),
            f32_col("teff_sigma", vec![Some(45.375), Some(f32::NAN), Some(50.0)]),
            f32_col("logg_sigma", vec![Some(0.0625), Some(f32::NAN), Some(0.1)]),
            f32_col("mh_sigma", vec![Some(0.0625), Some(f32::NAN), Some(0.1)]),
            f32_col("teff_std", vec![Some(7.875), Some(120.0), Some(10.0)]),
            f32_col("logg_std", vec![Some(0.003), Some(0.08), Some(0.01)]),
            f32_col("mh_cool_std", vec![Some(0.007), Some(0.1), Some(0.01)]),
            f32_col(
                "teff_ob",
                vec![Some(f32::NAN), Some(f32::NAN), Some(f32::NAN)],
            ),
            f32_col(
                "logg_ob",
                vec![Some(f32::NAN), Some(f32::NAN), Some(f32::NAN)],
            ),
            f32_col(
                "av_ob",
                vec![Some(f32::NAN), Some(f32::NAN), Some(f32::NAN)],
            ),
            f32_col(
                "rv_ob",
                vec![Some(f32::NAN), Some(f32::NAN), Some(f32::NAN)],
            ),
            f32_col("s2_teff", vec![Some(4749.375), Some(10000.0), Some(5000.0)]),
            f32_col("s2_teff_sigma", vec![Some(38.125), Some(200.0), Some(50.0)]),
            i32_col("s2_teff_tier", vec![Some(1), Some(3), Some(1)]),
            f32_col("s2_logg", vec![Some(4.5), Some(5.0), Some(4.0)]),
            f32_col("s2_logg_sigma", vec![Some(0.0625), Some(0.2), Some(0.1)]),
            i32_col("s2_logg_tier", vec![Some(1), Some(3), Some(1)]),
            f32_col("s2_mh", vec![Some(-0.25), Some(-0.5), Some(0.0)]),
            f32_col("s2_mh_sigma", vec![Some(0.0625), Some(0.2), Some(0.1)]),
            i32_col("s2_mh_tier", vec![Some(1), Some(3), Some(1)]),
            f32_col("s2_alpha_m", vec![Some(0.025), Some(0.0), Some(0.0)]),
            f32_col("s2_alpha_m_sigma", vec![Some(0.025), Some(0.1), Some(0.05)]),
            i32_col("s2_alpha_m_tier", vec![Some(1), Some(3), Some(1)]),
            f32_col("s2_c_m", vec![Some(-0.1), Some(0.0), Some(0.0)]),
            f32_col("s2_c_m_sigma", vec![Some(0.05), Some(0.1), Some(0.05)]),
            i32_col("s2_c_m_tier", vec![Some(1), Some(3), Some(1)]),
            f32_col("s2_n_m", vec![Some(0.04), Some(0.0), Some(0.0)]),
            f32_col("s2_n_m_sigma", vec![Some(0.06), Some(0.1), Some(0.05)]),
            i32_col("s2_n_m_tier", vec![Some(3), Some(3), Some(3)]),
            bool_col("hot_branch", vec![Some(false), Some(true), Some(false)]),
            bool_col("wise_used", vec![Some(true), Some(false), Some(true)]),
            bool_col("tmass_used", vec![Some(true), Some(false), Some(true)]),
            f32_col("ebv_sfd", vec![Some(0.09), Some(0.05), Some(0.02)]),
            f32_col("ebvm2_d0", vec![Some(0.07), Some(0.04), Some(0.01)]),
            bool_col("c_star_clean", vec![Some(true), Some(true), Some(true)]),
            bool_col(
                "cool_dwarf_flag",
                vec![Some(false), Some(false), Some(false)],
            ),
            f32_col("p_wd", vec![Some(0.0), Some(0.98), Some(0.0)]),
            (
                Field::new("wd_class", DataType::Utf8, true),
                Arc::new(StringArray::from(vec![
                    Some("NOT_WD"),
                    Some("DA"),
                    Some("NOT_WD"),
                ])),
            ),
            f32_col("p_qso", vec![Some(0.0), Some(0.0), Some(0.0)]),
            bool_col("qso", vec![Some(false), Some(false), Some(false)]),
            f32_col("p_yso", vec![Some(0.0), Some(0.0), Some(0.0)]),
            bool_col("yso_flag", vec![Some(false), Some(false), Some(false)]),
            (
                Field::new("vclass", DataType::Utf8, true),
                Arc::new(StringArray::from(vec![Some("SOLARLIKE"), None, None])),
            ),
        ];

        let (fields, arrays): (Vec<_>, Vec<_>) = cols.into_iter().unzip();
        let batch = RecordBatch::try_new(Arc::new(Schema::new(fields)), arrays).expect("valid");
        let rows = GaiaDr4XpParams::from_batch(&batch).expect("parses");
        assert_eq!(rows.len(), 2, "row with null source_id is skipped");

        let cool = mongodb::bson::to_document(&rows[0]).expect("serializes");
        assert_eq!(cool.get_i64("_id").ok(), Some(4295806720));
        assert_eq!(cool.get_i64("dr3_source_id").ok(), Some(4295806720));
        assert_eq!(cool.get_f64("teff").ok(), Some(4724.6875));
        assert_eq!(cool.get_i32("s2_mh_tier").ok(), Some(1));
        assert_eq!(cool.get_str("vclass").ok(), Some("SOLARLIKE"));
        assert!(!cool.contains_key("wd_class"));
        assert!(!cool.contains_key("teff_ob"));

        let wd = mongodb::bson::to_document(&rows[1]).expect("serializes");
        assert_eq!(wd.get_i64("_id").ok(), Some(34361129088));
        assert!(!wd.contains_key("dr3_source_id"));
        assert!(!wd.contains_key("mh"));
        assert!(!wd.contains_key("teff_sigma"));
        assert_eq!(wd.get_str("wd_class").ok(), Some("DA"));
        assert!(!wd.contains_key("vclass"));
    }
}
