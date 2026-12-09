//! Photometry tables, one row per point. Column names are the serde names of
//! the point types. The fields BOOM derives at ingest (fluxes, SNRs, band) are
//! `ALIAS` columns, computed on read rather than stored; writers send only the
//! stored fields, and `SELECT *` returns the computed ones with
//! `asterisk_include_alias_columns = 1`.
//!
//! `f32` fields are `Float32`, exact as long as rows are written with
//! [`super::photometry::write_row`].

use super::client::{ClickhouseClient, ClickhouseError};

/// Compression of every stored column. ZSTD(19) makes the tables ~12% smaller
/// for ~30 times the CPU on insert and merge.
const ZSTD: &str = "ZSTD(3)";

/// How a column is kept.
#[derive(Clone, Copy)]
pub enum Storage {
    Zstd,
    /// For values that grow along an object's light curve.
    DeltaZstd,
    /// Not stored: this expression, evaluated on read.
    Computed(&'static str),
}

pub struct Column {
    pub name: &'static str,
    pub ty: &'static str,
    pub storage: Storage,
}

const fn zstd(name: &'static str, ty: &'static str) -> Column {
    Column {
        name,
        ty,
        storage: Storage::Zstd,
    }
}

const fn delta(name: &'static str, ty: &'static str) -> Column {
    Column {
        name,
        ty,
        storage: Storage::DeltaZstd,
    }
}

const fn computed(name: &'static str, ty: &'static str, expr: &'static str) -> Column {
    Column {
        name,
        ty,
        storage: Storage::Computed(expr),
    }
}

/// A table of one survey's time series, deduplicated on `(objectId, jd)`.
pub struct Table {
    pub name: &'static str,
    /// The columns after `objectId`; must include `jd`.
    pub columns: &'static [Column],
}

impl Table {
    /// Rows sharing `(objectId, jd)` collapse to the highest `_version` at
    /// merge time; reads drop the repeats before that.
    ///
    /// A read costs each object a granule of every column it reads in every
    /// part, so granules are 1024 rows rather than 8192, with compression blocks
    /// small enough to decompress one at a time. That reads 4 times fewer rows
    /// for about 12% more disk.
    fn create_sql(&self, client: &ClickhouseClient) -> String {
        let columns: Vec<String> = self
            .columns
            .iter()
            .map(|c| match c.storage {
                Storage::Zstd => format!("`{}` {} CODEC({ZSTD})", c.name, c.ty),
                Storage::DeltaZstd => format!("`{}` {} CODEC(Delta, {ZSTD})", c.name, c.ty),
                Storage::Computed(expr) => format!("`{}` {} ALIAS {expr}", c.name, c.ty),
            })
            .collect();
        format!(
            "CREATE TABLE IF NOT EXISTS {} (\
                `objectId` String CODEC({ZSTD}), {}, \
                `_version` UInt64 CODEC(Delta, {ZSTD}), \
                `inserted_at` DateTime64(3) DEFAULT now64(3) CODEC(Delta, {ZSTD})\
            ) ENGINE = ReplacingMergeTree(_version) \
            ORDER BY (`objectId`, `jd`) \
            SETTINGS index_granularity = 1024, min_compress_block_size = 8192",
            client.qualified(self.name),
            columns.join(", "),
        )
    }

    /// Whether `name` is a column ClickHouse computes, which inserts must leave out.
    pub fn is_computed(&self, name: &str) -> bool {
        self.columns
            .iter()
            .any(|c| c.name == name && matches!(c.storage, Storage::Computed(_)))
    }
}

pub async fn ensure_tables(
    client: &ClickhouseClient,
    tables: &[Table],
) -> Result<(), ClickhouseError> {
    client
        .execute(&format!(
            "CREATE DATABASE IF NOT EXISTS `{}`",
            client.database()
        ))
        .await?;
    for table in tables {
        client.execute(&table.create_sql(client)).await?;
    }
    Ok(())
}

// The expressions below repeat `ZtfPrvCandidate::try_from` and
// `ZtfForcedPhot::try_from` in SQL. 31.399999618530273 is `ZTF_ZP` and
// 1.0857361555099487 is 2.5 / ln 10, both as the f32 they are in Rust, so
// results agree with ingest to within f32 rounding. A point is a detection
// when magpsf, sigmapsf and isdiffpos are all set, and a forced point when
// |flux| / err exceeds `SNT` (3).

const BAND: &str = "transform(fid, [1, 2, 3], ['g', 'r', 'i'], '')";

/// `ZtfPrvCandidate`, for both detections and non-detections.
const ZTF_PRV_CANDIDATE_COLUMNS: &[Column] = &[
    zstd("jd", "Float64"),
    zstd("fid", "Int32"),
    delta("pid", "Int64"),
    zstd("diffmaglim", "Nullable(Float32)"),
    zstd("programpi", "LowCardinality(Nullable(String))"),
    zstd("programid", "Int32"),
    delta("candid", "Nullable(Int64)"),
    zstd("isdiffpos", "Nullable(Bool)"),
    zstd("nid", "Nullable(Int32)"),
    zstd("rcid", "Nullable(Int32)"),
    zstd("field", "Nullable(Int32)"),
    delta("ra", "Nullable(Float64)"),
    delta("dec", "Nullable(Float64)"),
    zstd("magpsf", "Nullable(Float32)"),
    zstd("sigmapsf", "Nullable(Float32)"),
    zstd("chipsf", "Nullable(Float32)"),
    zstd("magap", "Nullable(Float32)"),
    zstd("sigmagap", "Nullable(Float32)"),
    zstd("distnr", "Nullable(Float32)"),
    zstd("magnr", "Nullable(Float32)"),
    zstd("sigmagnr", "Nullable(Float32)"),
    zstd("chinr", "Nullable(Float32)"),
    zstd("sharpnr", "Nullable(Float32)"),
    zstd("sky", "Nullable(Float32)"),
    zstd("fwhm", "Nullable(Float32)"),
    zstd("mindtoedge", "Nullable(Float32)"),
    zstd("seeratio", "Nullable(Float32)"),
    zstd("aimage", "Nullable(Float32)"),
    zstd("bimage", "Nullable(Float32)"),
    zstd("elong", "Nullable(Float32)"),
    zstd("nneg", "Nullable(Int32)"),
    zstd("nbad", "Nullable(Int32)"),
    zstd("rb", "Nullable(Float32)"),
    zstd("ssdistnr", "Nullable(Float32)"),
    zstd("ssmagnr", "Nullable(Float32)"),
    zstd("ssnamenr", "Nullable(String)"),
    zstd("ranr", "Nullable(Float64)"),
    zstd("decnr", "Nullable(Float64)"),
    zstd("scorr", "Nullable(Float64)"),
    zstd("magzpsci", "Nullable(Float32)"),
    zstd("drb", "Nullable(Float32)"),
    computed(
        "psfFlux",
        "Nullable(Float32)",
        "if(magpsf IS NOT NULL AND sigmapsf IS NOT NULL AND isdiffpos IS NOT NULL, \
         toFloat32(if(isdiffpos, 1, -1) * exp10(-0.4 * (magpsf - 31.399999618530273))), NULL)",
    ),
    computed(
        "psfFluxErr",
        "Nullable(Float32)",
        "if(magpsf IS NOT NULL AND sigmapsf IS NOT NULL AND isdiffpos IS NOT NULL, \
         toFloat32(sigmapsf / 1.0857361555099487 * exp10(-0.4 * (magpsf - 31.399999618530273))), \
         toFloat32(exp10((diffmaglim - 31.399999618530273) / -2.5) / 5))",
    ),
    computed(
        "snr_psf",
        "Nullable(Float32)",
        "if(magpsf IS NOT NULL AND sigmapsf IS NOT NULL AND isdiffpos IS NOT NULL, \
         toFloat32(1.0857361555099487 / sigmapsf), NULL)",
    ),
    computed(
        "apFlux",
        "Nullable(Float32)",
        "if(magap IS NOT NULL AND sigmagap IS NOT NULL AND isdiffpos IS NOT NULL, \
         toFloat32(if(isdiffpos, 1, -1) * exp10(-0.4 * (magap - 31.399999618530273))), NULL)",
    ),
    computed(
        "apFluxErr",
        "Nullable(Float32)",
        "if(magap IS NOT NULL AND sigmagap IS NOT NULL AND isdiffpos IS NOT NULL, \
         toFloat32(sigmagap / 1.0857361555099487 * exp10(-0.4 * (magap - 31.399999618530273))), NULL)",
    ),
    computed(
        "snr_ap",
        "Nullable(Float32)",
        "if(magap IS NOT NULL AND sigmagap IS NOT NULL AND isdiffpos IS NOT NULL, \
         toFloat32(1.0857361555099487 / sigmagap), NULL)",
    ),
    computed("band", "LowCardinality(String)", BAND),
];

/// `ZtfForcedPhot`.
const ZTF_FP_HIST_COLUMNS: &[Column] = &[
    zstd("jd", "Float64"),
    zstd("field", "Nullable(Int32)"),
    zstd("rcid", "Nullable(Int32)"),
    zstd("fid", "Int32"),
    delta("pid", "Int64"),
    delta("rfid", "Int64"),
    zstd("magzpsci", "Nullable(Float32)"),
    zstd("magzpsciunc", "Nullable(Float32)"),
    zstd("magzpscirms", "Nullable(Float32)"),
    zstd("exptime", "Nullable(Float32)"),
    zstd("diffmaglim", "Nullable(Float32)"),
    zstd("programid", "Int32"),
    zstd("forcediffimflux", "Nullable(Float32)"),
    zstd("forcediffimfluxunc", "Nullable(Float32)"),
    zstd("procstatus", "LowCardinality(Nullable(String))"),
    zstd("distnr", "Nullable(Float32)"),
    zstd("magnr", "Nullable(Float32)"),
    zstd("sigmagnr", "Nullable(Float32)"),
    zstd("chinr", "Nullable(Float32)"),
    zstd("sharpnr", "Nullable(Float32)"),
    computed(
        "magpsf",
        "Nullable(Float32)",
        "if(abs(forcediffimflux) / forcediffimfluxunc > 3, \
         toFloat32(-2.5 * log10(abs(forcediffimflux)) + magzpsci), NULL)",
    ),
    computed(
        "sigmapsf",
        "Nullable(Float32)",
        "if(abs(forcediffimflux) / forcediffimfluxunc > 3, \
         toFloat32(1.0857361555099487 * forcediffimfluxunc / abs(forcediffimflux)), NULL)",
    ),
    computed(
        "psfFlux",
        "Nullable(Float32)",
        "toFloat32(forcediffimflux * exp10((31.399999618530273 - magzpsci) / 2.5))",
    ),
    computed(
        "psfFluxErr",
        "Nullable(Float32)",
        "toFloat32(forcediffimfluxunc * exp10((31.399999618530273 - magzpsci) / 2.5))",
    ),
    computed(
        "isdiffpos",
        "Nullable(Bool)",
        "if(abs(forcediffimflux) / forcediffimfluxunc > 3, toBool(forcediffimflux > 0), NULL)",
    ),
    computed(
        "snr_psf",
        "Nullable(Float32)",
        "if(abs(forcediffimflux) / forcediffimfluxunc > 3, \
         toFloat32(abs(forcediffimflux) / forcediffimfluxunc), NULL)",
    ),
    computed("band", "LowCardinality(String)", BAND),
];

pub const ZTF_PRV_CANDIDATES: Table = Table {
    name: "ztf_prv_candidates",
    columns: ZTF_PRV_CANDIDATE_COLUMNS,
};

pub const ZTF_PRV_NONDETECTIONS: Table = Table {
    name: "ztf_prv_nondetections",
    columns: ZTF_PRV_CANDIDATE_COLUMNS,
};

pub const ZTF_FP_HISTS: Table = Table {
    name: "ztf_fp_hists",
    columns: ZTF_FP_HIST_COLUMNS,
};

pub static ZTF_TABLES: [Table; 3] = [ZTF_PRV_CANDIDATES, ZTF_PRV_NONDETECTIONS, ZTF_FP_HISTS];
