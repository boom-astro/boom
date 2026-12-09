//! Photometry tables, one row per point. Column names are the serde names of
//! the point types, so a point serializes straight into a row.
//!
//! `f32` fields are stored as `Float64`: ClickHouse 25.8 parses some text
//! inputs to the wrong neighboring `Float32`, while `Float64` round-trips.

use super::client::{ClickhouseClient, ClickhouseError};

/// A table of one survey's time series, deduplicated on `(objectId, jd)`.
pub struct Table {
    pub name: &'static str,
    /// Column definitions after `objectId`; must include `jd`.
    pub columns: &'static str,
}

impl Table {
    /// Rows sharing `(objectId, jd)` collapse to the highest `_version` at
    /// merge time; until then a read keeps the highest itself, with `FINAL` or
    /// as `photometry::objects_points` does.
    fn create_sql(&self, client: &ClickhouseClient) -> String {
        format!(
            "CREATE TABLE IF NOT EXISTS {} (\
                `objectId` String, {}, \
                `_version` UInt64, \
                `inserted_at` DateTime64(3) DEFAULT now64(3)\
            ) ENGINE = ReplacingMergeTree(_version) \
            ORDER BY (`objectId`, `jd`)",
            client.qualified(self.name),
            self.columns,
        )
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

/// `ZtfPrvCandidate`, for both detections and non-detections.
const ZTF_PRV_CANDIDATE_COLUMNS: &str = "\
    `jd` Float64, `fid` Int32, `pid` Int64, `diffmaglim` Nullable(Float64), \
    `programpi` LowCardinality(Nullable(String)), `programid` Int32, \
    `candid` Nullable(Int64), `isdiffpos` Nullable(Bool), `nid` Nullable(Int32), \
    `rcid` Nullable(Int32), `field` Nullable(Int32), \
    `ra` Nullable(Float64), `dec` Nullable(Float64), \
    `magpsf` Nullable(Float64), `sigmapsf` Nullable(Float64), `chipsf` Nullable(Float64), \
    `magap` Nullable(Float64), `sigmagap` Nullable(Float64), \
    `distnr` Nullable(Float64), `magnr` Nullable(Float64), `sigmagnr` Nullable(Float64), \
    `chinr` Nullable(Float64), `sharpnr` Nullable(Float64), `sky` Nullable(Float64), \
    `fwhm` Nullable(Float64), `mindtoedge` Nullable(Float64), `seeratio` Nullable(Float64), \
    `aimage` Nullable(Float64), `bimage` Nullable(Float64), `elong` Nullable(Float64), \
    `nneg` Nullable(Int32), `nbad` Nullable(Int32), `rb` Nullable(Float64), \
    `ssdistnr` Nullable(Float64), `ssmagnr` Nullable(Float64), `ssnamenr` Nullable(String), \
    `ranr` Nullable(Float64), `decnr` Nullable(Float64), `scorr` Nullable(Float64), \
    `magzpsci` Nullable(Float64), \
    `psfFlux` Nullable(Float64), `psfFluxErr` Nullable(Float64), `snr_psf` Nullable(Float64), \
    `apFlux` Nullable(Float64), `apFluxErr` Nullable(Float64), `snr_ap` Nullable(Float64), \
    `band` LowCardinality(String), `drb` Nullable(Float64)";

/// `ZtfForcedPhot`.
const ZTF_FP_HIST_COLUMNS: &str = "\
    `jd` Float64, `field` Nullable(Int32), `rcid` Nullable(Int32), `fid` Int32, \
    `pid` Int64, `rfid` Int64, `magzpsci` Nullable(Float64), \
    `magzpsciunc` Nullable(Float64), `magzpscirms` Nullable(Float64), \
    `exptime` Nullable(Float64), `diffmaglim` Nullable(Float64), `programid` Int32, \
    `forcediffimflux` Nullable(Float64), `forcediffimfluxunc` Nullable(Float64), \
    `procstatus` LowCardinality(Nullable(String)), \
    `distnr` Nullable(Float64), `magnr` Nullable(Float64), `sigmagnr` Nullable(Float64), \
    `chinr` Nullable(Float64), `sharpnr` Nullable(Float64), \
    `magpsf` Nullable(Float64), `sigmapsf` Nullable(Float64), \
    `psfFlux` Nullable(Float64), `psfFluxErr` Nullable(Float64), \
    `isdiffpos` Nullable(Bool), `snr_psf` Nullable(Float64), \
    `band` LowCardinality(String)";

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
