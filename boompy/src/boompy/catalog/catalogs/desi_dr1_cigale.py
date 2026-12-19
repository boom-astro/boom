"""DESI DR1 stellar masses and SFRs from CIGALE SED fits, the "cigale" VAC v1.2.

Siudek et al. 2024, A&A 691, A308; https://data.desi.lbl.gov/doc/releases/dr1/vac/cigale/

One 7.3 GB FITS table of 17.1 million primary DESI spectra, fitted at their
Redrock redshift, so each chunk is a slice of rows fetched on its own. Rows are
keyed by `TARGETID`, the same id as `DESI_DR1`. Failed fits (about 9% of rows)
are dropped.

The DESI server answers 503 to concurrent requests; the ingest makes one at a
time.
"""

from __future__ import annotations

from pathlib import Path

import numpy as np
from astropy.io import fits

from .. import _fits_slices as slices
from .._fits import fits_to_parquet
from ..base import Chunk
from ..http import log

ID = "desi-dr1-cigale"
LABEL = "DESI DR1 CIGALE"

URL = (
    "https://data.desi.lbl.gov/public/dr1/vac/dr1/cigale/iron/v1.2/"
    "IronPhysProp_v1.2.fits"
)

#: The rows start at byte 20160.
HEADER_BYTES = 8 * 2880

#: 214 MB per slice, so 35 chunks.
ROWS_PER_CHUNK = 500_000

FILENAME = "desi_dr1_cigale.parquet"

COLUMNS = [
    "TARGETID",
    "RA",
    "DEC",
    "Z",
    "SPECTYPE",
    "CHI2",
    "LOGM",
    "LOGM_ERR",
    "LOGSFR",
    "LOGSFR_ERR",
    "AGNFRAC",
    "UV",
    "VJ",
    "FLAG_MASSPDF",
    "FLAG_SFRPDF",
    "FLAGOPTICAL",
    "FLAGINFRARED",
]


def _fitted(table):
    """A failed fit carries LOGM = LOGSFR = 0, or -99."""
    logm = np.asarray(table["LOGM"], dtype=float)
    return np.isfinite(logm) & (logm > 0)


def _fetch_header() -> tuple[fits.Header, int]:
    buffer = slices.fetch_header_bytes(URL, HEADER_BYTES, LABEL)
    return slices.table_header(buffer, COLUMNS, LABEL)


def list_chunks() -> list[Chunk]:
    header, _ = _fetch_header()
    log(f"{LABEL}: {header['NAXIS2']} rows")
    return slices.row_chunks(header["NAXIS2"], ROWS_PER_CHUNK)


def fetch_chunk(chunk_id: str, dest: Path) -> list[Path]:
    header, data_start = _fetch_header()
    fits_path, _ = slices.fetch_rows(
        URL, header, data_start, chunk_id, ROWS_PER_CHUNK, dest, LABEL
    )
    parquet_path = fits_path.with_name(FILENAME)
    fits_to_parquet(
        fits_path,
        parquet_path,
        COLUMNS,
        row_filter=_fitted,
        label=f"{LABEL} {chunk_id}",
    )
    fits_path.unlink(missing_ok=True)
    return [parquet_path]
