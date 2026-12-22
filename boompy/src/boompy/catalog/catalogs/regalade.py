"""REGALADE v2 galaxies, with distances, redshifts and stellar masses.

Tranin et al. 2026, A&A 706, A284.

Published as one 11.6 GB FITS table on Google Drive, which honors byte ranges,
so each chunk is a slice of rows fetched on its own and wrapped in a FITS header
of its own. That keeps peak disk at one slice rather than the whole file.

Galaxy names repeat (residual duplicates with different distances), so a row is
identified by its position in the file. That is only stable for one file, which
is why the release is pinned by its creation date and a replaced file fails the
ingest rather than shifting every id. `URL_ENV` points a deployment at its own
copy of that file.
"""

from __future__ import annotations

import os
from pathlib import Path

from astropy.io import fits

from .. import _fits_slices as slices
from .._fits import fits_to_parquet
from ..base import Chunk
from ..http import log

ID = "regalade"
LABEL = "REGALADE"

URL = (
    "https://drive.usercontent.google.com/download"
    "?id=1Qsh9HEYLd3YCVaKVRW4OfOsLpnvuYEgy&export=download&confirm=t"
)
URL_ENV = "BOOM_REGALADE_URL"

#: DATE-HDU of the table in regalade_v2.fits as published.
RELEASE = "2026-07-14T13:08:16"

#: Both headers, with the ~4.5 kB of VOTable metadata, end by 20 kB.
HEADER_BYTES = 32 * 2880

#: 162 MB per slice, so 72 chunks.
ROWS_PER_CHUNK = 1_000_000

FILENAME = "regalade.parquet"

#: What host association reads, and `D`, the distance `logM` is computed at.
COLUMNS = ["gal_ra", "gal_dec", "D", "z", "ref_z_in", "R1", "logM"]


def url() -> str:
    return os.getenv(URL_ENV) or URL


def table_header(buffer: bytes) -> tuple[fits.Header, int]:
    """The binary table's header, and the byte offset its rows start at."""
    header, start = slices.table_header(buffer, COLUMNS, LABEL)
    if header.get("DATE-HDU") != RELEASE:
        raise RuntimeError(
            f"REGALADE: the published file is dated {header.get('DATE-HDU')}, "
            f"not {RELEASE}; row ids are positions in the file, so a new "
            "release needs a new collection"
        )
    return header, start


def _fetch_header() -> tuple[fits.Header, int]:
    return table_header(slices.fetch_header_bytes(url(), HEADER_BYTES, LABEL))


def list_chunks() -> list[Chunk]:
    header, _ = _fetch_header()
    log(f"REGALADE: {header['NAXIS2']} rows, released {RELEASE}")
    return slices.row_chunks(header["NAXIS2"], ROWS_PER_CHUNK)


def fetch_chunk(chunk_id: str, dest: Path) -> list[Path]:
    header, data_start = _fetch_header()
    fits_path, start = slices.fetch_rows(
        url(), header, data_start, chunk_id, ROWS_PER_CHUNK, dest, LABEL
    )
    parquet_path = fits_path.with_name(FILENAME)
    fits_to_parquet(
        fits_path,
        parquet_path,
        COLUMNS,
        row_offset=start,
        label=f"REGALADE {chunk_id}",
    )
    fits_path.unlink(missing_ok=True)
    return [parquet_path]
