"""All The Stars: Gaia DR4 XP stellar parameters and abundances (Ji et al.).

Zenodo record 25803138 (v0.7A, DOI 10.5281/zenodo.25803138): 299,857,172 Gaia
DR4 sources with XP spectra and G < 18 in one 36.3 GB parquet file of 300 row
groups. Each chunk fetches one row group by HTTP byte range, drops rows without
a GaiaSource match (`gs_found == False`, ~0.7% with all-NaN predictions), and
writes the projected parquet atomically so peak disk stays under ~200 MB.
"""

from __future__ import annotations

import io
import re
import struct
import time
from pathlib import Path
from typing import BinaryIO

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import requests

from ..base import Chunk, ensure_dir
from ..http import (
    CONNECT_TIMEOUT,
    DEFAULT_ATTEMPTS,
    READ_TIMEOUT,
    content_length,
    download,
    log,
    session,
)

ID = "gaia-dr4-xp-params"
LABEL = "Gaia DR4 XP params"

RECORD_ID = "25803138"
FILENAME = "gaiadr4_xgb_v0.7A_r4.parquet"
FILE_URL = (
    f"https://zenodo.org/api/records/{RECORD_ID}/files/{FILENAME}/content"
)

CHUNK_PATTERN = re.compile(r"^rg-[0-9]{3,}$")

#: PyArrow speculatively reads up to 64 KiB from the end when opening a parquet
#: file, so fetching at least that tail window avoids out-of-range seeks on
#: small footers and saves a round trip when the footer fits inside it.
FOOTER_TAIL_BYTES = 64 * 1024

#: Stored columns, in output order.
INT64_COLUMNS: tuple[str, ...] = (
    "source_id",
    "dr3_source_id",
)

FLOAT64_COLUMNS: tuple[str, ...] = (
    "ra",
    "dec",
)

FLOAT32_COLUMNS: tuple[str, ...] = (
    "phot_g_mean_mag",
    "teff",
    "logg",
    "mh",
    "teff_sigma",
    "logg_sigma",
    "mh_sigma",
    "teff_std",
    "logg_std",
    "mh_cool_std",
    "teff_ob",
    "logg_ob",
    "av_ob",
    "rv_ob",
    "s2_teff",
    "s2_teff_sigma",
    "s2_logg",
    "s2_logg_sigma",
    "s2_mh",
    "s2_mh_sigma",
    "s2_alpha_m",
    "s2_alpha_m_sigma",
    "s2_c_m",
    "s2_c_m_sigma",
    "s2_n_m",
    "s2_n_m_sigma",
    "ebv_sfd",
    "ebvm2_d0",
    "p_wd",
    "p_qso",
    "p_yso",
)

INT32_COLUMNS: tuple[str, ...] = (
    "s2_teff_tier",
    "s2_logg_tier",
    "s2_mh_tier",
    "s2_alpha_m_tier",
    "s2_c_m_tier",
    "s2_n_m_tier",
)

BOOL_COLUMNS: tuple[str, ...] = (
    "hot_branch",
    "wise_used",
    "tmass_used",
    "c_star_clean",
    "cool_dwarf_flag",
    "qso",
    "yso_flag",
)

STRING_COLUMNS: tuple[str, ...] = (
    "wd_class",
    "vclass",
)

COLUMNS: tuple[str, ...] = (
    INT64_COLUMNS
    + FLOAT64_COLUMNS
    + FLOAT32_COLUMNS
    + INT32_COLUMNS
    + BOOL_COLUMNS
    + STRING_COLUMNS
)

#: `gs_found` filters out the ~0.7% of XP rows with no GaiaSource match.
READ_COLUMNS: tuple[str, ...] = (*COLUMNS, "gs_found")

SCHEMA = pa.schema(
    [(c, pa.int64()) for c in INT64_COLUMNS]
    + [(c, pa.float64()) for c in FLOAT64_COLUMNS]
    + [(c, pa.float32()) for c in FLOAT32_COLUMNS]
    + [(c, pa.int32()) for c in INT32_COLUMNS]
    + [(c, pa.bool_()) for c in BOOL_COLUMNS]
    + [(c, pa.string()) for c in STRING_COLUMNS]
)


def _fetch_bytes(
    url: str,
    byte_range: tuple[int, int],
    attempts: int = DEFAULT_ATTEMPTS,
) -> bytes:
    """Read an exact inclusive `(first, last)` byte slice with retries."""
    first, last = byte_range
    expected = last - first + 1
    last_error: Exception | None = None

    for attempt in range(attempts):
        try:
            response = session().get(
                url,
                headers={"Range": f"bytes={first}-{last}"},
                allow_redirects=True,
                timeout=(CONNECT_TIMEOUT, READ_TIMEOUT),
            )
            response.raise_for_status()
            served = response.headers.get("content-range", "no range")
            if response.status_code != requests.codes.partial_content or not (
                served.startswith(f"bytes {first}-")
            ):
                raise OSError(
                    f"asked for bytes {first}-{last}, got "
                    f"{response.status_code} with {served}"
                )
            data = response.content
            if len(data) != expected:
                raise OSError(f"got {len(data)} bytes, expected {expected}")
            return data
        except (requests.RequestException, OSError) as e:
            last_error = e
            if attempt == attempts - 1:
                break
            delay = 2**attempt
            log(
                f"{url}: range {first}-{last} attempt {attempt + 1} failed "
                f"({e}); retrying in {delay}s"
            )
            time.sleep(delay)

    raise RuntimeError(
        f"failed to fetch bytes {first}-{last} from {url} after {attempts} "
        f"attempts: {last_error}"
    )


def _fetch_footer(url: str) -> tuple[int, int, bytes]:
    """Fetch the remote parquet footer without transferring any row groups."""
    size = content_length(url)
    if size is None or size < 12:
        raise RuntimeError(
            f"{LABEL}: could not determine file size for {url} (got {size!r})"
        )
    tail_start = max(0, size - FOOTER_TAIL_BYTES)
    tail = _fetch_bytes(url, (tail_start, size - 1))
    if tail[-4:] != b"PAR1":
        raise RuntimeError(f"{LABEL}: {url} does not end with PAR1 magic")
    footer_len = struct.unpack("<I", tail[-8:-4])[0]
    footer_start = size - 8 - footer_len
    if footer_start < 4:
        raise RuntimeError(
            f"{LABEL}: invalid footer length {footer_len} for {size}-byte file"
        )
    if footer_start >= tail_start:
        return size, tail_start, tail
    prefix = _fetch_bytes(url, (footer_start, tail_start - 1))
    return size, footer_start, prefix + tail


class _SparseParquetFile(io.RawIOBase):
    """Virtual seekable parquet backed by the header magic, footer, and one
    downloaded row group slice."""

    def __init__(
        self,
        size: int,
        footer_start: int,
        footer: bytes,
        slice_start: int = 0,
        slice_end: int = -1,
        slice_file: BinaryIO | None = None,
    ) -> None:
        self._size = size
        self._footer_start = footer_start
        self._footer = footer
        self._slice_start = slice_start
        self._slice_end = slice_end
        self._slice_file = slice_file
        self._pos = 0

    def readable(self) -> bool:
        return True

    def seekable(self) -> bool:
        return True

    def seek(self, offset: int, whence: int = io.SEEK_SET) -> int:
        if whence == io.SEEK_SET:
            self._pos = offset
        elif whence == io.SEEK_CUR:
            self._pos += offset
        elif whence == io.SEEK_END:
            self._pos = self._size + offset
        else:
            raise ValueError(f"unsupported whence {whence!r}")
        if self._pos < 0:
            raise ValueError("negative seek position")
        return self._pos

    def tell(self) -> int:
        return self._pos

    def read(self, size: int | None = -1) -> bytes:
        if size is None or size < 0:
            size = self._size - self._pos
        remaining = min(size, self._size - self._pos)
        if remaining <= 0:
            return b""

        chunks: list[bytes] = []
        while remaining > 0:
            pos = self._pos
            if pos < 4:
                take = min(remaining, 4 - pos)
                chunk = b"PAR1"[pos : pos + take]
            elif pos >= self._footer_start:
                offset = pos - self._footer_start
                take = min(remaining, len(self._footer) - offset)
                chunk = self._footer[offset : offset + take]
            elif (
                self._slice_file is not None
                and self._slice_start <= pos <= self._slice_end
            ):
                take = min(remaining, self._slice_end - pos + 1)
                self._slice_file.seek(pos - self._slice_start)
                chunk = self._slice_file.read(take)
                if len(chunk) != take:
                    raise OSError(
                        f"short read from row-group slice at offset {pos}"
                    )
            else:
                raise OSError(
                    f"requested byte offset {pos} outside loaded parquet ranges"
                )
            chunks.append(chunk)
            self._pos += len(chunk)
            remaining -= len(chunk)
        return b"".join(chunks)

    def readinto(self, b: bytearray | memoryview) -> int:
        data = self.read(len(b))
        n = len(data)
        b[:n] = data
        return n


def _validate_schema(pf: pq.ParquetFile) -> None:
    published = set(pf.schema_arrow.names)
    missing = [c for c in READ_COLUMNS if c not in published]
    if missing:
        raise RuntimeError(f"{LABEL} is missing expected columns {missing}")


def _row_group_byte_range(pf: pq.ParquetFile, rg_index: int) -> tuple[int, int]:
    rg = pf.metadata.row_group(rg_index)
    starts: list[int] = []
    ends: list[int] = []
    for i in range(rg.num_columns):
        col = rg.column(i)
        offsets = [
            o for o in (col.dictionary_page_offset, col.data_page_offset) if o
        ]
        if not offsets:
            raise RuntimeError(
                f"{LABEL}: column {col.path_in_schema!r} in row group "
                f"{rg_index} has no page offset"
            )
        start = min(offsets)
        starts.append(start)
        ends.append(start + col.total_compressed_size - 1)
    return min(starts), max(ends)


def _parse_chunk_id(chunk_id: str) -> int:
    if not CHUNK_PATTERN.fullmatch(chunk_id):
        raise ValueError(f"malformed {LABEL} chunk id {chunk_id!r}")
    return int(chunk_id.removeprefix("rg-"))


def list_chunks() -> list[Chunk]:
    size, footer_start, footer = _fetch_footer(FILE_URL)
    pf = pq.ParquetFile(
        _SparseParquetFile(size, footer_start, footer), pre_buffer=False
    )
    _validate_schema(pf)
    meta = pf.metadata
    log(f"{LABEL}: {meta.num_rows:,} rows in {meta.num_row_groups} row groups")
    return [
        Chunk(
            id=f"rg-{i:03d}",
            label=f"row group {i} ({meta.row_group(i).num_rows:,} rows)",
        )
        for i in range(meta.num_row_groups)
    ]


def fetch_chunk(chunk_id: str, dest: Path) -> list[Path]:
    rg_index = _parse_chunk_id(chunk_id)
    size, footer_start, footer = _fetch_footer(FILE_URL)
    pf = pq.ParquetFile(
        _SparseParquetFile(size, footer_start, footer), pre_buffer=False
    )
    _validate_schema(pf)
    if rg_index >= pf.metadata.num_row_groups:
        raise RuntimeError(
            f"{LABEL} has no {chunk_id}; it has {pf.metadata.num_row_groups} "
            f"row groups"
        )

    rg_range = _row_group_byte_range(pf, rg_index)
    dest = ensure_dir(dest)
    slice_path = dest / f"{chunk_id}.rg"
    out_path = dest / f"{chunk_id}.parquet"
    partial = out_path.with_suffix(".parquet.part")

    log(
        f"{LABEL}: downloading {chunk_id} "
        f"({(rg_range[1] - rg_range[0] + 1) / 1e6:.1f} MB)"
    )
    download(FILE_URL, slice_path, byte_range=rg_range)

    try:
        with slice_path.open("rb") as sf:
            sparse = _SparseParquetFile(
                size,
                footer_start,
                footer,
                slice_start=rg_range[0],
                slice_end=rg_range[1],
                slice_file=sf,
            )
            table = pq.ParquetFile(sparse, pre_buffer=False).read_row_group(
                rg_index, columns=list(READ_COLUMNS)
            )
        keep = pc.fill_null(table["gs_found"], False)
        kept = table.filter(keep).select(list(COLUMNS)).cast(SCHEMA)
        pq.write_table(kept, partial, compression="snappy")
        partial.replace(out_path)
        log(f"{LABEL} {chunk_id}: {kept.num_rows:,} / {table.num_rows:,} rows")
    except Exception:
        partial.unlink(missing_ok=True)
        raise
    finally:
        slice_path.unlink(missing_ok=True)

    return [out_path]
