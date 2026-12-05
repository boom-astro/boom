"""ZTF SCoPe variable-source classifications from Zenodo record 18894536.

Published as 24 RA-hour zip archives of per-field CSVs (~712 GB uncompressed).
Each CSV is streamed out of its zip into parquet without extracting the CSV to
disk, and the zip is removed once converted so peak disk stays bounded by one
RA-hour chunk.
"""

from __future__ import annotations

import io
import re
import zipfile
from pathlib import Path, PurePosixPath
from typing import IO

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from ..base import Chunk, already_complete, ensure_dir
from ..http import (
    CONNECT_TIMEOUT,
    READ_TIMEOUT,
    content_length,
    download,
    log,
    session,
    stays_inside,
)

ID = "scope"

RECORD_ID = "18894536"
RECORD_URL = f"https://zenodo.org/api/records/{RECORD_ID}"

ARCHIVE_PATTERN = re.compile(
    r"^[0-9]{2}_[0-9]{2}_prediction_xgb_dnn_fields\.zip$"
)
FIELD_CSV_PATTERN = re.compile(r"^field_[0-9]+\.csv$")

#: 16 MiB streaming blocks keep memory flat on the 6 GB Galactic-plane CSVs.
CSV_BLOCK_SIZE = 16 * 1024 * 1024

#: 44 SCoPe taxonomy stems; every stem has both a `*_dnn` and a `*_xgb` score.
CLASSES: tuple[str, ...] = (
    "agn",
    "bis",
    "blend",
    "blher",
    "blyr",
    "bogus",
    "bright",
    "ceph",
    "ceph2",
    "cv",
    "dip",
    "dp",
    "dscu",
    "e",
    "ea",
    "eb",
    "el",
    "emsms",
    "ew",
    "ext",
    "fla",
    "hp",
    "i",
    "longt",
    "lpv",
    "mir",
    "mp",
    "osarg",
    "pnp",
    "puls",
    "rrab",
    "rrblz",
    "rrc",
    "rrd",
    "rrlyr",
    "rscvn",
    "saw",
    "sin",
    "srv",
    "vnv",
    "wp",
    "wuma",
    "wvir",
    "yso",
)

INT_COLUMNS: tuple[str, ...] = (
    "_id",
    "Gaia_EDR3___id",
    "AllWISE___id",
    "PS1_DR1___id",
)

#: `field`, `ccd`, `quad`, and `filter` are written as floats (`202.0`) in most
#: published CSVs and as ints in the rest; reading them as float64 handles both
#: and Rust narrows them to i32.
FLOAT_META_COLUMNS: tuple[str, ...] = (
    "ra",
    "dec",
    "period",
    "field",
    "ccd",
    "quad",
    "filter",
)

SCORE_COLUMNS: tuple[str, ...] = tuple(f"{c}_dnn" for c in CLASSES) + tuple(
    f"{c}_xgb" for c in CLASSES
)

COLUMNS: tuple[str, ...] = INT_COLUMNS + FLOAT_META_COLUMNS + SCORE_COLUMNS

COLUMN_TYPES: dict[str, pa.DataType] = {
    **{c: pa.int64() for c in INT_COLUMNS},
    **{c: pa.float64() for c in FLOAT_META_COLUMNS + SCORE_COLUMNS},
}


def _file_url(chunk_id: str) -> str:
    return f"{RECORD_URL}/files/{chunk_id}/content"


def _field_members(archive: zipfile.ZipFile) -> list[zipfile.ZipInfo]:
    """Unique `field_<N>.csv` members, skipping macOS metadata and duplicate paths.

    `03_02_prediction_xgb_dnn_fields.zip` carries three fields twice under both
    `03_02_.../` and a typo `03_20_.../` directory, and 13 archives include
    `._field_*.csv` AppleDouble forks.
    """
    members: list[zipfile.ZipInfo] = []
    seen: set[str] = set()
    for info in sorted(archive.infolist(), key=lambda i: i.filename):
        if info.is_dir():
            continue
        parts = PurePosixPath(info.filename).parts
        if "__MACOSX" in parts:
            continue
        name = parts[-1]
        if name.startswith("._") or not FIELD_CSV_PATTERN.fullmatch(name):
            continue
        if name in seen:
            continue
        seen.add(name)
        members.append(info)
    return members


class _WholeRows(io.RawIOBase):
    """Drops a last row cut off mid-way, as in `field_376.csv` of `15_14`."""

    def __init__(self, raw: IO[bytes]) -> None:
        self.raw = raw
        self.ready = memoryview(b"")
        self.tail = b""
        self.header_commas: int | None = None
        self.dropped = b""

    def readable(self) -> bool:
        return True

    def readinto(self, b) -> int:
        while not self.ready:
            data = self.raw.read(CSV_BLOCK_SIZE)
            if not data:
                tail, self.tail = self.tail, b""
                if not tail:
                    return 0
                if (
                    self.header_commas is None
                    or tail.count(b",") == self.header_commas
                ):
                    self.ready = memoryview(tail + b"\n")
                    continue
                self.dropped = tail
                return 0
            data = self.tail + data
            cut = data.rfind(b"\n") + 1
            if self.header_commas is None and cut:
                self.header_commas = data[: data.find(b"\n")].count(b",")
            self.ready, self.tail = memoryview(data)[:cut], data[cut:]
        n = min(len(b), len(self.ready))
        b[:n] = self.ready[:n]
        self.ready = self.ready[n:]
        return n


def _csv_member_to_parquet(
    archive: zipfile.ZipFile, info: zipfile.ZipInfo, dest_path: Path
) -> int:
    partial = dest_path.with_suffix(dest_path.suffix + ".part")
    rows = 0
    try:
        with archive.open(info, "r") as member:
            raw = _WholeRows(member)
            reader = pacsv.open_csv(
                raw,
                read_options=pacsv.ReadOptions(block_size=CSV_BLOCK_SIZE),
                convert_options=pacsv.ConvertOptions(
                    include_columns=list(COLUMNS),
                    column_types=COLUMN_TYPES,
                ),
            )
            with pq.ParquetWriter(
                partial, reader.schema, compression="snappy"
            ) as writer:
                for batch in reader:
                    writer.write_batch(batch)
                    rows += batch.num_rows
            if raw.dropped:
                log(
                    f"SCoPe: {info.filename} ends mid-row, dropped its last "
                    f"{len(raw.dropped):,} bytes"
                )
        partial.replace(dest_path)
    except Exception:
        partial.unlink(missing_ok=True)
        raise
    return rows


def list_chunks() -> list[Chunk]:
    response = session().get(
        RECORD_URL, timeout=(CONNECT_TIMEOUT, READ_TIMEOUT)
    )
    response.raise_for_status()
    files = response.json().get("files", [])
    names = sorted(
        entry["key"]
        for entry in files
        if isinstance(entry.get("key"), str)
        and ARCHIVE_PATTERN.fullmatch(entry["key"])
        and stays_inside(entry["key"])
    )
    return [Chunk(id=name, label=name) for name in names]


def fetch_chunk(chunk_id: str, dest: Path) -> list[Path]:
    if not ARCHIVE_PATTERN.fullmatch(chunk_id) or not stays_inside(chunk_id):
        raise ValueError(f"invalid SCoPe chunk id {chunk_id!r}")

    dest = ensure_dir(dest)
    archive_path = dest / chunk_id
    url = _file_url(chunk_id)

    size = content_length(url)
    if not already_complete(archive_path, size):
        log(f"SCoPe: downloading {chunk_id}")
        download(url, archive_path, expected_size=size)

    outputs: list[Path] = []
    with zipfile.ZipFile(archive_path) as archive:
        members = _field_members(archive)
        if not members:
            raise RuntimeError(f"no field CSVs inside {archive_path.name}")
        for info in members:
            name = PurePosixPath(info.filename).name
            out_path = dest / (Path(name).stem + ".parquet")
            rows = _csv_member_to_parquet(archive, info, out_path)
            log(f"SCoPe: {name} -> {out_path.name} ({rows:,} rows)")
            outputs.append(out_path)

    archive_path.unlink(missing_ok=True)
    return sorted(outputs)
