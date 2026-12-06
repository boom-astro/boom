"""ZTF SCoPe variable-source classifications from Zenodo record 20057104.

Published as 24 RA-hour zip archives of per-field parquet files (~69 GB). Each
field is copied out of its zip and rewritten with the published columns, and the
zip is removed once converted so peak disk stays bounded by one RA-hour chunk.
"""

from __future__ import annotations

import re
import shutil
import zipfile
from functools import reduce
from pathlib import Path, PurePosixPath

import pyarrow as pa
import pyarrow.compute as pc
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

#: 18894536 (labeled 1.2.0) has the same scores as CSV, four fields cut short.
RECORD_ID = "20057104"
RECORD_URL = f"https://zenodo.org/api/records/{RECORD_ID}"

ARCHIVE_PATTERN = re.compile(r"^[0-9]{2}_[0-9]{2}_fields\.zip$")
FIELD_PATTERN = re.compile(r"^field_[0-9]+\.parquet$")

COPY_BLOCK_SIZE = 16 * 1024 * 1024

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

#: `field`, `ccd`, `quad`, and `filter` are published as floats (`202.0`); Rust
#: narrows them to i32.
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

SCHEMA = pa.schema(
    [(c, pa.int64()) for c in INT_COLUMNS]
    + [(c, pa.float64()) for c in FLOAT_META_COLUMNS + SCORE_COLUMNS]
)


def _file_url(chunk_id: str) -> str:
    return f"{RECORD_URL}/files/{chunk_id}/content"


def _field_members(archive: zipfile.ZipFile) -> list[zipfile.ZipInfo]:
    return sorted(
        (
            info
            for info in archive.infolist()
            if not info.is_dir()
            and FIELD_PATTERN.fullmatch(PurePosixPath(info.filename).name)
        ),
        key=lambda info: info.filename,
    )


def _member_to_parquet(
    archive: zipfile.ZipFile, info: zipfile.ZipInfo, dest_path: Path
) -> int:
    staged = dest_path.with_name(dest_path.name + ".src")
    partial = dest_path.with_suffix(dest_path.suffix + ".part")
    rows = dropped = 0
    try:
        with archive.open(info, "r") as member, staged.open("wb") as out:
            shutil.copyfileobj(member, out, COPY_BLOCK_SIZE)
        with pq.ParquetWriter(partial, SCHEMA, compression="snappy") as writer:
            for batch in pq.ParquetFile(staged).iter_batches(
                columns=list(COLUMNS)
            ):
                table = (
                    pa.Table.from_batches([batch])
                    .select(list(COLUMNS))
                    .cast(SCHEMA)
                )
                complete = table.filter(
                    reduce(
                        pc.and_, (pc.is_valid(table[c]) for c in SCORE_COLUMNS)
                    )
                )
                writer.write_table(complete)
                rows += complete.num_rows
                dropped += table.num_rows - complete.num_rows
        if dropped:
            log(
                f"SCoPe: {info.filename}: dropped {dropped:,} rows missing a score"
            )
        partial.replace(dest_path)
    except Exception:
        partial.unlink(missing_ok=True)
        raise
    finally:
        staged.unlink(missing_ok=True)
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
            raise RuntimeError(f"no field parquets inside {archive_path.name}")
        for info in members:
            name = PurePosixPath(info.filename).name
            out_path = dest / (Path(name).stem + ".parquet")
            rows = _member_to_parquet(archive, info, out_path)
            log(f"SCoPe: {name} -> {out_path.name} ({rows:,} rows)")
            outputs.append(out_path)

    archive_path.unlink(missing_ok=True)
    return sorted(outputs)
