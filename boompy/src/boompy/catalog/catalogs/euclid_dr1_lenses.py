"""Euclid DR1 strong lens candidates (ECLIPSE, Zenodo record 19654904).

One row per system graded by eye. Grade X, "not a lens", is dropped.
"""

from __future__ import annotations

import zipfile
from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from ..base import Chunk, ensure_dir
from ..http import content_length, download, log

ID = "euclid-dr1-lenses"

NAME = "ECLIPSE_object_catalogue"
URL = f"https://zenodo.org/records/19654904/files/{NAME}.zip?download=1"
MEMBER = f"{NAME}/{NAME}.csv"

COLUMNS = {
    "Unique_Identifier": pa.string(),
    "euclj_name": pa.string(),
    "RA_obj": pa.float64(),
    "DEC_obj": pa.float64(),
    "Expert_Grade": pa.string(),
    "Expert_Score": pa.float64(),
    "MER_object_id": pa.int64(),
    "desi_deflector_specz": pa.float64(),
    "large_system_warning": pa.bool_(),
    "earliest_publication": pa.string(),
}


def list_chunks() -> list[Chunk]:
    return [Chunk(id="dr1", label=f"{NAME}.zip")]


def read_lenses(archive: Path) -> pa.Table:
    with zipfile.ZipFile(archive) as z, z.open(MEMBER) as f:
        table = pacsv.read_csv(
            f,
            convert_options=pacsv.ConvertOptions(
                column_types=COLUMNS, include_columns=list(COLUMNS)
            ),
        )
    return table.filter(pc.not_equal(table["Expert_Grade"], "X"))


def fetch_chunk(chunk_id: str, dest: Path) -> list[Path]:
    dest = ensure_dir(dest)
    archive = dest / f"{NAME}.zip"
    download(URL, archive, expected_size=content_length(URL))
    table = read_lenses(archive)
    archive.unlink()
    path = dest / "euclid_dr1_lenses.parquet"
    pq.write_table(table, path)
    log(f"Euclid DR1 lenses: {len(table)} candidates")
    return [path]
