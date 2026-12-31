"""Strong lens candidates in Roman commissioning data (Zenodo 25235257)."""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from ..base import Chunk, ensure_dir
from ..http import content_length, download, log

ID = "roman-lenses"

FILENAME = "roman_lens_candidates.csv"
URL = f"https://zenodo.org/records/25235257/files/{FILENAME}?download=1"

COLUMNS = {
    "name": pa.string(),
    "ra": pa.float64(),
    "dec": pa.float64(),
    "grade": pa.string(),
    "n_probable": pa.int64(),
    "n_possible": pa.int64(),
    "n_no": pa.int64(),
    "prior_publication": pa.string(),
}


def list_chunks() -> list[Chunk]:
    return [Chunk(id="commissioning", label=FILENAME)]


def read_lenses(path: Path) -> pa.Table:
    return pacsv.read_csv(
        path,
        convert_options=pacsv.ConvertOptions(
            column_types=COLUMNS, include_columns=list(COLUMNS)
        ),
    )


def fetch_chunk(chunk_id: str, dest: Path) -> list[Path]:
    dest = ensure_dir(dest)
    source = dest / FILENAME
    download(URL, source, expected_size=content_length(URL))
    table = read_lenses(source)
    source.unlink()
    path = dest / "roman_lenses.parquet"
    pq.write_table(table, path)
    log(f"Roman lenses: {len(table)} candidates")
    return [path]
