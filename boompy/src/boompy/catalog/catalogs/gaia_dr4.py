"""Gaia DR4 gaia_source, from ESA's bulk download repository.

2,813 parquet files of all 123 columns, about 590 GB. The bucket behind
cdn.gea.esac.esa.int answers the S3 API, so the files are listed from it and a
chunk reads only `COLUMNS`, roughly a quarter of each file. The site itself is
not reachable from every network.
"""

from __future__ import annotations

import functools
import re
from pathlib import Path, PurePosixPath

import pyarrow.fs as pafs
import pyarrow.parquet as pq

from ..base import Chunk, ensure_dir
from ..http import log

ID = "gaia-dr4"

ENDPOINT = "eu-1.cdn77-storage.com"
ROOT = "gaia-dr4/Gaia/gdr4/GaiaSource/data"

#: A chunk id is a file's path under `ROOT`.
CHUNK_ID = re.compile(
    r"region=[A-Z0-9]+/sector_\d+/GaiaSource_[A-Z0-9_]+\.parquet"
)

COLUMNS = [
    "source_id",
    "ra",
    "dec",
    "ra_error",
    "dec_error",
    "parallax",
    "parallax_error",
    "pm",
    "pmra",
    "pmra_error",
    "pmdec",
    "pmdec_error",
    "phot_g_mean_mag",
    "phot_bp_mean_mag",
    "phot_rp_mean_mag",
    "phot_g_n_obs",
    "phot_bp_n_obs",
    "phot_rp_n_obs",
    "ruwe",
    "bp_rp",
    "phot_variable_flag",
    "classprob_dsc_combmod_quasar",
    "classprob_dsc_combmod_galaxy",
    "classprob_dsc_combmod_star",
]


@functools.cache
def _filesystem() -> pafs.FileSystem:
    return pafs.S3FileSystem(
        anonymous=True,
        endpoint_override=ENDPOINT,
        scheme="https",
        force_virtual_addressing=True,
        region="us-east-1",
        retry_strategy=pafs.AwsStandardS3RetryStrategy(max_attempts=10),
    )


def list_chunks() -> list[Chunk]:
    prefix = f"{ROOT}/"
    selector = pafs.FileSelector(ROOT, recursive=True)
    ids = []
    for info in _filesystem().get_file_info(selector):
        if info.type != pafs.FileType.File or not info.path.endswith(
            ".parquet"
        ):
            continue
        path = info.path.removeprefix(prefix)
        if not CHUNK_ID.fullmatch(path):
            raise RuntimeError(f"Gaia DR4: unexpected file {info.path!r}")
        ids.append(path)
    if not ids:
        raise RuntimeError(f"Gaia DR4: no files under {ROOT}")
    log(f"Gaia DR4: {len(ids)} source files")
    return [Chunk(id=i, label=PurePosixPath(i).name) for i in sorted(ids)]


def fetch_chunk(chunk_id: str, dest: Path) -> list[Path]:
    if not CHUNK_ID.fullmatch(chunk_id):
        raise ValueError(f"malformed Gaia DR4 chunk id {chunk_id!r}")
    path = ensure_dir(dest) / PurePosixPath(chunk_id).name
    with _filesystem().open_input_file(f"{ROOT}/{chunk_id}") as source:
        table = pq.ParquetFile(source).read(columns=COLUMNS)
    pq.write_table(table, path)
    log(f"Gaia DR4 {chunk_id}: {len(table)} sources")
    return [path]
