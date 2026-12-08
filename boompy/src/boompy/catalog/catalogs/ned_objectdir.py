"""NED Object Directory, a HATS catalog NED shares on request, staged."""

from __future__ import annotations

import os
from pathlib import Path

import pyarrow.fs as pafs

from .. import hats
from ..base import Chunk
from ..http import log

ID = "ned-objectdir"


def staged_dir() -> Path:
    return (
        Path(os.getenv("BOOM_CATALOG_DATA_PATH", "data/catalogs"))
        / "staged"
        / ID
    )


def list_chunks() -> list[Chunk]:
    root = staged_dir()
    if not (root / "partition_info.csv").is_file():
        raise RuntimeError(f"Stage the NED objectdir HATS catalog in {root}.")
    parts = hats.partitions(pafs.LocalFileSystem(), str(root))
    log(f"NED objectdir: {len(parts)} partitions")
    return [
        Chunk(
            id=f"order{p.order}_pix{p.pixel}",
            label=f"HEALPix order {p.order} pixel {p.pixel}",
        )
        for p in parts
    ]


def fetch_chunk(chunk_id: str, dest: Path) -> list[Path]:
    try:
        order, pixel = chunk_id.split("_")
        p = hats.Partition(
            int(order.removeprefix("order")), int(pixel.removeprefix("pix"))
        )
    except ValueError as e:
        raise ValueError(
            f"malformed NED objectdir chunk id {chunk_id!r}"
        ) from e
    directory = (
        staged_dir()
        / "dataset"
        / f"Norder={p.order}"
        / f"Dir={p.dir}"
        / f"Npix={p.pixel}"
    )
    files = sorted(directory.glob("*.parquet"))
    if not files:
        raise RuntimeError(f"NED objectdir partition is missing: {directory}")
    return files
