"""Legacy Survey DR10.1 with its photo-z columns, from the LSDB HATS mirror."""

from __future__ import annotations

import functools
from pathlib import Path

from ..base import Chunk, ensure_dir
from ..http import log

ID = "lsdr10"

HATS_URL = "https://data.lsdb.io/hats/legacysurvey_dr10.1/legacysurvey"

COLUMNS = [
    "RELEASE",
    "BRICKID",
    "OBJID",
    "TYPE",
    "RA",
    "DEC",
    "EBV",
    "Z_SPEC",
    "SURVEY",
    "Z_PHOT_MEAN",
    "Z_PHOT_MEDIAN",
    "Z_PHOT_STD",
    "Z_PHOT_L95",
    "Z_PHOT_U95",
    "FLUX_G",
    "FLUX_R",
    "FLUX_I",
    "FLUX_Z",
    "FLUX_W1",
    "FLUX_W2",
    "FLUX_W3",
    "FLUX_W4",
    "SHAPE_R",
    "SHAPE_E1",
    "SHAPE_E2",
    "SERSIC",
    "FLUX_IVAR_G",
    "FLUX_IVAR_R",
    "FLUX_IVAR_I",
    "FLUX_IVAR_Z",
    "FLUX_IVAR_W1",
    "FLUX_IVAR_W2",
    "FLUX_IVAR_W3",
    "FRACFLUX_G",
    "FRACFLUX_R",
    "FRACFLUX_I",
    "FRACFLUX_Z",
    "FRACFLUX_W1",
    "NOBS_G",
    "NOBS_R",
    "NOBS_I",
    "NOBS_Z",
]


@functools.cache
def _catalog():
    import lsdb

    return lsdb.open_catalog(HATS_URL, columns=COLUMNS)


def _chunk_id(order: int, pixel: int) -> str:
    return f"order{order}_pix{pixel}"


def _parse_chunk_id(chunk_id: str) -> tuple[int, int]:
    try:
        order, pixel = chunk_id.split("_")
        return int(order.removeprefix("order")), int(pixel.removeprefix("pix"))
    except (ValueError, AttributeError) as e:
        raise ValueError(f"malformed LS DR10 chunk id {chunk_id!r}") from e


def list_chunks() -> list[Chunk]:
    pixels = _catalog().get_healpix_pixels()
    log(f"LS DR10: {len(pixels)} HEALPix partitions")
    return [
        Chunk(
            id=_chunk_id(p.order, p.pixel),
            label=f"HEALPix order {p.order} pixel {p.pixel}",
        )
        for p in sorted(pixels, key=lambda p: (p.order, p.pixel))
    ]


def fetch_chunk(chunk_id: str, dest: Path) -> list[Path]:
    order, pixel = _parse_chunk_id(chunk_id)
    path = ensure_dir(dest) / f"{chunk_id}.parquet"
    log(f"LS DR10: reading partition order={order} pixel={pixel}")
    frame = _catalog().get_partition(order, pixel).compute()
    frame.rename(columns=str.lower).to_parquet(path)
    log(f"LS DR10: wrote {len(frame)} rows to {path.name}")
    return [path]
