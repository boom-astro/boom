"""COSMOS-Web DR1 galaxies (Shuntov et al. 2025), from the staged master catalog.

The catalog is downloaded through a form at https://cosmos2025.iap.fr/, so it
is staged: put `COSMOSWeb_mastercatalog_v1.1.fits` in
`<catalog data path>/staged/cosmos-web/`. Extension 1 holds positions,
photometry and Sersic shapes; extension 2 (LEPHARE) holds the photo-z, mass and
SFR, row for row, with no `id` of its own.

Kept: LePhare galaxies (`type` 0) with `warn_flag` 0, `flag_star_hsc` 0 and a
positive `zpdf_med`, the clean cut of the release tutorial. `radius_sersic` is
the Sersic half-light radius in degrees; `r_half_arcsec` is it circularised,
`radius_sersic * sqrt(axratio_sersic)` in arcseconds, because the release does
not state the convention of `angle_sersic`.
"""

from __future__ import annotations

import os
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from astropy.io import fits

from ..base import Chunk, ensure_dir
from ..http import log

ID = "cosmos-web"

FILENAME = "COSMOSWeb_mastercatalog_v1.1.fits"

ROWS_PER_CHUNK = 100_000

PHOTOMETRY = [
    "id",
    "ra",
    "dec",
    "radius_sersic",
    "axratio_sersic",
    "mag_model_f277w",
    "mag_model_f444w",
    "warn_flag",
    "flag_star_hsc",
]
LEPHARE = [
    "zfinal",
    "zpdf_med",
    "zpdf_l68",
    "zpdf_u68",
    "type",
    "mass_med",
    "sfr_med",
]

#: What is stored, besides `r_half_arcsec` and `radius_sersic_arcsec`.
KEPT = [
    "id",
    "ra",
    "dec",
    "zfinal",
    "zpdf_med",
    "zpdf_l68",
    "zpdf_u68",
    "mass_med",
    "sfr_med",
    "mag_model_f277w",
    "mag_model_f444w",
    "axratio_sersic",
]

#: The release writes 998, 999, -99 or -99.9 here for a missing value.
MISSING_AS_SENTINEL = [
    "zfinal",
    "mass_med",
    "sfr_med",
    "mag_model_f277w",
    "mag_model_f444w",
]


def staged_file() -> Path:
    root = (
        Path(os.getenv("BOOM_CATALOG_DATA_PATH", "data/catalogs"))
        / "staged"
        / ID
    )
    return root / FILENAME


def _open() -> fits.HDUList:
    path = staged_file()
    if not path.is_file():
        raise RuntimeError(
            f"Stage {FILENAME} from https://cosmos2025.iap.fr/ at {path}."
        )
    return fits.open(path, memmap=True)


def _rows(hdul: fits.HDUList) -> int:
    n = hdul[1].header["NAXIS2"]
    if hdul[2].header["NAXIS2"] != n:
        raise RuntimeError(
            "COSMOS-Web: the photometry and LEPHARE extensions differ in length"
        )
    return n


def list_chunks() -> list[Chunk]:
    with _open() as hdul:
        n = _rows(hdul)
    log(f"COSMOS-Web: {n} rows")
    return [
        Chunk(id=f"rows{start:07d}_{min(start + ROWS_PER_CHUNK, n):07d}")
        for start in range(0, n, ROWS_PER_CHUNK)
    ]


def _parse_chunk_id(chunk_id: str) -> tuple[int, int]:
    try:
        start, stop = chunk_id.removeprefix("rows").split("_")
        return int(start), int(stop)
    except ValueError as e:
        raise ValueError(f"malformed COSMOS-Web chunk id {chunk_id!r}") from e


def _native(column) -> np.ndarray:
    array = np.asarray(column)
    return array.astype(array.dtype.newbyteorder("="))


def galaxies(start: int, stop: int) -> pa.Table:
    with _open() as hdul:
        if stop > _rows(hdul) or start >= stop:
            raise ValueError(
                f"COSMOS-Web rows {start}-{stop} are outside the file"
            )
        phot, lephare = hdul[1].data[start:stop], hdul[2].data[start:stop]
        columns = {name: _native(phot[name]) for name in PHOTOMETRY}
        columns.update({name: _native(lephare[name]) for name in LEPHARE})
    keep = (
        (columns["type"] == 0)
        & (columns["warn_flag"] == 0)
        & (columns["flag_star_hsc"] == 0)
        & (columns["zpdf_med"] > 0)
    )
    radius = columns["radius_sersic"] * 3600.0
    axratio = columns["axratio_sersic"]
    out = {name: columns[name][keep] for name in KEPT}
    out["radius_sersic_arcsec"] = radius[keep]
    with np.errstate(invalid="ignore"):
        out["r_half_arcsec"] = (radius * np.sqrt(np.clip(axratio, 0.0, 1.0)))[
            keep
        ]
    out["id"] = out["id"].astype(np.int64)
    for name in MISSING_AS_SENTINEL:
        values = out[name]
        out[name] = pa.array(values, mask=(values < -90) | (values > 990))
    return pa.table(out)


def fetch_chunk(chunk_id: str, dest: Path) -> list[Path]:
    start, stop = _parse_chunk_id(chunk_id)
    table = galaxies(start, stop)
    path = ensure_dir(dest) / f"{chunk_id}.parquet"
    pq.write_table(table, path)
    log(f"COSMOS-Web {chunk_id}: {len(table)} galaxies")
    return [path]
