"""COSMOS2020 Classic galaxies (Weaver et al. 2022, ApJS 258, 11), from IRSA's TAP table.

IRSA serves the catalog as one 4.2 GB gzipped FITS file and as the TAP table
`cosmos2020c`; TAP lets each chunk be a 0.1 deg declination strip with only the
columns host association reads. Kept: LePhare galaxies (`lp_type` 0) with
`flag_combined` 0, which is clean and inside UltraVISTA: about 712,000 rows.
The TAP table repeats 841 rows of the FITS file, so each strip is deduplicated
on `id`.

`flux_radius` is SExtractor's half-light radius in pixels of the 0.15"
PSF-homogenised detection image; `r_half_arcsec` is that in arcseconds.
"""

from __future__ import annotations

import io
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.csv as pacsv
import pyarrow.parquet as pq

from ..base import Chunk, ensure_dir
from ..http import CONNECT_TIMEOUT, READ_TIMEOUT, log, session

ID = "cosmos2020"

TAP_URL = "https://irsa.ipac.caltech.edu/TAP/sync"
TABLE = "cosmos2020c"

COLUMNS = [
    "id",
    "ra",
    "dec",
    "lp_zpdf",
    "lp_zpdf_l68",
    "lp_zpdf_u68",
    "lp_mass_med",
    "lp_sfr_med",
    "hsc_i_mag_auto",
    "uvista_ks_mag_auto",
    "flux_radius",
]

PIXEL_ARCSEC = 0.15

#: Strips in tenths of a degree; the clean footprint spans 1.60 to 2.82 deg.
FIRST_TENTH, LAST_TENTH = 15, 29


def _strip(chunk_id: str) -> tuple[int, int]:
    try:
        low, high = chunk_id.removeprefix("dec").split("_")
        low, high = int(low), int(high)
    except ValueError as e:
        raise ValueError(f"malformed COSMOS2020 chunk id {chunk_id!r}") from e
    if high != low + 1 or not FIRST_TENTH <= low < LAST_TENTH:
        raise ValueError(f"malformed COSMOS2020 chunk id {chunk_id!r}")
    return low, high


def list_chunks() -> list[Chunk]:
    return [
        Chunk(
            id=f"dec{t:03d}_{t + 1:03d}",
            label=f"dec {t / 10:.1f} to {(t + 1) / 10:.1f} deg",
        )
        for t in range(FIRST_TENTH, LAST_TENTH)
    ]


def query(low: int, high: int) -> str:
    return (
        f"SELECT {', '.join(COLUMNS)} FROM {TABLE} "
        f"WHERE lp_type = 0 AND flag_combined = 0 "
        f"AND dec >= {low / 10:.1f} AND dec < {high / 10:.1f}"
    )


def _fetch_csv(adql: str) -> bytes:
    response = session().post(
        TAP_URL,
        data={"QUERY": adql, "FORMAT": "csv", "MAXREC": 10_000_000},
        timeout=(CONNECT_TIMEOUT, READ_TIMEOUT),
    )
    response.raise_for_status()
    return response.content


def galaxies(csv: bytes) -> pa.Table:
    """The strip's rows, once per `id`, with the radius in arcseconds."""
    types = {name: pa.float64() for name in COLUMNS}
    types["id"] = pa.int64()
    table = pacsv.read_csv(
        io.BytesIO(csv),
        convert_options=pacsv.ConvertOptions(column_types=types),
    )
    missing = set(COLUMNS) - set(table.column_names)
    if missing:
        raise RuntimeError(f"COSMOS2020: TAP response lacks {sorted(missing)}")
    _, first = np.unique(table.column("id").to_numpy(), return_index=True)
    table = table.take(np.sort(first))
    radius = pc.multiply(table.column("flux_radius"), PIXEL_ARCSEC)
    return table.append_column("r_half_arcsec", radius)


def fetch_chunk(chunk_id: str, dest: Path) -> list[Path]:
    low, high = _strip(chunk_id)
    table = galaxies(_fetch_csv(query(low, high)))
    path = ensure_dir(dest) / f"{chunk_id}.parquet"
    pq.write_table(table, path)
    log(f"COSMOS2020 {chunk_id}: {len(table)} galaxies")
    return [path]
