"""COSMOS-Web: row-slice chunks of the staged two-extension master catalog, and
the clean-galaxy cut."""

import numpy as np
import pyarrow.parquet as pq
import pytest
from astropy.io import fits

from boompy.catalog.catalogs import cosmos_web

#: (type, warn_flag, flag_star_hsc, zpdf_med) per row; only rows 0 and 4 pass.
ROWS = [
    (0, 0, 0, 1.2),
    (1, 0, 0, 0.0),
    (0, 3, 0, 0.8),
    (0, 0, 1, 0.5),
    (0, 0, 0, 2.4),
]


@pytest.fixture
def staged(tmp_path, monkeypatch):
    monkeypatch.setenv("BOOM_CATALOG_DATA_PATH", str(tmp_path))
    monkeypatch.setattr(cosmos_web, "ROWS_PER_CHUNK", 3)
    n = len(ROWS)
    phot = {
        "id": np.arange(1, n + 1, dtype=">i8"),
        "ra": np.full(n, 150.1),
        "dec": np.full(n, 2.2),
        "radius_sersic": np.full(n, 0.4 / 3600.0),
        "axratio_sersic": np.full(n, 0.25),
        "mag_model_f277w": np.full(n, 25.0),
        "mag_model_f444w": np.full(n, 24.5),
        "warn_flag": np.array([r[1] for r in ROWS], dtype=">i2"),
        "flag_star_hsc": np.array([r[2] for r in ROWS], dtype=">i2"),
    }
    lephare = {
        "zfinal": np.array([r[3] for r in ROWS]),
        "zpdf_med": np.array([r[3] for r in ROWS]),
        "zpdf_l68": np.array([r[3] - 0.1 for r in ROWS]),
        "zpdf_u68": np.array([r[3] + 0.1 for r in ROWS]),
        "type": np.array([r[0] for r in ROWS], dtype=">i2"),
        "mass_med": np.full(n, 9.5),
        "sfr_med": np.full(n, 0.3),
    }

    formats = {"i": {2: "I", 8: "K"}, "f": {8: "D"}}

    def hdu(columns, name):
        cols = [
            fits.Column(
                name=k, array=v, format=formats[v.dtype.kind][v.dtype.itemsize]
            )
            for k, v in columns.items()
        ]
        return fits.BinTableHDU.from_columns(cols, name=name)

    path = cosmos_web.staged_file()
    path.parent.mkdir(parents=True)
    fits.HDUList(
        [
            fits.PrimaryHDU(),
            hdu(phot, "PHOTOMETRY HOTCOLD AND SE++"),
            hdu(lephare, "LEPHARE"),
        ]
    ).writeto(path)
    return path


def test_chunks_are_row_slices(staged):
    assert [c.id for c in cosmos_web.list_chunks()] == [
        "rows0000000_0000003",
        "rows0000003_0000005",
    ]


def test_only_clean_galaxies_are_kept_with_a_circularised_radius(
    staged, tmp_path
):
    rows = []
    for chunk in cosmos_web.list_chunks():
        [path] = cosmos_web.fetch_chunk(chunk.id, tmp_path / "out")
        rows += pq.read_table(path).to_pylist()
    assert [r["id"] for r in rows] == [1, 5]
    assert rows[0]["radius_sersic_arcsec"] == pytest.approx(0.4)
    assert rows[0]["r_half_arcsec"] == pytest.approx(0.2)
    assert rows[1]["zpdf_med"] == pytest.approx(2.4)
    assert "warn_flag" not in rows[0] and "type" not in rows[0]


def test_a_missing_staged_file_says_where_to_put_it(tmp_path, monkeypatch):
    monkeypatch.setenv("BOOM_CATALOG_DATA_PATH", str(tmp_path))
    with pytest.raises(RuntimeError, match="Stage"):
        cosmos_web.list_chunks()


def test_rows_outside_the_file_are_refused(staged):
    with pytest.raises(ValueError):
        cosmos_web.galaxies(3, 9)
