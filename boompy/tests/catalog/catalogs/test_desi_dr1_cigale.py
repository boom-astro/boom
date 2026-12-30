"""DESI DR1 CIGALE: the projection, the failed-fit cut and the row slices, on a
synthetic file laid out like IronPhysProp_v1.2.fits."""

from io import BytesIO

import numpy as np
import pyarrow.parquet as pq
import responses
from astropy.io import fits

from boompy.catalog import _fits_slices as slices
from boompy.catalog.catalogs import desi_dr1_cigale
from boompy.catalog.catalogs.desi_dr1_cigale import COLUMNS, HEADER_BYTES, LABEL

#: Every column of IronPhysProp_v1.2.fits, with its published format.
PUBLISHED = {
    "TARGETID": "K",
    "SURVEY": "7A",
    "PROGRAM": "7A",
    "HEALPIX": "J",
    "SPECTYPE": "7A",
    "RA": "D",
    "DEC": "D",
    "RELEASE": "I",
    "Z": "D",
    "CHI2": "D",
    "LOGM": "D",
    "LOGM_ERR": "D",
    "LOGSFR": "D",
    "LOGSFR_ERR": "D",
    "AGNLUM": "D",
    "AGNFRAC": "D",
    "AGNPSY": "D",
    "LNU_U": "D",
    "LNU_G": "D",
    "LNU_R": "D",
    "LNU_I": "D",
    "LNU_Z": "D",
    "NUVR": "D",
    "RK": "D",
    "UV": "D",
    "VJ": "D",
    "GR": "D",
    "LNU_U_ERR": "D",
    "LNU_G_ERR": "D",
    "LNU_R_ERR": "D",
    "LNU_I_ERR": "D",
    "LNU_Z_ERR": "D",
    "NUVR_ERR": "D",
    "RK_ERR": "D",
    "UV_ERR": "D",
    "VJ_ERR": "D",
    "GR_ERR": "D",
    "FLAG_MASSPDF": "D",
    "FLAG_SFRPDF": "D",
    "FLAGOPTICAL": "K",
    "FLAGINFRARED": "K",
    "FLUX_G": "E",
    "FLUX_R": "E",
    "FLUX_Z": "E",
    "FLUX_W1": "E",
    "FLUX_W2": "E",
    "FLUX_W3": "E",
    "FLUX_W4": "E",
    "FLUX_IVAR_G": "E",
    "FLUX_IVAR_R": "E",
    "FLUX_IVAR_Z": "E",
    "FLUX_IVAR_W1": "E",
    "FLUX_IVAR_W2": "E",
    "FLUX_IVAR_W3": "E",
    "FLUX_IVAR_W4": "E",
    "MW_TRANSMISSION_G": "E",
    "MW_TRANSMISSION_R": "E",
    "MW_TRANSMISSION_Z": "E",
    "MW_TRANSMISSION_W1": "E",
    "MW_TRANSMISSION_W2": "E",
    "MW_TRANSMISSION_W3": "E",
    "MW_TRANSMISSION_W4": "E",
    "SNR_R": "E",
    "SNR_G": "E",
    "SNR_Z": "E",
    "SNR_W1": "E",
    "SNR_W2": "E",
    "SNR_W3": "E",
    "SNR_W4": "E",
}

#: Rows of the published file: a fit at z 0.76, a QSO, then the two ways a fit
#: fails (LOGM = LOGSFR = 0, and -99 throughout).
ROWS = [
    {
        "TARGETID": 39627357526427438,
        "SPECTYPE": "GALAXY",
        "RA": 51.21325,
        "DEC": -18.07232,
        "Z": 0.75651,
        "LOGM": 10.78776,
        "LOGSFR": 1.81627,
        "FLAG_MASSPDF": 1.07714,
        "FLAGOPTICAL": 3,
    },
    {
        "TARGETID": 39627397439430768,
        "SPECTYPE": "QSO",
        "RA": 18.71494,
        "DEC": -16.33563,
        "Z": 1.55905,
        "LOGM": 10.41529,
        "LOGSFR": 1.70507,
        "FLAG_MASSPDF": 1.38271,
        "FLAGOPTICAL": 3,
    },
    {
        "TARGETID": 39627340409476147,
        "SPECTYPE": "GALAXY",
        "RA": 57.59981,
        "DEC": -18.69922,
        "Z": 0.91796,
        "LOGM": 0.0,
        "LOGSFR": 0.0,
        "FLAG_MASSPDF": 2.9e9,
        "FLAGOPTICAL": 3,
    },
    {
        "TARGETID": 2305843014876008698,
        "SPECTYPE": "GALAXY",
        "RA": 169.26434,
        "DEC": 36.14130,
        "Z": 0.02538,
        "LOGM": -99.0,
        "LOGSFR": -99.0,
        "FLAG_MASSPDF": -99.0,
        "FLAGOPTICAL": 0,
    },
]


def _file() -> bytes:
    columns = []
    for name, fmt in PUBLISHED.items():
        values = [row.get(name) for row in ROWS]
        if fmt.endswith("A"):
            array = np.array(["main" if v is None else v for v in values])
        elif fmt in ("K", "J", "I"):
            array = np.array([1 if v is None else v for v in values])
        else:
            array = np.array([0.5 if v is None else v for v in values])
        columns.append(fits.Column(name=name, format=fmt, array=array))
    out = BytesIO()
    hdu = fits.BinTableHDU.from_columns(columns, name="DATA")
    fits.HDUList([fits.PrimaryHDU(), hdu]).writeto(out)
    return out.getvalue()


def _serve(blob: bytes):
    def callback(request):
        first, last = request.headers["Range"].removeprefix("bytes=").split("-")
        first, last = int(first), min(int(last), len(blob) - 1)
        headers = {"Content-Range": f"bytes {first}-{last}/{len(blob)}"}
        return 206, headers, blob[first : last + 1]

    responses.add_callback(
        responses.GET, desi_dr1_cigale.URL, callback=callback
    )


def test_the_projection_only_names_published_columns():
    unknown = set(COLUMNS) - set(PUBLISHED)
    assert not unknown, f"the CIGALE VAC has no columns {unknown}"


def test_the_synthetic_rows_are_as_wide_as_the_published_ones():
    header, _ = slices.table_header(_file(), COLUMNS, LABEL)
    assert header["NAXIS1"] == 427


def test_the_header_request_covers_both_headers():
    _, start = slices.table_header(_file(), COLUMNS, LABEL)
    assert start <= HEADER_BYTES


@responses.activate
def test_chunks_are_fixed_slices_of_rows(monkeypatch):
    monkeypatch.setattr(desi_dr1_cigale, "ROWS_PER_CHUNK", 3)
    _serve(_file())
    chunks = desi_dr1_cigale.list_chunks()
    assert [c.id for c in chunks] == ["rows-000000000", "rows-000000003"]
    assert chunks[-1].label == "rows 3 to 3"


@responses.activate
def test_a_chunk_keeps_its_fitted_rows(tmp_path, monkeypatch):
    monkeypatch.setattr(desi_dr1_cigale, "ROWS_PER_CHUNK", 3)
    _serve(_file())
    [path] = desi_dr1_cigale.fetch_chunk("rows-000000000", tmp_path)

    table = pq.read_table(path)
    assert table.column_names == COLUMNS
    assert table.column("TARGETID").to_pylist() == [
        39627357526427438,
        39627397439430768,
    ]
    assert table.column("SPECTYPE").to_pylist() == ["GALAXY", "QSO"]
    assert table.column("LOGM").to_pylist() == [10.78776, 10.41529]
    assert [p.name for p in tmp_path.iterdir()] == [path.name]


@responses.activate
def test_a_chunk_of_failed_fits_is_empty(tmp_path, monkeypatch):
    monkeypatch.setattr(desi_dr1_cigale, "ROWS_PER_CHUNK", 3)
    _serve(_file())
    [path] = desi_dr1_cigale.fetch_chunk("rows-000000003", tmp_path)
    assert pq.read_table(path).num_rows == 0
