"""Gaia DR4 XP stellar parameters (All The Stars v0.7A): row-group listing,
range slicing, column projection and `gs_found` filtering on a synthetic file
with all 100 published columns."""

from io import BytesIO

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import responses

from boompy.catalog.catalogs import gaia_dr4_xp_params as catalog

#: All 100 columns of `gaiadr4_xgb_v0.7A_r4.parquet`, in file order.
PUBLISHED: dict[str, pa.DataType] = {
    "source_id": pa.int64(),
    "dr3_source_id": pa.int64(),
    "ra": pa.float64(),
    "dec": pa.float64(),
    "l": pa.float32(),
    "b": pa.float32(),
    "phot_g_mean_mag": pa.float32(),
    "bp_rp": pa.float32(),
    "parallax": pa.float32(),
    "parallax_error": pa.float32(),
    "ruwe": pa.float32(),
    "teff": pa.float32(),
    "logg": pa.float32(),
    "mh": pa.float32(),
    "teff_cool": pa.float32(),
    "logg_cool": pa.float32(),
    "mh_cool": pa.float32(),
    "teff_cool_std": pa.float32(),
    "logg_cool_std": pa.float32(),
    "mh_cool_std": pa.float32(),
    "teff_std": pa.float32(),
    "logg_std": pa.float32(),
    "teff_sigma": pa.float32(),
    "logg_sigma": pa.float32(),
    "mh_sigma": pa.float32(),
    "teff_hot": pa.float32(),
    "logg_hot": pa.float32(),
    "teff_hot_std": pa.float32(),
    "logg_hot_std": pa.float32(),
    "w_hot": pa.float32(),
    "teff_ob": pa.float32(),
    "logg_ob": pa.float32(),
    "av_ob": pa.float32(),
    "rv_ob": pa.float32(),
    "hot_branch": pa.bool_(),
    "s1_oof": pa.bool_(),
    "wise_used": pa.bool_(),
    "tmass_used": pa.bool_(),
    "ebv3d_gt05": pa.bool_(),
    "phot_variable": pa.bool_(),
    "gs_found": pa.bool_(),
    "vclass": pa.string(),
    "phot_variable_flag": pa.string(),
    "phot_variable_score": pa.float32(),
    "wsrc": pa.int8(),
    "n_nan": pa.int16(),
    "p_qso": pa.float32(),
    "qso": pa.bool_(),
    "p_yso": pa.float32(),
    "yso_flag": pa.bool_(),
    "s2_teff": pa.float32(),
    "s2_teff_tier": pa.int8(),
    "s2_logg": pa.float32(),
    "s2_logg_tier": pa.int8(),
    "s2_mh": pa.float32(),
    "s2_mh_tier": pa.int8(),
    "s2_alpha_m": pa.float32(),
    "s2_alpha_m_tier": pa.int8(),
    "s2_c_m": pa.float32(),
    "s2_c_m_tier": pa.int8(),
    "s2_n_m": pa.float32(),
    "s2_n_m_tier": pa.int8(),
    "w1mpro_pm": pa.float32(),
    "w2mpro_pm": pa.float32(),
    "j_m": pa.float32(),
    "h_m": pa.float32(),
    "ks_m": pa.float32(),
    "ebv_sfd": pa.float32(),
    "ebvm2_d0": pa.float32(),
    "s2_teff_std": pa.float32(),
    "s2_teff_sigma": pa.float32(),
    "s2_teff_oof": pa.bool_(),
    "s2_logg_std": pa.float32(),
    "s2_logg_sigma": pa.float32(),
    "s2_logg_oof": pa.bool_(),
    "s2_mh_std": pa.float32(),
    "s2_mh_sigma": pa.float32(),
    "s2_mh_oof": pa.bool_(),
    "s2_alpha_m_std": pa.float32(),
    "s2_alpha_m_sigma": pa.float32(),
    "s2_alpha_m_oof": pa.bool_(),
    "s2_c_m_std": pa.float32(),
    "s2_c_m_sigma": pa.float32(),
    "s2_c_m_oof": pa.bool_(),
    "s2_n_m_std": pa.float32(),
    "s2_n_m_sigma": pa.float32(),
    "s2_n_m_oof": pa.bool_(),
    "c_star": pa.float32(),
    "c_star_z": pa.float32(),
    "c_star_z_pop": pa.float32(),
    "xp_blend_frac": pa.float32(),
    "xp_contam_frac": pa.float32(),
    "c_star_valid": pa.bool_(),
    "c_star_clean": pa.bool_(),
    "in_training": pa.int8(),
    "in_training_src": pa.dictionary(pa.int32(), pa.string()),
    "p_wd": pa.float32(),
    "wd_class": pa.dictionary(pa.int8(), pa.string()),
    "cool_dwarf_z": pa.float32(),
    "cool_dwarf_flag": pa.bool_(),
}

#: Two row groups of two rows each: a cool star, a `gs_found == False` row
#: (dropped), a DA white dwarf with no DR3 match, and a hot OB star.
ROWS = [
    {
        "source_id": 4295806720,
        "dr3_source_id": 4295806720,
        "ra": 44.99616,
        "dec": 0.00561,
        "phot_g_mean_mag": 14.147,
        "teff": 4724.6875,
        "logg": 4.5728,
        "mh": -0.2039,
        "s2_teff_tier": 1,
        "s2_mh_tier": 1,
        "gs_found": True,
        "hot_branch": False,
        "wd_class": "NOT_WD",
        "vclass": "SOLARLIKE",
    },
    {
        "source_id": 9999999999,
        "dr3_source_id": -1,
        "ra": 10.0,
        "dec": -5.0,
        "teff": float("nan"),
        "gs_found": False,
        "wd_class": None,
        "vclass": None,
    },
    {
        "source_id": 34361129088,
        "dr3_source_id": -1,
        "ra": 45.00433,
        "dec": 0.02106,
        "phot_g_mean_mag": 17.6,
        "teff": 14200.0,
        "logg": 7.9,
        "mh": float("nan"),
        "s2_teff_tier": 3,
        "gs_found": True,
        "hot_branch": True,
        "p_wd": 0.98,
        "wd_class": "DA",
        "vclass": None,
    },
    {
        "source_id": 38655544960,
        "dr3_source_id": 38655544960,
        "ra": 45.00499,
        "dec": 0.01989,
        "phot_g_mean_mag": 11.2,
        "teff": 18500.0,
        "logg": 3.9,
        "mh": float("nan"),
        "teff_ob": 18750.0,
        "logg_ob": 3.95,
        "av_ob": 0.42,
        "rv_ob": 3.1,
        "gs_found": True,
        "hot_branch": True,
        "wd_class": "NOT_WD",
        "vclass": None,
    },
]


def _default_value(dtype: pa.DataType):
    if pa.types.is_boolean(dtype):
        return False
    if pa.types.is_integer(dtype):
        return 1
    if pa.types.is_floating(dtype):
        return 0.5
    if pa.types.is_dictionary(dtype):
        return "NOT_WD"
    return "x"


def _parquet_bytes(
    row_group_size: int = 2,
    rows: list[dict] | None = None,
    compression: str = "snappy",
    use_dictionary: bool = True,
) -> bytes:
    src = ROWS if rows is None else rows
    arrays = []
    for name, dtype in PUBLISHED.items():
        default = _default_value(dtype)
        vals = [row[name] if name in row else default for row in src]
        if pa.types.is_dictionary(dtype):
            arr = pa.array(vals, type=pa.string()).cast(dtype)
        else:
            arr = pa.array(vals, type=dtype)
        arrays.append(arr)
    table = pa.Table.from_arrays(arrays, names=list(PUBLISHED))
    out = BytesIO()
    pq.write_table(
        table,
        out,
        row_group_size=row_group_size,
        compression=compression,
        use_dictionary=use_dictionary,
    )
    return out.getvalue()


def _serve(blob: bytes):
    responses.add(
        responses.HEAD,
        catalog.FILE_URL,
        status=200,
        headers={"Content-Length": str(len(blob))},
    )

    def callback(request):
        first, last = request.headers["Range"].removeprefix("bytes=").split("-")
        first, last = int(first), min(int(last), len(blob) - 1)
        headers = {"Content-Range": f"bytes {first}-{last}/{len(blob)}"}
        return 206, headers, blob[first : last + 1]

    responses.add_callback(responses.GET, catalog.FILE_URL, callback=callback)


def test_published_columns_cover_the_projection():
    assert len(PUBLISHED) == 100
    assert set(catalog.READ_COLUMNS) <= set(PUBLISHED)
    assert "gs_found" not in catalog.COLUMNS


@responses.activate
def test_chunks_are_row_groups():
    _serve(_parquet_bytes(row_group_size=2))
    chunks = catalog.list_chunks()
    assert [c.id for c in chunks] == ["rg-000", "rg-001"]
    assert chunks[0].label == "row group 0 (2 rows)"
    assert chunks[1].label == "row group 1 (2 rows)"


@responses.activate
def test_fetch_chunk_projects_and_drops_missing_gaia_source(tmp_path):
    _serve(_parquet_bytes(row_group_size=2))
    [path] = catalog.fetch_chunk("rg-000", tmp_path)
    assert path.name == "rg-000.parquet"
    assert [p.name for p in tmp_path.iterdir()] == [path.name]

    table = pq.read_table(path)
    assert table.schema == catalog.SCHEMA
    assert table.column("source_id").to_pylist() == [4295806720]
    assert table.column("vclass").to_pylist() == ["SOLARLIKE"]
    assert table.column("wd_class").to_pylist() == ["NOT_WD"]


@responses.activate
def test_second_row_group_fetches_its_own_slice(tmp_path):
    _serve(_parquet_bytes(row_group_size=2))
    [path] = catalog.fetch_chunk("rg-001", tmp_path)

    table = pq.read_table(path)
    assert table.column("source_id").to_pylist() == [34361129088, 38655544960]
    assert table.column("wd_class").to_pylist() == ["DA", "NOT_WD"]
    assert table.column("teff_ob").to_pylist()[1] == pytest.approx(18750.0)


@responses.activate
def test_sparse_slice_reads_row_group_outside_footer_tail(tmp_path):
    # Make each row group exceed the 64 KiB tail window so rg-000 is served
    # strictly from the downloaded slice, matching the 36 GB Zenodo layout.
    many_rows = [
        {**ROWS[i % len(ROWS)], "source_id": 1000 + i} for i in range(600)
    ]
    blob = _parquet_bytes(
        row_group_size=300,
        rows=many_rows,
        compression="NONE",
        use_dictionary=False,
    )
    assert len(blob) > catalog.FOOTER_TAIL_BYTES * 2
    _serve(blob)
    [path] = catalog.fetch_chunk("rg-000", tmp_path)

    table = pq.read_table(path)
    # 1 in every 4 rows has gs_found == False and is dropped.
    assert table.num_rows == 225
    assert table.column("source_id").to_pylist()[0] == 1000


@responses.activate
def test_out_of_range_row_group_fails(tmp_path):
    _serve(_parquet_bytes(row_group_size=2))
    with pytest.raises(RuntimeError, match="has no rg-002"):
        catalog.fetch_chunk("rg-002", tmp_path)


def test_malformed_chunk_id_is_refused(tmp_path):
    with pytest.raises(ValueError, match="malformed"):
        catalog.fetch_chunk("../rg-000", tmp_path)
