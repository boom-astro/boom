import io
import zipfile

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
import responses

from boompy.catalog.catalogs import scope

#: Exact column order from Zenodo record 20057104 (`field_249.parquet`).
PUBLISHED_HEADER = (
    "_id,Gaia_EDR3___id,AllWISE___id,PS1_DR1___id,ra,dec,period,"
    "field,ccd,quad,filter,"
    "sin_dnn,rscvn_dnn,emsms_dnn,ea_dnn,rrlyr_dnn,el_dnn,saw_dnn,bogus_dnn,"
    "wuma_dnn,e_dnn,yso_dnn,ceph_dnn,cv_dnn,srv_dnn,fla_dnn,blyr_dnn,wp_dnn,"
    "eb_dnn,blher_dnn,hp_dnn,ext_dnn,dip_dnn,rrab_dnn,vnv_dnn,pnp_dnn,"
    "wvir_dnn,dp_dnn,bright_dnn,ceph2_dnn,dscu_dnn,bis_dnn,osarg_dnn,"
    "rrblz_dnn,i_dnn,puls_dnn,mp_dnn,rrc_dnn,mir_dnn,agn_dnn,longt_dnn,"
    "blend_dnn,ew_dnn,lpv_dnn,rrd_dnn,"
    "rrd_xgb,wvir_xgb,dp_xgb,blher_xgb,lpv_xgb,agn_xgb,dscu_xgb,puls_xgb,"
    "rrc_xgb,mir_xgb,e_xgb,rscvn_xgb,rrlyr_xgb,bis_xgb,emsms_xgb,mp_xgb,"
    "ew_xgb,bogus_xgb,ea_xgb,vnv_xgb,pnp_xgb,longt_xgb,dip_xgb,cv_xgb,"
    "blend_xgb,ext_xgb,wuma_xgb,srv_xgb,fla_xgb,bright_xgb,el_xgb,ceph_xgb,"
    "eb_xgb,wp_xgb,hp_xgb,i_xgb,blyr_xgb,yso_xgb,saw_xgb,ceph2_xgb,rrab_xgb,"
    "sin_xgb,osarg_xgb,rrblz_xgb"
)

DEFAULTS = {
    "ra": 25.5850811,
    "dec": -29.602603,
    "period": 0.04339247,
    "field": 245.0,
    "ccd": 10.0,
    "quad": 1.0,
    "filter": 1.0,
}
META = ("field", "ccd", "quad", "filter")


def _parquet_bytes(rows: list[dict], int_meta: bool = False) -> bytes:
    columns = {}
    for col in PUBLISHED_HEADER.split(","):
        if col in scope.INT_COLUMNS:
            typ, default = pa.int64(), 0
        elif int_meta and col in META:
            typ, default = pa.int64(), int(DEFAULTS[col])
        else:
            typ, default = pa.float64(), DEFAULTS.get(col, 0.0)
        columns[col] = pa.array([r.get(col, default) for r in rows], type=typ)
    buf = io.BytesIO()
    pq.write_table(pa.table(columns), buf)
    return buf.getvalue()


def test_columns_match_the_published_header_exactly():
    published = PUBLISHED_HEADER.split(",")
    assert len(published) == 99
    assert set(scope.COLUMNS) == set(published)
    assert len(scope.COLUMNS) == len(published)


@responses.activate
def test_list_chunks_selects_only_field_archives_in_order():
    responses.add(
        responses.GET,
        scope.RECORD_URL,
        json={
            "files": [
                {"key": "02_01_fields.zip", "size": 20},
                {"key": "training_set.parquet", "size": 30},
                {"key": "fields.json", "size": 10},
                {"key": "trained_dnn_models_tf215.zip", "size": 40},
                {"key": "01_00_fields.zip", "size": 15},
                {"key": "../escape_fields.zip", "size": 5},
            ]
        },
    )

    chunks = scope.list_chunks()
    assert [c.id for c in chunks] == ["01_00_fields.zip", "02_01_fields.zip"]


def test_fetch_chunk_rejects_invalid_chunk_ids(tmp_path):
    with pytest.raises(ValueError, match="invalid SCoPe chunk id"):
        scope.fetch_chunk("../01_00_fields.zip", tmp_path)
    with pytest.raises(ValueError, match="invalid SCoPe chunk id"):
        scope.fetch_chunk("training_set.parquet", tmp_path)


@responses.activate
def test_fetch_chunk_converts_fields_and_drops_partial_rows(tmp_path):
    chunk_id = "03_02_fields.zip"
    archive = tmp_path / chunk_id
    folder = "Users/danielwarshofsky/Zenodo/03_02_fields/"

    float_meta = _parquet_bytes(
        [
            {
                "_id": 10245001000003,
                "Gaia_EDR3___id": 5023215495374808192,
                "vnv_dnn": 0.93,
                "vnv_xgb": 0.87,
                "filter": 2.0,
            },
            {"_id": 10245001000004, "period": None, "field": None},
            {"_id": 10245001000005, "vnv_xgb": None},
        ]
    )
    int_meta = _parquet_bytes(
        [
            {
                "_id": 10295001000000,
                "field": 295,
                "ccd": 3,
                "quad": 4,
                "filter": 3,
                "eb_dnn": 0.65,
            }
        ],
        int_meta=True,
    )

    with zipfile.ZipFile(archive, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(folder, "")
        zf.writestr(folder + "field_245.parquet", float_meta)
        zf.writestr(folder + "field_295.parquet", int_meta)

    body = archive.read_bytes()
    url = f"{scope.RECORD_URL}/files/{chunk_id}/content"
    responses.add(
        responses.HEAD, url, headers={"content-length": str(len(body))}
    )
    responses.add(responses.GET, url, body=body)

    dl = tmp_path / "dl"
    outputs = scope.fetch_chunk(chunk_id, dl)

    assert [p.name for p in outputs] == [
        "field_245.parquet",
        "field_295.parquet",
    ]
    assert sorted(p.name for p in dl.iterdir()) == [
        "field_245.parquet",
        "field_295.parquet",
    ]

    t245 = pq.read_table(outputs[0])
    assert t245.schema.names == list(scope.COLUMNS)
    assert t245.column("_id").to_pylist() == [10245001000003, 10245001000004]
    assert t245.column("Gaia_EDR3___id")[0].as_py() == 5023215495374808192
    assert t245.column("vnv_dnn")[0].as_py() == pytest.approx(0.93)
    assert t245.column("vnv_xgb")[0].as_py() == pytest.approx(0.87)
    assert t245.column("period")[1].as_py() is None
    assert t245.column("field").to_pylist() == [245.0, None]

    t295 = pq.read_table(outputs[1])
    assert t295.num_rows == 1
    assert t295.column("field")[0].as_py() == 295.0
    assert t295.column("filter")[0].as_py() == 3.0
    assert t295.column("eb_dnn")[0].as_py() == pytest.approx(0.65)
