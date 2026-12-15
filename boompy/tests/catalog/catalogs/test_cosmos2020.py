"""COSMOS2020: strip chunks, the TAP query, and deduplication of repeated rows."""

import pyarrow.parquet as pq
import pytest

from boompy.catalog.catalogs import cosmos2020

HEADER = ",".join(cosmos2020.COLUMNS)
CSV = (
    HEADER + "\n"
    "430530,150.194640,1.834134,0.7332,0.5130,0.8707,8.063,-0.839,25.8322,25.1202,5.12480\n"
    "430531,150.195117,1.834407,1.8031,1.4015,2.2575,8.419,-0.353,27.9450,26.5310,3.40749\n"
    # IRSA's table repeats some rows.
    "430530,150.194640,1.834134,0.7332,0.5130,0.8707,8.063,-0.839,25.8322,25.1202,5.12480\n"
    # A missing magnitude stays missing.
    "430532,149.516380,1.834301,2.3666,1.9643,2.7127,9.242,0.363,,25.1307,3.50039\n"
)


def test_strips_cover_the_footprint_with_stable_ids():
    chunks = cosmos2020.list_chunks()
    assert [c.id for c in chunks][:2] == ["dec015_016", "dec016_017"]
    assert chunks[-1].id == "dec028_029"
    assert len(chunks) == 14


def test_query_keeps_clean_galaxies_in_one_strip():
    q = cosmos2020.query(18, 19)
    assert "FROM cosmos2020c" in q
    assert "lp_type = 0 AND flag_combined = 0" in q
    assert "dec >= 1.8 AND dec < 1.9" in q


@pytest.mark.parametrize(
    "bad", ["dec015_017", "dec010_011", "strip15", "dec015"]
)
def test_malformed_chunk_ids_are_rejected(bad):
    with pytest.raises(ValueError):
        cosmos2020._strip(bad)


def test_repeated_rows_are_kept_once_with_the_radius_in_arcsec(
    monkeypatch, tmp_path
):
    queries = []

    def fake(adql):
        queries.append(adql)
        return CSV.encode()

    monkeypatch.setattr(cosmos2020, "_fetch_csv", fake)
    [path] = cosmos2020.fetch_chunk("dec018_019", tmp_path)
    rows = pq.read_table(path).to_pylist()
    assert [r["id"] for r in rows] == [430530, 430531, 430532]
    assert rows[0]["r_half_arcsec"] == pytest.approx(5.12480 * 0.15)
    assert rows[2]["hsc_i_mag_auto"] is None
    assert "dec >= 1.8" in queries[0]


def test_a_response_missing_columns_fails(monkeypatch):
    with pytest.raises(RuntimeError, match="lacks"):
        cosmos2020.galaxies(b"id,ra,dec\n1,150.0,2.0\n")
