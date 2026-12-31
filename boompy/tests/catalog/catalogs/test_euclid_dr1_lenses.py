import zipfile

from boompy.catalog.catalogs.euclid_dr1_lenses import (
    COLUMNS,
    MEMBER,
    read_lenses,
)

HEADER = (
    "Unique_Identifier,euclj_name,RA_obj,DEC_obj,Expert_Grade,Expert_Score,"
    "grade_list,Search_campaign,tile,tile_origin,earliest_publication,"
    "earliest_publication_bibcode,NN1_score,NN2_score,NN3_score,NN4_score,"
    "NN5_score,Ensemble_score,SWC_score,SWR_score,Flagged_by_ML,Seen_by_SWC,"
    "Seen_by_SWR,cutout_offset_arcsec,MER_object_id,desi_deflector_specz,"
    "disc_deflector,deflector_axis_ratio,large_system_warning,"
    "id_str_for_cutout"
)


def _row(identifier, grade, mer="", specz="", large="False"):
    return (
        f"{identifier},J043504.089-565824.58,68.767039894,-56.9734972182,"
        f"{grade},2.168,\"['B', 'A']\",Systematic,102013554,Systematic,,,"
        f"0.93,0.18,0.52,0.09,0.93,0.98,0.99,0.66,True,True,True,0.0,{mer},"
        f"{specz},False,,{large},Tile102013554"
    )


def test_lenses_are_kept_and_non_lenses_dropped(tmp_path):
    archive = tmp_path / "lenses.zip"
    rows = [
        _row("L1", "B", mer="-687670398569734972", specz="0.47"),
        _row("L2", "C", large="True"),
        _row("L3", "X"),
    ]
    with zipfile.ZipFile(archive, "w") as z:
        z.writestr(MEMBER, "\n".join([HEADER, *rows]))

    table = read_lenses(archive)

    assert table.column_names == list(COLUMNS)
    assert table["Unique_Identifier"].to_pylist() == ["L1", "L2"]
    assert table["MER_object_id"].to_pylist() == [-687670398569734972, None]
    assert table["desi_deflector_specz"].to_pylist() == [0.47, None]
    assert table["large_system_warning"].to_pylist() == [False, True]
