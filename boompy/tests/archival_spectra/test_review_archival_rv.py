import json

from boompy.archival_spectra.diff_spectrum_watchlist import (
    candidate_ids,
)
from boompy.archival_spectra.review_archival_rv import (
    queue_order,
    review_queue,
)


def pair(source, survey, suffix, score):
    return {
        "source_id": source,
        "_id": f"{source}:{survey}:{suffix}",
        "survey": survey,
        "comparison": "same_pipeline",
        "pair_sigma": score,
        "delta_km_s": 60.0,
    }


def test_sensitive_and_vetoed_sources_stay_in_queue():
    boss = [
        {
            "gaia_dr3_source_id": "1",
            "status": "vetoed",
            "reference_sensitive": True,
        },
        {
            "gaia_dr3_source_id": "2",
            "status": "vetoed",
            "reference_sensitive": False,
        },
        {
            "gaia_dr3_source_id": "3",
            "status": "vetoed",
            "reference_sensitive": False,
        },
    ]
    rows = list(review_queue([pair("gaia-dr3:2", "desi", "test", 6.0)], boss))
    assert [r["source_id"] for r in rows] == ["gaia-dr3:1", "gaia-dr3:2"]
    assert rows[0]["review_flags"] == [
        "boss_reference_sensitive",
        "boss_line_veto",
    ]
    assert rows[1]["review_flags"] == ["boss_line_veto"]
    assert rows[0]["supporting_surveys"] == []


def test_rank_and_watchlist_join(tmp_path):
    multi, single = "gaia-dr3:4", "desi:wd:123"
    rows = sorted(
        review_queue(
            [
                pair(single, "desi", "test", 30.0),
                pair(multi, "sdss", "catalog", 8.0),
                pair(multi, "sdss", "direct", 9.0),
                pair(multi, "lamost", "test", 6.0),
            ]
        ),
        key=queue_order,
    )
    assert [r["source_id"] for r in rows] == [multi, single]
    assert rows[0]["supporting_surveys"] == ["lamost", "sdss"]
    assert rows[0]["best_visit_pair_sigma"] == 9.0
    queue = tmp_path / "review.jsonl"
    queue.write_text("".join(json.dumps(r) + "\n" for r in rows))
    assert candidate_ids(queue) == [single, multi]
