import json
from pathlib import Path

import pytest

from boompy.spectra import events

REPO = Path(__file__).resolve().parents[3]


def candidate(**overrides):
    return {
        "exposure_id": "118237:2045",
        "revision": 1,
        "pipeline": "exposure",
        "jd": 2459300.75,
        "ra": 150.1,
        "dec": 2.2,
        "coadd": False,
        "good": True,
        **overrides,
    }


def test_packaged_schema_is_the_repository_schema():
    packaged = json.loads(
        (REPO / "boompy/src/boompy/spectra/alert.avsc").read_text()
    )
    canonical = json.loads(
        (REPO / "schemas/spectra/0.1/boom.spectra.alert.avsc").read_text()
    )
    assert packaged == canonical


def test_events_round_trip_through_the_schema():
    event = events.make_event(
        "desi",
        "DESI-39627835596522040",
        candidate(rv=12.5, rv_err=1.5, gaia_dr3_id=3664684869697065984),
        "test",
        spectrum={
            "wavelength": [5000.0],
            "flux": [1.0],
            "flux_err": None,
            "flux_unit": None,
        },
    )
    decoded = events.decode(events.encode(event))
    assert decoded["candidate"]["gaia_dr3_id"] == "3664684869697065984"
    assert decoded["candidate"]["groups"] == []
    assert decoded["candidate"]["rv"] == pytest.approx(12.5)
    assert decoded["candid"] == event["candid"]


def test_candid_follows_the_entry_and_revision():
    one = events.make_event("DESI", "o", candidate(), "test")
    again = events.make_event("DESI", "o", candidate(), "test")
    revised = events.make_event("DESI", "o", candidate(revision=2), "test")
    other_pipeline = events.make_event(
        "DESI", "o", candidate(pipeline="healpix_coadd"), "test"
    )
    assert one["candid"] == again["candid"]
    assert (
        len({one["candid"], revised["candid"], other_pipeline["candid"]}) == 3
    )
    assert 0 <= one["candid"] < 2**63


def test_non_finite_values_become_null():
    event = events.make_event("DESI", "o", candidate(snr=float("nan")), "test")
    assert event["candidate"]["snr"] is None


@pytest.mark.parametrize(
    "survey, fields",
    [("ZTF", {}), ("DESI", {"jd": None}), ("DESI", {"velocity": 3.0})],
)
def test_malformed_events_are_refused(survey, fields):
    with pytest.raises(ValueError):
        events.make_event(survey, "o", candidate(**fields), "test")


def test_publisher_writes_one_file_per_event(tmp_path):
    publisher = events.Publisher("LAMOST", output_dir=tmp_path)
    event = events.make_event("LAMOST", "o", candidate(), "test")
    publisher.send(event)
    publisher.close()
    (path,) = tmp_path.iterdir()
    assert path.name == f"{event['candid']}.avro"
    assert events.decode(path.read_bytes())["objectId"] == "o"
