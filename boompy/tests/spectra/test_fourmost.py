import csv

import pytest

from boompy.spectra import events, fourmost

ROW = {
    "release": "dr0",
    "pipeline": "4GP",
    "spectrograph": "hrs",
    "target_id": "5499118724353186640",
    "exposure_id": "5148464.540",
    "ra": "92.7331",
    "dec": "-55.8574",
    "mjd_utc_mid": "61371.26887788684",
    "exptime_s": "883.35",
    "snr": "41.2",
    "rv_barycentric_km_s": "25.29",
    "rv_error_km_s": "0.4",
    "quality_ok": "1",
    "public": "1",
    "spectrum_url": "https://dataportal.eso.org/dataPortal/file/ADP.example",
    "gaia_dr3_source_id": "5499118728133826944",
}


def write(path, rows):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(ROW))
        writer.writeheader()
        writer.writerows(rows)
    return path


def test_public_visits_become_events(tmp_path):
    (visit,) = fourmost.read_visits(write(tmp_path / "v.csv", [ROW]))
    event = fourmost.spectrum_event(visit, revision=1)
    candidate = event["candidate"]
    assert event["objectId"] == "FOURMOST-5499118724353186640"
    assert candidate["pipeline"] == "hrs:4GP"
    assert candidate["instrument"] == "4MOST HRS"
    assert candidate["jd"] == pytest.approx(61371.26887788684 + 2400000.5)
    assert candidate["rv"] == 25.29 and candidate["good"]
    assert candidate["gaia_dr3_id"] == "5499118728133826944"
    assert candidate["groups"] == []
    assert events.decode(events.encode(event))["candid"] == event["candid"]


@pytest.mark.parametrize(
    "change",
    [
        {"public": "0"},
        {"spectrograph": "mrs"},
        {"rv_error_km_s": "0"},
        {"spectrum_url": "http://dataportal.eso.org/x"},
        {"quality_ok": "yes"},
    ],
)
def test_one_bad_row_refuses_the_export(tmp_path, change):
    path = write(tmp_path / "v.csv", [ROW, {**ROW, **change}])
    with pytest.raises(ValueError, match="v.csv:3"):
        fourmost.read_visits(path)


def test_main_publishes_each_visit_once(tmp_path):
    export = write(tmp_path / "v.csv", [ROW])
    args = ["--export", str(export), "--seen", str(tmp_path / "seen.sqlite")]
    fourmost.main(
        args + ["--revision", "1", "--output-dir", str(tmp_path / "a")]
    )
    fourmost.main(
        args + ["--revision", "2", "--output-dir", str(tmp_path / "b")]
    )
    assert len(list((tmp_path / "a").iterdir())) == 1
    assert not (tmp_path / "b").exists() or not list((tmp_path / "b").iterdir())
