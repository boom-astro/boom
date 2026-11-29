import json

import pytest
import responses

from boompy.spectra import events, fritz

URL = "https://fritz.example"


def spectrum(spectrum_id, modified, groups=({"id": 5},)):
    return {
        "id": spectrum_id,
        "obj_id": "ZTF21aaaaaaa",
        "observed_at": "2026-11-28T06:00:00",
        "modified": modified,
        "instrument_name": "SEDMv2",
        "wavelengths": [4000.0, 4001.0],
        "fluxes": [1.0, None],
        "errors": None,
        "units": "erg/s/cm/cm/AA",
        "groups": list(groups),
    }


def test_jd_and_revision():
    assert fritz.jd("1970-01-01T12:00:00") == pytest.approx(2440588.0)
    assert fritz.revision("2026-11-28T06:00:00.000002") > fritz.revision(
        "2026-11-28T06:00:00.000001"
    )


@responses.activate
def test_run_publishes_group_visible_spectra(tmp_path):
    responses.get(
        f"{URL}/api/spectrum",
        json={
            "status": "success",
            "data": [
                spectrum(1, "2026-11-28T07:00:00"),
                spectrum(2, "2026-11-28T08:00:00", groups=()),
                spectrum(
                    3, "2026-11-28T09:00:00", groups=({"id": 5}, {"id": 7})
                ),
            ],
        },
        match=[
            responses.matchers.query_param_matcher(
                {"modifiedAfter": "2026-11-28T00:00:00"}
            )
        ],
    )
    responses.get(
        f"{URL}/api/sources/ZTF21aaaaaaa",
        json={"status": "success", "data": {"ra": 10.5, "dec": -3.25}},
    )

    publisher = events.Publisher("FRITZ", output_dir=tmp_path)
    cursor = fritz.run(
        fritz.Fritz(URL, "token"), publisher, "2026-11-28T00:00:00"
    )

    assert cursor == "2026-11-28T09:00:00"
    published = sorted(
        (events.decode(path.read_bytes()) for path in tmp_path.iterdir()),
        key=lambda event: event["candidate"]["exposure_id"],
    )
    assert [e["candidate"]["exposure_id"] for e in published] == ["1", "3"]
    assert published[1]["candidate"]["groups"] == [5, 7]
    assert published[0]["candidate"]["ra"] == 10.5
    assert published[0]["candidate"]["instrument"] == "SEDMv2"
    assert (
        published[0]["spectrum"]["flux"][1]
        != published[0]["spectrum"]["flux"][1]
    )
    # One position lookup serves every spectrum of the object.
    assert len(responses.calls) == 2


@responses.activate
def test_main_resumes_from_the_state_file(tmp_path, monkeypatch):
    state = tmp_path / "state.json"
    state.write_text(json.dumps({"modified_after": "2026-11-28T10:00:00"}))
    responses.get(
        f"{URL}/api/spectrum",
        json={"status": "success", "data": []},
        match=[
            responses.matchers.query_param_matcher(
                {"modifiedAfter": "2026-11-28T10:00:00"}
            )
        ],
    )
    monkeypatch.setenv("FRITZ_TOKEN", "token")
    fritz.main(
        [
            "--url",
            URL,
            "--state",
            str(state),
            "--output-dir",
            str(tmp_path / "out"),
        ]
    )
    assert json.loads(state.read_text()) == {
        "modified_after": "2026-11-28T10:00:00"
    }
