import json

import pytest
import requests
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
def test_poll_publishes_group_visible_spectra(tmp_path):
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
                {
                    "modifiedAfter": "2026-11-28T00:00:00",
                    "modifiedBefore": "2026-11-29T00:00:00",
                }
            )
        ],
    )
    responses.get(
        f"{URL}/api/sources/ZTF21aaaaaaa",
        json={"status": "success", "data": {"ra": 10.5, "dec": -3.25}},
    )

    publisher = events.Publisher("FRITZ", output_dir=tmp_path)
    state = {"modified_after": "2026-11-28T00:00:00", "published": {}}
    fritz.poll(
        fritz.Fritz(URL, "token"),
        publisher,
        state,
        fritz._utc("2026-11-29T00:00:00"),
    )

    assert state["modified_after"] == "2026-11-29T00:00:00"
    assert sorted(state["published"]) == ["1", "3"]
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
def test_a_failed_position_lookup_stops_the_poll(tmp_path):
    responses.get(
        f"{URL}/api/spectrum",
        json={
            "status": "success",
            "data": [spectrum(1, "2026-11-28T07:00:00")],
        },
    )
    responses.get(f"{URL}/api/sources/ZTF21aaaaaaa", status=502)

    state = {"modified_after": "2026-11-28T00:00:00", "published": {}}
    with pytest.raises(requests.HTTPError):
        fritz.poll(
            fritz.Fritz(URL, "token"),
            events.Publisher("FRITZ", output_dir=tmp_path),
            state,
            fritz._utc("2026-11-29T00:00:00"),
        )
    assert state["modified_after"] == "2026-11-28T00:00:00"


@responses.activate
def test_reconcile_follows_group_changes(tmp_path):
    fritz_api = fritz.Fritz(URL, "token")
    state = {"modified_after": "2026-11-28T00:00:00", "published": {}}
    responses.get(
        f"{URL}/api/sources/ZTF21aaaaaaa",
        json={"status": "success", "data": {"ra": 10.5, "dec": -3.25}},
    )
    for spectrum_id in (1, 2):
        fritz.publish(
            fritz_api,
            events.Publisher("FRITZ", output_dir=tmp_path / "poll"),
            state,
            spectrum(spectrum_id, "2026-11-28T07:00:00"),
        )
    held = state["published"]["1"]["candidate"]["revision"]

    # Spectrum 1 is shared with group 7 too, and spectrum 2 with no group any more.
    responses.get(
        f"{URL}/api/groups",
        json={
            "status": "success",
            "data": {"user_accessible_groups": [{"id": 5}, {"id": 7}]},
        },
    )
    for group_id in (5, 7):
        responses.get(
            f"{URL}/api/spectrum",
            json={"status": "success", "data": [{"id": 1}]},
            match=[
                responses.matchers.query_param_matcher(
                    {"groupIDs": str(group_id), "minimalPayload": "true"}
                )
            ],
        )
    responses.get(
        f"{URL}/api/spectrum/1",
        json={
            "status": "success",
            "data": spectrum(
                1, "2026-11-28T07:00:00", groups=({"id": 5}, {"id": 7})
            ),
        },
    )

    out = tmp_path / "reconcile"
    fritz.reconcile(fritz_api, events.Publisher("FRITZ", output_dir=out), state)

    published = {
        event["candidate"]["exposure_id"]: event["candidate"]
        for event in (
            events.decode(path.read_bytes()) for path in out.iterdir()
        )
    }
    assert published["1"]["groups"] == [5, 7]
    assert published["1"]["revision"] == held + 1
    assert published["2"]["groups"] == []
    assert state["visible"] == {"1": [5, 7]}


@responses.activate
def test_main_resumes_from_the_state_file(tmp_path, monkeypatch):
    state = tmp_path / "state.json"
    state.write_text(json.dumps({"modified_after": "2026-11-28T10:00:00"}))
    responses.get(
        f"{URL}/api/spectrum",
        json={"status": "success", "data": []},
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
    assert responses.calls[0].request.params == {
        "modifiedAfter": "2026-11-28T10:00:00",
        "modifiedBefore": "2026-11-29T10:00:00",
    }
    saved = json.loads(state.read_text())
    assert saved["modified_after"] > "2026-11-28T10:00:00"
    assert saved["published"] == {}
