import gzip
import json

from boompy.spectra import events, release


def desi_exposure(rv=-20.0, fiberstatus=0):
    return {
        "_id": "desi:dr1-iron:exposure:39627835596522040:118237:2045",
        "survey": "desi",
        "release": "dr1-iron",
        "product": "exposure",
        "ra": 150.1,
        "dec": 2.2,
        "granularity": "exposure",
        "mjd": 59300.25,
        "snr": 14.0,
        "archive_source_id": "39627835596522040",
        "rv": {
            "value_km_s": rv,
            "error_km_s": 2.0,
            "method": "RVSpecFit",
            "frame": "survey_native",
        },
        "quality": {"rvs_warn": 0, "fiberstatus": fiberstatus},
        "spectrum": {
            "format": "desi",
            "urls": ["https://desi.example/cframe-b0.fits.gz"],
        },
    }


def lamost_lrs():
    return {
        "_id": "lamost:dr12-v2.0:lrs:123",
        "survey": "lamost",
        "release": "dr12-v2.0",
        "product": "lrs",
        "ra": 10.0,
        "dec": 40.0,
        "granularity": "visit_coadd",
        "mjd": "58000",
        "snr": 30.0,
        "gaia_dr3_source_id": "1958582057089133056",
        "archive_source_id": "J004000.00+400000.0",
        "spectral_class": "STAR",
        "quality": {"fibermask": "0"},
        "spectrum": {"format": "lamost", "url": "https://lamost.example/123"},
    }


def test_spectrum_event_maps_an_archive_record():
    event = release.spectrum_event(desi_exposure(), revision=3)
    candidate = event["candidate"]
    assert event["objectId"] == "DESI-39627835596522040"
    assert candidate["exposure_id"] == "exposure:39627835596522040:118237:2045"
    assert candidate["jd"] == 59300.25 + 2400000.5
    assert candidate["rv"] == -20.0 and candidate["rv_err"] == 2.0
    assert candidate["good"] and not candidate["coadd"]
    assert candidate["fits_url"] == "https://desi.example/cframe-b0.fits.gz"
    assert candidate["revision"] == 3

    lamost = release.spectrum_event(lamost_lrs(), revision=1)["candidate"]
    assert lamost["flags"] == 0 and lamost["good"]
    assert lamost["class"] == "STAR" and lamost["instrument"] == "LAMOST LRS"


def test_quality_flags_set_good():
    assert not release.spectrum_event(desi_exposure(fiberstatus=4), 1)[
        "candidate"
    ]["good"]


def test_records_without_an_epoch_are_skipped():
    record = {**lamost_lrs(), "mjd": None}
    assert release.spectrum_event(record, 1) is None


def publish(tmp_path, records, revision, run_name):
    out = tmp_path / run_name
    publishers = {
        survey: events.Publisher(survey, output_dir=out / survey.lower())
        for survey in release.SURVEYS.values()
    }
    counts = release.run(
        records, revision, release.Seen(tmp_path / "seen.sqlite"), publishers
    )
    files = sorted(out.glob("*/*.avro"))
    return counts, [events.decode(path.read_bytes()) for path in files]


def test_a_later_release_publishes_only_new_and_changed_entries(tmp_path):
    counts, first = publish(tmp_path, [desi_exposure(), lamost_lrs()], 1, "dr1")
    assert counts == {"DESI": 1, "LAMOST": 1}
    assert len(first) == 2

    # The next release reprocesses the DESI exposure and repeats LAMOST unchanged.
    counts, second = publish(
        tmp_path, [desi_exposure(rv=-25.0), lamost_lrs()], 2, "dr2"
    )
    assert counts == {"DESI": 1, "unchanged": 1}
    (event,) = second
    assert event["candidate"]["revision"] == 2
    assert event["candidate"]["rv"] == -25.0


def test_manifest_records_checks_the_shards(tmp_path):
    shard = tmp_path / "desi" / "000000.jsonl.gz"
    shard.parent.mkdir()
    with gzip.open(shard, "wt") as stream:
        stream.write(json.dumps(desi_exposure()) + "\n")
    manifest = tmp_path / "manifest.json"
    manifest.write_text(
        json.dumps(
            {
                "format_version": 1,
                "records": 1,
                "jobs": [
                    {
                        "job": "desi",
                        "records": 1,
                        "shards": [
                            {
                                "path": "desi/000000.jsonl.gz",
                                "records": 1,
                                "bytes": shard.stat().st_size,
                            }
                        ],
                    }
                ],
            }
        )
    )
    (record,) = release.manifest_records(manifest)
    assert record["survey"] == "desi"
