"""Publish public 4MOST visit spectra as FOURMOST events.

Reads the normalized 4MOST visit export that the archival RV search reads, one
row per unstacked exposure with its barycentric RV, and refuses the file if any
row is not public: internal 4MOST releases need Science Team authorization and
a permission model this survey does not have. Like the release producer, it
publishes only entries that changed since an earlier run:

    uv run python -m boompy.spectra.fourmost --export visits.csv --revision 1 \\
        --seen fourmost-seen.sqlite --bootstrap-servers kafka:9092
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import re
import sys
from pathlib import Path
from urllib.parse import urlsplit

from boompy.spectra.events import Publisher, make_event
from boompy.spectra.release import MJD_TO_JD, Seen, run

PUBLISHER = "boompy.spectra.fourmost"
SPECTROGRAPHS = {
    "lrs-a": "4MOST LRS-A",
    "lrs-b": "4MOST LRS-B",
    "hrs": "4MOST HRS",
}
REQUIRED = {
    "release",
    "pipeline",
    "spectrograph",
    "target_id",
    "exposure_id",
    "ra",
    "dec",
    "mjd_utc_mid",
    "exptime_s",
    "snr",
    "rv_barycentric_km_s",
    "rv_error_km_s",
    "quality_ok",
    "public",
    "spectrum_url",
}
NUMBERS = (
    "ra",
    "dec",
    "mjd_utc_mid",
    "exptime_s",
    "snr",
    "rv_barycentric_km_s",
    "rv_error_km_s",
)


def _token(value: str) -> bool:
    return bool(re.fullmatch(r"[A-Za-z0-9_.+-]+", value or ""))


def _visit(raw: dict) -> dict:
    mode = raw["spectrograph"]
    identifiers = [
        raw[key] for key in ("release", "pipeline", "target_id", "exposure_id")
    ]
    if mode not in SPECTROGRAPHS or not all(map(_token, identifiers)):
        raise ValueError(
            "invalid release, pipeline, spectrograph or identifier"
        )
    gaia = raw.get("gaia_dr3_source_id") or None
    if gaia and not (gaia.isascii() and gaia.isdecimal() and int(gaia) > 0):
        raise ValueError("invalid Gaia DR3 source ID")
    ra, dec, mjd, exptime, snr, rv, rv_err = (
        float(raw[key]) for key in NUMBERS
    )
    if not (
        all(map(math.isfinite, (ra, dec, mjd, exptime, snr, rv, rv_err)))
        and 0 <= ra < 360
        and -90 <= dec <= 90
        and mjd > 0
        and exptime > 0
        and snr >= 0
        and rv_err > 0
    ):
        raise ValueError("invalid position, epoch, exposure time, S/N or RV")
    if raw["quality_ok"] not in {"0", "1"}:
        raise ValueError("quality_ok must be 0 or 1")
    url = urlsplit(raw["spectrum_url"])
    if (
        url.scheme != "https"
        or not url.hostname
        or url.username
        or url.password
    ):
        raise ValueError("expected a public HTTPS FITS locator")
    return {
        "release": raw["release"],
        "pipeline": raw["pipeline"],
        "spectrograph": mode,
        "target_id": raw["target_id"],
        "exposure_id": raw["exposure_id"],
        "gaia_dr3_id": gaia,
        "ra": ra,
        "dec": dec,
        "mjd": mjd,
        "snr": snr,
        "rv": rv,
        "rv_err": rv_err,
        "good": raw["quality_ok"] == "1",
        "fits_url": raw["spectrum_url"],
    }


def read_visits(path: Path) -> list[dict]:
    """All rows of an export, or an error naming the first row that fails."""
    with path.open(newline="", encoding="utf-8-sig") as stream:
        reader = csv.DictReader(stream)
        if missing := REQUIRED - set(reader.fieldnames or []):
            raise ValueError(f"4MOST export lacks columns {sorted(missing)}")
        visits = []
        for line, raw in enumerate(reader, 2):
            if raw["public"] != "1":
                raise ValueError(
                    f"{path.name}:{line}: only public 4MOST visits can be published"
                )
            try:
                visits.append(_visit(raw))
            except (TypeError, ValueError) as error:
                raise ValueError(f"{path.name}:{line}: {error}") from error
    return visits


def spectrum_event(visit: dict, revision: int) -> dict:
    return make_event(
        "FOURMOST",
        f"FOURMOST-{visit['target_id']}",
        {
            "exposure_id": visit["exposure_id"],
            "release": visit["release"],
            "revision": revision,
            # One spectrograph can carry several RV pipelines, so both name the entry.
            "pipeline": f"{visit['spectrograph']}:{visit['pipeline']}",
            "instrument": SPECTROGRAPHS[visit["spectrograph"]],
            "jd": visit["mjd"] + MJD_TO_JD,
            "ra": visit["ra"],
            "dec": visit["dec"],
            "coadd": False,
            "snr": visit["snr"],
            "rv": visit["rv"],
            "rv_err": visit["rv_err"],
            "good": visit["good"],
            "gaia_dr3_id": visit["gaia_dr3_id"],
            "fits_url": visit["fits_url"],
        },
        PUBLISHER,
    )


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--export", type=Path, required=True)
    parser.add_argument("--revision", type=int, required=True)
    parser.add_argument("--seen", type=Path, required=True)
    destination = parser.add_mutually_exclusive_group(required=True)
    destination.add_argument("--bootstrap-servers")
    destination.add_argument("--output-dir", type=Path)
    args = parser.parse_args(argv)

    # Read and check every row before publishing any.
    visits = read_visits(args.export)
    publisher = Publisher("FOURMOST", args.bootstrap_servers, args.output_dir)
    counts = run(
        visits,
        args.revision,
        Seen(args.seen),
        {"FOURMOST": publisher},
        to_event=spectrum_event,
    )
    print(json.dumps(dict(counts), sort_keys=True), file=sys.stderr)


if __name__ == "__main__":
    main()
