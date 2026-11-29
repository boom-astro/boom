"""Publish spectra uploaded to Fritz as FRITZ spectrum events.

Each run asks Fritz for spectra modified since the last run and publishes them
with the IDs of the groups that can see them; BOOM restricts FRITZ filters to
those groups. A spectrum edited on Fritz gets a later revision and replaces the
earlier entry. Run it on a schedule:

    uv run python -m boompy.spectra.fritz --state fritz-spectra.json \\
        --bootstrap-servers kafka:9092
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
from datetime import UTC, datetime
from pathlib import Path

import requests

from boompy.spectra.events import Publisher, make_event

PUBLISHER = "boompy.spectra.fritz"
DEFAULT_URL = "https://fritz.science"
UNIX_EPOCH_JD = 2440587.5


def _utc(timestamp: str) -> datetime:
    parsed = datetime.fromisoformat(timestamp)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def jd(timestamp: str) -> float:
    return _utc(timestamp).timestamp() / 86400.0 + UNIX_EPOCH_JD


def revision(modified: str) -> int:
    """Microseconds since the epoch, so every edit on Fritz raises the revision."""
    return round(_utc(modified).timestamp() * 1_000_000)


def _floats(values):
    return [math.nan if value is None else float(value) for value in values]


class Fritz:
    def __init__(self, url: str, token: str):
        self.url = url.rstrip("/")
        self.session = requests.Session()
        self.session.headers["Authorization"] = f"token {token}"
        self.positions: dict[str, tuple[float, float] | None] = {}

    def _get(self, path: str, params: dict | None = None):
        response = self.session.get(
            f"{self.url}{path}", params=params, timeout=120
        )
        response.raise_for_status()
        body = response.json()
        if body.get("status") != "success":
            raise RuntimeError(f"Fritz {path}: {body.get('message')}")
        return body["data"]

    def spectra_modified_after(self, since: str) -> list[dict]:
        return self._get("/api/spectrum", {"modifiedAfter": since})

    def position(self, obj_id: str) -> tuple[float, float] | None:
        if obj_id not in self.positions:
            try:
                source = self._get(f"/api/sources/{obj_id}")
                self.positions[obj_id] = (
                    float(source["ra"]),
                    float(source["dec"]),
                )
            except requests.HTTPError:
                self.positions[obj_id] = None
        return self.positions[obj_id]


def spectrum_event(spectrum: dict, position: tuple[float, float]) -> dict:
    ra, dec = position
    errors = spectrum.get("errors")
    return make_event(
        "FRITZ",
        spectrum["obj_id"],
        {
            "exposure_id": str(spectrum["id"]),
            "revision": revision(spectrum["modified"]),
            "pipeline": "fritz",
            "instrument": spectrum.get("instrument_name"),
            "jd": jd(spectrum["observed_at"]),
            "ra": ra,
            "dec": dec,
            "coadd": False,
            "good": True,
            "groups": [group["id"] for group in spectrum.get("groups") or []],
        },
        PUBLISHER,
        spectrum={
            "wavelength": _floats(spectrum["wavelengths"]),
            "flux": _floats(spectrum["fluxes"]),
            "flux_err": _floats(errors) if errors else None,
            "flux_unit": spectrum.get("units"),
        },
    )


def run(fritz: Fritz, publisher: Publisher, since: str) -> str:
    """Publishes every spectrum modified at or after `since`; returns the next cursor."""
    cursor = since
    skipped = 0
    for spectrum in fritz.spectra_modified_after(since):
        if not spectrum.get("groups"):
            # A spectrum no group can see has no audience in BOOM either.
            skipped += 1
            continue
        position = fritz.position(spectrum["obj_id"])
        if position is None:
            print(
                f"No position for {spectrum['obj_id']}; skipped",
                file=sys.stderr,
            )
            skipped += 1
            continue
        publisher.send(spectrum_event(spectrum, position))
        if _utc(spectrum["modified"]) > _utc(cursor):
            cursor = spectrum["modified"]
    publisher.close()
    print(
        f"FRITZ: {publisher.sent} spectra published, {skipped} skipped",
        file=sys.stderr,
    )
    return cursor


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--url", default=os.environ.get("FRITZ_URL", DEFAULT_URL)
    )
    parser.add_argument(
        "--state",
        type=Path,
        required=True,
        help="JSON file holding the modification time the next run starts from",
    )
    parser.add_argument(
        "--since",
        help="ISO time to start from when the state file does not exist yet",
    )
    destination = parser.add_mutually_exclusive_group(required=True)
    destination.add_argument("--bootstrap-servers")
    destination.add_argument("--output-dir", type=Path)
    args = parser.parse_args(argv)

    token = os.environ.get("FRITZ_TOKEN")
    if not token:
        parser.error("set FRITZ_TOKEN to a Fritz API token")
    if args.state.exists():
        since = json.loads(args.state.read_text())["modified_after"]
    elif args.since:
        since = args.since
    else:
        parser.error("--since is required until the state file exists")

    publisher = Publisher("FRITZ", args.bootstrap_servers, args.output_dir)
    cursor = run(Fritz(args.url, token), publisher, since)
    # Written only after every event was delivered, so a failed run is retried whole.
    args.state.write_text(json.dumps({"modified_after": cursor}))


if __name__ == "__main__":
    main()
