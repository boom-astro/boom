"""Publish spectra uploaded to Fritz as FRITZ spectrum events.

Each run asks Fritz, one day of modifications at a time, for the spectra
modified since the last run and publishes them with the IDs of the groups that
can see them; BOOM restricts FRITZ filters to those groups. A spectrum edited on
Fritz gets a later revision and replaces the earlier entry.

Sharing a spectrum with a group, or removing it from one, leaves its
modification time unchanged, and a deleted spectrum leaves nothing to poll.
`--reconcile` lists the spectra of every group the token can read, republishes
those whose groups changed, and republishes with no groups the ones no group
can see any more. Run it on a slower schedule than the poll:

    uv run python -m boompy.spectra.fritz --state fritz-spectra.json \\
        --bootstrap-servers kafka:9092 [--reconcile]
"""

from __future__ import annotations

import argparse
import json
import math
import os
import sys
from datetime import UTC, datetime, timedelta
from pathlib import Path

import requests

from boompy.spectra.events import Publisher, make_event

PUBLISHER = "boompy.spectra.fritz"
DEFAULT_URL = "https://fritz.science"
UNIX_EPOCH_JD = 2440587.5
WINDOW = timedelta(days=1)
# Fritz stamps `modified` before the commit, so a poll stops short of now.
LAG = timedelta(minutes=15)


def _utc(timestamp: str) -> datetime:
    parsed = datetime.fromisoformat(timestamp)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)


def _iso(moment: datetime) -> str:
    return moment.astimezone(UTC).replace(tzinfo=None).isoformat()


def jd(timestamp: str) -> float:
    return _utc(timestamp).timestamp() / 86400.0 + UNIX_EPOCH_JD


def revision(modified: str) -> int:
    """Microseconds since the epoch, so every edit on Fritz raises the revision."""
    return round(_utc(modified).timestamp() * 1_000_000)


def _floats(values):
    return [math.nan if value is None else float(value) for value in values]


def _missing(error: requests.HTTPError, *statuses: int) -> bool:
    return error.response is not None and error.response.status_code in statuses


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

    def spectra_modified(self, after: datetime, before: datetime) -> list[dict]:
        return self._get(
            "/api/spectrum",
            {"modifiedAfter": _iso(after), "modifiedBefore": _iso(before)},
        )

    def spectrum(self, spectrum_id: str) -> dict | None:
        try:
            return self._get(f"/api/spectrum/{spectrum_id}")
        except requests.HTTPError as error:
            if _missing(error, 403, 404):
                return None
            raise

    def group_ids(self) -> list[int]:
        groups = self._get("/api/groups")["user_accessible_groups"]
        return [group["id"] for group in groups]

    def spectrum_ids(self, group_id: int) -> list[str]:
        spectra = self._get(
            "/api/spectrum", {"groupIDs": group_id, "minimalPayload": "true"}
        )
        return [str(spectrum["id"]) for spectrum in spectra]

    def position(self, obj_id: str) -> tuple[float, float] | None:
        if obj_id not in self.positions:
            try:
                source = self._get(f"/api/sources/{obj_id}")
            except requests.HTTPError as error:
                if not _missing(error, 404):
                    raise
                self.positions[obj_id] = None
            else:
                self.positions[obj_id] = (
                    float(source["ra"]),
                    float(source["dec"]),
                )
        return self.positions[obj_id]


def spectrum_event(
    spectrum: dict,
    position: tuple[float, float],
    at_revision: int | None = None,
) -> dict:
    ra, dec = position
    errors = spectrum.get("errors")
    return make_event(
        "FRITZ",
        spectrum["obj_id"],
        {
            "exposure_id": str(spectrum["id"]),
            "revision": at_revision or revision(spectrum["modified"]),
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


def publish(
    fritz: Fritz, publisher: Publisher, state: dict, spectrum: dict
) -> None:
    """Publishes `spectrum`, at a new revision whenever its groups changed."""
    spectrum_id = str(spectrum["id"])
    position = fritz.position(spectrum["obj_id"])
    if position is None:
        print(f"No position for {spectrum['obj_id']}; skipped", file=sys.stderr)
        return
    event = spectrum_event(spectrum, position)
    previous = state["published"].get(spectrum_id)
    if previous is not None:
        held = previous["candidate"]["revision"]
        regrouped = set(previous["candidate"]["groups"]) != set(
            event["candidate"]["groups"]
        )
        at_revision = max(
            event["candidate"]["revision"], held + 1 if regrouped else held
        )
        if at_revision != event["candidate"]["revision"]:
            event = spectrum_event(spectrum, position, at_revision)
    publisher.send(event)
    state["published"][spectrum_id] = {
        "object_id": event["objectId"],
        "candidate": event["candidate"],
    }


def withdraw(publisher: Publisher, state: dict, spectrum_id: str) -> None:
    """Republishes a spectrum with no groups, so no FRITZ filter sees it again."""
    entry = state["published"][spectrum_id]
    candidate = dict(
        entry["candidate"],
        groups=[],
        revision=entry["candidate"]["revision"] + 1,
    )
    event = make_event("FRITZ", entry["object_id"], candidate, PUBLISHER)
    publisher.send(event)
    entry["candidate"] = event["candidate"]


def poll(
    fritz: Fritz, publisher: Publisher, state: dict, until: datetime, save=None
) -> None:
    start = _utc(state["modified_after"])
    while start < until:
        end = min(start + WINDOW, until)
        for spectrum in fritz.spectra_modified(start, end):
            spectrum_id = str(spectrum["id"])
            if spectrum.get("groups"):
                publish(fritz, publisher, state, spectrum)
            elif (
                state["published"]
                .get(spectrum_id, {})
                .get("candidate", {})
                .get("groups")
            ):
                withdraw(publisher, state, spectrum_id)
        publisher.flush()
        state["modified_after"] = _iso(end)
        if save is not None:
            save()
        start = end


def reconcile(fritz: Fritz, publisher: Publisher, state: dict) -> None:
    group_ids = fritz.group_ids()
    readable = set(group_ids)
    visible: dict[str, set[int]] = {}
    for group_id in group_ids:
        for spectrum_id in fritz.spectrum_ids(group_id):
            visible.setdefault(spectrum_id, set()).add(group_id)

    previous = state.get("visible")
    published = state["published"]
    for spectrum_id, groups in visible.items():
        entry = published.get(spectrum_id)
        if entry is not None:
            changed = set(entry["candidate"]["groups"]) & readable != groups
        else:
            changed = (
                previous is not None
                and set(previous.get(spectrum_id, ())) != groups
            )
        if changed:
            spectrum = fritz.spectrum(spectrum_id)
            if spectrum is not None and spectrum.get("groups"):
                publish(fritz, publisher, state, spectrum)
    for spectrum_id, entry in list(published.items()):
        if spectrum_id not in visible and entry["candidate"]["groups"]:
            withdraw(publisher, state, spectrum_id)
    publisher.flush()
    state["visible"] = {key: sorted(value) for key, value in visible.items()}


def load_state(path: Path, since: str | None) -> dict | None:
    if path.exists():
        state = json.loads(path.read_text())
    elif since:
        state = {"modified_after": since}
    else:
        return None
    state.setdefault("published", {})
    return state


def save_state(path: Path, state: dict) -> None:
    partial = path.with_name(path.name + ".partial")
    partial.write_text(json.dumps(state))
    partial.replace(path)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "--url", default=os.environ.get("FRITZ_URL", DEFAULT_URL)
    )
    parser.add_argument(
        "--state",
        type=Path,
        required=True,
        help="JSON file holding the poll cursor and what was published",
    )
    parser.add_argument(
        "--since",
        help="ISO time to start from when the state file does not exist yet",
    )
    parser.add_argument(
        "--reconcile",
        action="store_true",
        help="Also republish the spectra whose groups changed or that were deleted",
    )
    destination = parser.add_mutually_exclusive_group(required=True)
    destination.add_argument("--bootstrap-servers")
    destination.add_argument("--output-dir", type=Path)
    args = parser.parse_args(argv)

    token = os.environ.get("FRITZ_TOKEN")
    if not token:
        parser.error("set FRITZ_TOKEN to a Fritz API token")
    state = load_state(args.state, args.since)
    if state is None:
        parser.error("--since is required until the state file exists")

    fritz = Fritz(args.url, token)
    publisher = Publisher("FRITZ", args.bootstrap_servers, args.output_dir)
    poll(
        fritz,
        publisher,
        state,
        datetime.now(UTC) - LAG,
        lambda: save_state(args.state, state),
    )
    if args.reconcile:
        reconcile(fritz, publisher, state)
        save_state(args.state, state)
    publisher.close()
    print(f"FRITZ: {publisher.sent} spectrum events published", file=sys.stderr)


if __name__ == "__main__":
    main()
