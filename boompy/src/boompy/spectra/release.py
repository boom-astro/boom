"""Publish new and reprocessed archive spectra as DESI, SDSS and LAMOST events.

Reads the gzip JSONL shards that `boompy.archival_spectra` writes for a data
release, and publishes only the entries whose content differs from what an
earlier run published, recorded in a SQLite file (`--seen`). A first run
publishes the whole release; a run on the next release publishes the new and
reprocessed exposures, at a higher `--revision` so they replace the old entries:

    uv run python -m boompy.spectra.release --manifest archival-spectra/manifest.json \\
        --revision 2 --seen release-seen.sqlite --bootstrap-servers kafka:9092
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
import json
import sqlite3
import sys
from collections import Counter
from pathlib import Path

from boompy.spectra.events import Publisher, make_event

PUBLISHER = "boompy.spectra.release"
MJD_TO_JD = 2400000.5
SURVEYS = {"desi": "DESI", "sdss": "SDSS", "lamost": "LAMOST"}
INSTRUMENTS = {
    "lrs": "LAMOST LRS",
    "mrs": "LAMOST MRS",
    "boss": "BOSS",
    "optical_legacy": "SDSS",
    "apogee": "APOGEE",
    "healpix_coadd": "DESI",
    "exposure": "DESI",
}
#: The native bitmask carried in `flags`, first match wins.
FLAG_KEYS = ("zwarn", "zwarning", "starflag", "fibermask")
#: Commit the seen-store after this many events, once they are delivered.
BATCH = 100_000


def manifest_records(path: Path):
    """Every record of a completed `import_archival_spectra` manifest."""
    manifest = json.loads(path.read_text())
    if manifest.get("format_version") != 1 or "jobs" not in manifest:
        raise ValueError("Expected a completed archive import manifest")
    root = path.parent.resolve()
    total = 0
    for job in manifest["jobs"]:
        for shard in job["shards"]:
            shard_path = (root / shard["path"]).resolve()
            if (
                not shard_path.is_relative_to(root)
                or shard_path.stat().st_size != shard["bytes"]
            ):
                raise ValueError(
                    f"Missing or changed archive shard {shard_path}"
                )
            yield from footprint_records(shard_path)
            total += shard["records"]
    if total != manifest["records"]:
        raise ValueError("Archive manifest total does not match its shards")


def footprint_records(path: Path):
    with gzip.open(path, "rt") as stream:
        yield from map(json.loads, stream)


def _clear(value) -> bool:
    return value in (None, "", False) or str(value).strip().lower() in {
        "0",
        "0.0",
        "false",
    }


def _jd(record: dict) -> float | None:
    if record.get("jd") is not None:
        return float(record["jd"])
    if record.get("mjd") is not None:
        return float(record["mjd"]) + MJD_TO_JD
    first, last = record.get("first_mjd"), record.get("last_mjd")
    if first is not None and last is not None:
        return (float(first) + float(last)) / 2 + MJD_TO_JD
    return None


def _flags(quality: dict) -> int | None:
    for key in FLAG_KEYS:
        value = quality.get(key)
        if value not in (None, ""):
            try:
                return int(float(value))
            except ValueError:
                continue
    return None


def spectrum_event(record: dict, revision: int) -> dict | None:
    """The event for one archive record, or None when it has no survey or epoch."""
    survey = SURVEYS.get(record.get("survey"))
    jd = _jd(record)
    if survey is None or jd is None:
        return None
    # `_id` is survey:release:product:key; dropping the release lets a later
    # release replace the same exposure.
    exposure_id = record["_id"].split(":", 2)[2]
    rv = record.get("rv") or {}
    quality = record.get("quality") or {}
    spectrum = record.get("spectrum") or {}
    fits_url = spectrum.get("url") or next(
        iter(spectrum.get("urls") or []), None
    )
    source = record.get("archive_source_id")
    return make_event(
        survey,
        f"{survey}-{source if source else exposure_id}",
        {
            "exposure_id": exposure_id,
            "release": record.get("release"),
            "revision": revision,
            # The archive product fixes the RV method, so it keeps entries
            # comparable across releases.
            "pipeline": record["product"],
            "instrument": INSTRUMENTS.get(record["product"]),
            "jd": jd,
            "ra": record["ra"],
            "dec": record["dec"],
            "coadd": record.get("granularity") == "coadd",
            "snr": record.get("snr"),
            "rv": rv.get("value_km_s"),
            "rv_err": rv.get("error_km_s"),
            "z": record.get("redshift"),
            "z_err": record.get("redshift_error"),
            "class": record.get("spectral_class") or None,
            "good": all(_clear(value) for value in quality.values()),
            "flags": _flags(quality),
            "gaia_dr3_id": record.get("gaia_dr3_source_id"),
            "fits_url": fits_url,
        },
        PUBLISHER,
    )


RELEASE_FIELDS = {"revision", "release", "fits_url", "fits_md5"}


def digest(event: dict) -> bytes:
    """Content of an event apart from its release, to detect reprocessing."""
    candidate = {
        k: v for k, v in event["candidate"].items() if k not in RELEASE_FIELDS
    }
    content = json.dumps([event["objectId"], candidate], sort_keys=True)
    return hashlib.blake2b(content.encode(), digest_size=16).digest()


class Seen:
    """What earlier runs published, keyed by survey, exposure and pipeline."""

    def __init__(self, path: Path):
        self.db = sqlite3.connect(path)
        self.db.execute(
            "CREATE TABLE IF NOT EXISTS seen (key TEXT PRIMARY KEY, digest BLOB NOT NULL)"
        )

    @staticmethod
    def key(event: dict) -> str:
        survey = event["objectId"].split("-", 1)[0]
        candidate = event["candidate"]
        return f"{survey}|{candidate['exposure_id']}|{candidate['pipeline']}"

    def changed(self, event: dict, value: bytes) -> bool:
        row = self.db.execute(
            "SELECT digest FROM seen WHERE key = ?", (self.key(event),)
        ).fetchone()
        return row is None or row[0] != value

    def mark(self, event: dict, value: bytes) -> None:
        self.db.execute(
            "INSERT OR REPLACE INTO seen (key, digest) VALUES (?, ?)",
            (self.key(event), value),
        )

    def commit(self) -> None:
        self.db.commit()


def run(
    records,
    revision: int,
    seen: Seen,
    publishers: dict,
    surveys=None,
    to_event=None,
) -> Counter:
    """Publishes the changed events; `to_event` maps one record to its event."""
    to_event = to_event or spectrum_event
    counts = Counter()
    pending = 0
    for record in records:
        event = to_event(record, revision)
        if event is None:
            counts["no_survey_or_epoch"] += 1
            continue
        survey = Seen.key(event).split("|", 1)[0]
        if surveys and survey not in surveys:
            continue
        value = digest(event)
        if not seen.changed(event, value):
            counts["unchanged"] += 1
            continue
        publishers[survey].send(event)
        seen.mark(event, value)
        counts[survey] += 1
        pending += 1
        if pending >= BATCH:
            # Marks become durable only once Kafka holds their events.
            for publisher in publishers.values():
                publisher.flush()
            seen.commit()
            pending = 0
    for publisher in publishers.values():
        publisher.close()
    seen.commit()
    return counts


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--manifest", type=Path)
    source.add_argument("--footprint", type=Path)
    parser.add_argument(
        "--revision",
        type=int,
        required=True,
        help="Higher than every earlier run, so changed exposures replace their old entries",
    )
    parser.add_argument("--seen", type=Path, required=True)
    parser.add_argument(
        "--survey", action="append", choices=sorted(SURVEYS.values())
    )
    destination = parser.add_mutually_exclusive_group(required=True)
    destination.add_argument("--bootstrap-servers")
    destination.add_argument("--output-dir", type=Path)
    args = parser.parse_args(argv)

    records = (
        manifest_records(args.manifest)
        if args.manifest
        else footprint_records(args.footprint)
    )
    publishers = {
        survey: Publisher(
            survey,
            args.bootstrap_servers,
            args.output_dir / survey.lower() if args.output_dir else None,
        )
        for survey in SURVEYS.values()
    }
    counts = run(
        records, args.revision, Seen(args.seen), publishers, args.survey
    )
    print(json.dumps(dict(counts), sort_keys=True), file=sys.stderr)


if __name__ == "__main__":
    main()
