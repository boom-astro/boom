"""Join a candidate watchlist to a public spectrum inventory and stage a release diff."""

import argparse
import csv
import hashlib
import json
import math
import shutil
import sqlite3
import tempfile
from collections import defaultdict
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

from .export_archival_indices import read_jsonl
from .search_archival_rv import quality_passes


def watchlist_rows(path):
    if path.suffix != ".csv":
        yield from read_jsonl(path)
        return
    with path.open(newline="", encoding="utf-8") as handle:
        yield from csv.DictReader(handle)


def candidate_ids(path):
    targets = set()
    for row in watchlist_rows(path):
        gaia, key = row.get("gaia_dr3_source_id"), row.get("object_id")
        if gaia:
            if (
                not isinstance(gaia, str)
                or not gaia.isdecimal()
                or int(gaia) == 0
            ):
                raise ValueError(
                    "Gaia DR3 IDs must be positive decimal strings"
                )
            if key and key != f"gaia-dr3:{gaia}":
                raise ValueError(f"Inconsistent object_id for Gaia DR3 {gaia}")
            key = f"gaia-dr3:{gaia}"
        if not isinstance(key, str) or not key.strip():
            raise ValueError(
                "Each watchlist row requires a Gaia DR3 ID or an inventory object_id"
            )
        targets.add(key)
    if not targets:
        raise ValueError("Watchlist is empty")
    return sorted(targets)


def inventory_rows(db, target):
    # Only follow unambiguous native aliases from the inventory's identity join.
    # Both paths use observation(object_id, mjd).
    return db.execute(
        """
        WITH links AS (
            SELECT ? AS id
            UNION
            SELECT a.native FROM native_alias a WHERE a.gaia_object=?
            AND NOT EXISTS (SELECT 1 FROM native_alias b
                            WHERE b.native=a.native AND b.gaia_object<>a.gaia_object)
        )
        SELECT o.* FROM links l JOIN observation o ON o.object_id=l.id
        ORDER BY o.mjd, o.id
    """,
        (target, target),
    )


def rv_night(row):
    mjd, rv, error, snr = (row[k] for k in ("mjd", "rv", "rv_error", "snr"))
    if (
        not row["visit"]
        or not row["locator"]
        or not all(
            v is not None and math.isfinite(v) for v in (mjd, rv, error, snr)
        )
    ):
        return None
    if (
        error <= 0
        or snr < 10
        or not quality_passes(
            {
                "survey": row["survey"],
                "product": row["product"],
                "quality": json.loads(row["quality"] or "null"),
                "rv": {"frame": row["frame"]},
            }
        )
    ):
        return None
    return f"{row['survey']}:{math.floor(mjd)}"


def digest(row):
    data = json.dumps(dict(row), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(data.encode()).hexdigest()


def snapshot(db, targets, previous):
    history = previous.get("targets", {})
    state, gains, changed_visits, changed_objects, missing = (
        {},
        [],
        defaultdict(list),
        set(),
        [],
    )
    for target in targets:
        obj = db.execute(
            "SELECT * FROM object WHERE id=?", (target,)
        ).fetchone()
        preceding = history.get(target)
        if obj is None:
            missing.append(target)
            if preceding and preceding["object_hash"] is not None:
                raise ValueError(
                    f"Previously indexed watchlist object is missing: {target}"
                )
            state[target] = {
                "object_hash": None,
                "observations": {},
                "seen_visits": [],
                "seen_surveys": [],
                "seen_nights": [],
            }
            continue
        observations = {}
        object_hash = digest(obj)
        old_rows = preceding["observations"] if preceding is not None else {}
        prior = preceding or {}
        seen_visits = set(prior.get("seen_visits", ()))
        seen_surveys = set(prior.get("seen_surveys", ()))
        seen_nights = set(prior.get("seen_nights", ()))
        linked_before = bool(seen_surveys)
        first, new_surveys, new_visits, new_nights = None, [], [], []
        for row in inventory_rows(db, target):
            key, survey = row["id"], row["survey"]
            linked = bool(row["locator"])
            visit = row["visit"] if linked else None
            night = rv_night(row)
            current = {
                "hash": digest(row),
                "visit": visit,
                "survey": survey,
                "rv_night": night,
                "linked": linked,
            }
            observations[key] = current
            if current != old_rows.get(key):
                changed_visits[key].append(target)
                changed_objects.add(target)
            if preceding is not None and linked:
                if not linked_before:
                    first = {"id": key}
                elif survey not in seen_surveys:
                    new_surveys.append({"id": key, "survey": survey})
                if visit and visit not in seen_visits:
                    new_visits.append({"id": key, "visit": visit})
                if night and night not in seen_nights:
                    new_nights.append(
                        {
                            "id": key,
                            "survey": survey,
                            "night_mjd": int(night.rsplit(":", 1)[1]),
                        }
                    )
            if linked:
                linked_before = True
                seen_surveys.add(survey)
                if visit:
                    seen_visits.add(visit)
                if night:
                    seen_nights.add(night)
        if old_rows.keys() - observations.keys():
            raise ValueError(
                f"Previously indexed observations disappeared for {target}. "
                "Use an append-only inventory snapshot with consistent aliases."
            )
        state[target] = {
            "object_hash": object_hash,
            "observations": observations,
            "seen_visits": sorted(seen_visits),
            "seen_surveys": sorted(seen_surveys),
            "seen_nights": sorted(seen_nights),
        }
        if preceding is None or object_hash != preceding["object_hash"]:
            changed_objects.add(target)
        if first or new_surveys or new_visits or new_nights:
            gains.append(
                {
                    "object_id": target,
                    "first_linked_spectrum": first,
                    "first_spectra_by_new_survey": new_surveys,
                    "new_independent_visits": new_visits,
                    "new_usable_rv_nights": new_nights,
                    "new_useful_phase_visits": [],
                }
            )
    return state, gains, changed_visits, changed_objects, missing


def write_json(path, obj):
    path.write_text(
        json.dumps(obj, sort_keys=True, allow_nan=False) + "\n",
        encoding="utf-8",
    )


def write_jsonl(path, rows):
    with path.open("w", encoding="utf-8") as handle:
        for row in rows:
            handle.write(
                json.dumps(row, sort_keys=True, allow_nan=False) + "\n"
            )


def run(database, watchlist, destination, revision, previous_state=None):
    previous = json.loads(previous_state.read_text()) if previous_state else {}
    if previous and previous.get("format_version") != 1:
        raise ValueError("Unrecognized watchlist state format")
    if not previous.get("revision", -1) < revision < 2**63:
        raise ValueError(
            "Revision must be an increasing nonnegative signed 64-bit integer"
        )
    if destination.exists():
        raise ValueError(f"Batch destination already exists: {destination}")
    with closing(
        sqlite3.connect(f"{database.resolve().as_uri()}?mode=ro", uri=True)
    ) as db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        state, gains, visits, objects, missing = snapshot(
            db, candidate_ids(watchlist), previous
        )
    report = {
        "database_snapshot_utc": datetime.now(UTC).isoformat(),
        "revision": revision,
        "objects": gains,
        "missing_watchlist_objects": missing,
        "watchlist_links": visits,
    }
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary = Path(
        tempfile.mkdtemp(prefix=".watchlist-", dir=destination.parent)
    )
    try:
        write_json(
            temporary / "state.json",
            {"format_version": 1, "revision": revision, "targets": state},
        )
        write_json(temporary / "gains.json", report)
        write_jsonl(
            temporary / "changed-visits.jsonl",
            ({"_id": key} for key in sorted(visits)),
        )
        write_jsonl(
            temporary / "changed-objects.jsonl",
            ({"object_id": key} for key in sorted(objects)),
        )
        temporary.rename(destination)
    finally:
        if temporary.exists():
            shutil.rmtree(temporary)
    return {
        "matched_targets": len(state) - len(missing),
        "missing_targets": len(missing),
        "changed_visits": len(visits),
        "changed_objects": len(objects),
        "targets_with_alerts": len(gains),
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("watchlist", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("--revision", type=int, required=True)
    parser.add_argument(
        "--previous-state",
        type=Path,
        help="State from the last successfully published batch",
    )
    args = parser.parse_args()
    try:
        print(
            json.dumps(
                run(
                    args.database,
                    args.watchlist,
                    args.destination,
                    args.revision,
                    args.previous_state,
                )
            )
        )
    except (OSError, sqlite3.Error, ValueError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
