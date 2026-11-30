"""Build a source-level review queue from ranked visits and optional BOSS exposure checks."""

import argparse
import json
import tempfile
from collections import defaultdict
from pathlib import Path

from .export_archival_indices import read_jsonl


def pair_order(row):
    return (-row["pair_sigma"], -abs(row["delta_km_s"]), row["_id"])


def review_queue(ranked, boss_checks=()):
    detections = defaultdict(dict)
    checks = defaultdict(dict)
    for row in ranked:
        detections[row["source_id"]][row["_id"]] = row
    for row in boss_checks:
        identity = f"gaia-dr3:{row['gaia_dr3_source_id']}"
        mode = "blue_only" if row.get("blue_only") else "all_balmer"
        existing = checks[identity].get(mode)
        if existing is not None and existing != row:
            raise ValueError(f"Conflicting BOSS {mode} checks for {identity}")
        checks[identity][mode] = row

    for identity in sorted(detections.keys() | checks.keys()):
        pairs = sorted(detections[identity].values(), key=pair_order)
        exposure_checks = checks[identity]
        sensitive = any(
            row.get("reference_sensitive") is True
            for row in exposure_checks.values()
        )
        nominal_pass = any(
            row["status"] == "passed" for row in exposure_checks.values()
        )
        if not (pairs or sensitive or nominal_pass):
            continue
        flags = []
        if sensitive:
            flags.append("boss_reference_sensitive")
        if any(row["status"] == "vetoed" for row in exposure_checks.values()):
            flags.append("boss_line_veto")
        if any(
            row["status"] == "insufficient_exposures"
            for row in exposure_checks.values()
        ):
            flags.append("boss_insufficient_exposures")
        # Alternative RV methods on the same survey data do not add survey support.
        surveys = sorted(
            {
                row["survey"]
                for row in pairs
                if row["comparison"] == "same_pipeline"
            }
        )
        if any(
            row["status"] == "passed"
            and row.get("reference_sensitive") is False
            for row in exposure_checks.values()
        ):
            surveys = sorted(set(surveys) | {"sdss"})
        best_exposure = [
            row["best_passing_pair"]
            for row in exposure_checks.values()
            if row.get("best_passing_pair")
        ]
        yield {
            "source_id": identity,
            "object_id": identity,
            "gaia_dr3_source_id": identity.removeprefix("gaia-dr3:")
            if identity.startswith("gaia-dr3:")
            else None,
            "review_flags": flags,
            "supporting_surveys": surveys,
            "visit_candidates": pairs,
            "boss_exposure_checks": exposure_checks,
            "best_visit_pair_sigma": pairs[0]["pair_sigma"] if pairs else None,
            "best_boss_pair_sigma": max(
                (row["pair_sigma"] for row in best_exposure), default=None
            ),
        }


def queue_order(row):
    # Rank by independent surveys and then visit significance. Exposure-reference
    # trials share spectra and do not multiply either of these quantities.
    sigma = row["best_visit_pair_sigma"]
    return (
        -len(row["supporting_surveys"]),
        sigma is None,
        -sigma if sigma is not None else 0,
        -(row["best_boss_pair_sigma"] or 0),
        row["source_id"],
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "ranked", type=Path, help="Ranked visit candidates in JSONL[.gz]"
    )
    parser.add_argument(
        "--boss-checks",
        type=Path,
        action="append",
        default=[],
        help="BOSS exposure check JSONL[.gz], repeatable for distinct modes or sources",
    )
    parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="Source-level JSONL watchlist",
    )
    args = parser.parse_args()
    boss = (row for path in args.boss_checks for row in read_jsonl(path))
    queue = sorted(review_queue(read_jsonl(args.ranked), boss), key=queue_order)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=args.output.parent, delete=False
    ) as stream:
        partial = Path(stream.name)
        try:
            for rank, row in enumerate(queue, start=1):
                stream.write(
                    json.dumps(dict(row, rank=rank), allow_nan=False) + "\n"
                )
            stream.close()
            partial.replace(args.output)
        finally:
            partial.unlink(missing_ok=True)
    print(
        f"Queued {len(queue)} sources, including "
        f"{sum('boss_reference_sensitive' in row['review_flags'] for row in queue)} reference-sensitive sources"
    )


if __name__ == "__main__":
    main()
