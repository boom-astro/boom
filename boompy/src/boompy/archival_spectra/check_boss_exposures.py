"""Run a targeted Balmer-line check on individual SDSS DR20 BOSS exposures."""

import argparse
import json
import math
from collections import Counter, defaultdict
from itertools import combinations
from pathlib import Path
from tempfile import NamedTemporaryFile

import numpy as np
from astropy.io import fits
from astropy.time import Time

from .export_archival_indices import read_jsonl
from .measure_boss_balmer_rv import (
    BALMER,
    C,
    measure,
    read_spectrum,
    validate_boss_file,
)
from .search_archival_rv import FLOORS

LINE_SPREAD_LIMIT = 90.0
RV_FLOOR = FLOORS["sdss", "boss-balmer", "BalmerCCF"]
SNR_WINDOW = C * np.log([3900.0, 6800.0])


def load_exposures(path, row):
    parent = row["_id"]
    with fits.open(path) as hdus:
        night = validate_boss_file(hdus, parent)
        for hdu in hdus:
            if not hdu.name.startswith("MJD_EXP_"):
                continue
            exposure = f"{parent}#{hdu.name}"
            header = hdu.header
            try:
                start, end = (
                    float(header[key]) for key in ("TAI-BEG", "TAI-END")
                )
                if (
                    not math.isfinite(start + end)
                    or not 30 < end - start < 4000
                ):
                    raise ValueError("Invalid BOSS exposure shutter times")
                if int(header["MJD"]) != night:
                    raise ValueError(
                        "BOSS exposure belongs to a different observing night"
                    )
                spectrum, ivar = read_spectrum(hdu.data, header)
                x, flux = spectrum[0]
                band = (x >= SNR_WINDOW[0]) & (x <= SNR_WINDOW[1])
                if band.sum() < 300 or not math.isfinite(spectrum[2]):
                    raise ValueError(
                        "Incomplete Balmer window or heliocentric correction"
                    )
                snr = float(np.median(flux[band] * np.sqrt(ivar[band])))
                if not math.isfinite(snr):
                    raise ValueError("Nonfinite BOSS exposure S/N")
                times = Time(
                    [start / 86400, end / 86400], format="mjd", scale="tai"
                ).utc.mjd
                meta = {
                    "id": exposure,
                    "parent_id": parent,
                    "hdu": hdu.name,
                    "night": night,
                    "tai_begin": start,
                    "tai_end": end,
                    "mjd_utc_start": float(times[0]),
                    "mjd_utc_end": float(times[1]),
                    "snr": snr,
                    "exposure_id": str(header.get("EXPOSURE", start)),
                    "observatory": header.get("OBSERVAT"),
                    "spectrum_url": row["spectrum"]["url"],
                }
                yield meta, spectrum, None
            except (KeyError, ValueError) as exc:
                yield None, None, {"id": exposure, "reason": str(exc)}


def pair_lines(first, second, delta):
    a, b = first["line_rvs"], second["line_rvs"]
    if first["is_reference"]:
        a = dict.fromkeys(b, 0.0)
    if second["is_reference"]:
        b = dict.fromkeys(a, 0.0)
    shifts = {line: b[line] - a[line] for line in sorted(a.keys() & b.keys())}
    values = list(shifts.values())
    spread = max(values) - min(values) if values else None
    reason = None
    if len(values) < 3:
        reason = "fewer_than_three_common_lines"
    elif any(shift * delta <= 0 for shift in values):
        reason = "disagreeing_shift_directions"
    elif spread > LINE_SPREAD_LIMIT:
        reason = "line_shift_spread"
    return {
        "line_pair_shifts_km_s": shifts,
        "line_spread_km_s": spread,
        "veto": reason,
    }


def score_pairs(visits, min_delta, min_sigma, min_baseline):
    best_raw = best_passed = None
    tested = flagged = 0
    vetoes = Counter()
    for first, second in combinations(
        sorted(visits, key=lambda row: (row["tai_begin"], row["id"])), 2
    ):
        baseline = (
            second["tai_begin"]
            + second["tai_end"]
            - first["tai_begin"]
            - first["tai_end"]
        ) / 172800
        if baseline < min_baseline:
            continue
        tested += 1
        delta = second["rv_km_s"] - first["rv_km_s"]
        sigma = abs(delta) / math.hypot(
            first["effective_error_km_s"], second["effective_error_km_s"]
        )
        if abs(delta) < min_delta or sigma < min_sigma:
            continue
        flagged += 1
        pair = dict(
            pair_sigma=sigma,
            delta_km_s=delta,
            baseline_days=baseline,
            exposure_ids=[first["id"], second["id"]],
            **pair_lines(first, second, delta),
        )
        if best_raw is None or sigma > best_raw["pair_sigma"]:
            best_raw = pair
        if pair["veto"] is not None:
            vetoes[pair["veto"]] += 1
        elif best_passed is None or sigma > best_passed["pair_sigma"]:
            best_passed = pair
    status = (
        "passed"
        if best_passed
        else "vetoed"
        if flagged
        else "below_threshold"
        if tested
        else "insufficient_exposures"
    )
    return {
        "status": status,
        "pairs_tested": tested,
        "nominal_flags": flagged,
        "vetoed_pairs": sum(vetoes.values()),
        "veto_reasons": dict(vetoes),
        "best_nominal_pair": best_raw,
        "best_passing_pair": best_passed,
    }


def measure_visits(exposures, anchor_id, template, wavelengths, rejected):
    visits = []
    for meta, spectrum in exposures:
        is_reference = meta["id"] == anchor_id
        try:
            rv, error, lines, sky = (
                (0.0, 9.0, {}, 0.0)
                if is_reference
                else measure(template, spectrum, wavelengths)
            )
        except ValueError as exc:
            rejected.append({"id": meta["id"], "reason": str(exc)})
            continue
        visits.append(
            dict(
                meta,
                is_reference=is_reference,
                rv_km_s=rv,
                formal_error_km_s=error,
                effective_error_km_s=math.hypot(error, RV_FLOOR),
                line_rvs=lines,
                sky_shift_km_s=sky,
            )
        )
    return visits


def summarize_references(references):
    counts = Counter(item["status"] for item in references)
    tested = len(references) - counts["insufficient_exposures"]
    passed = counts["passed"]
    return {
        "reference_sensitive": (0 < passed < tested) if tested >= 2 else None,
        "scorable_references": tested,
        "passing_references": passed,
        "reference_status_counts": dict(counts),
        "reference_checks": references,
    }


def source_exposures(bundles, args):
    exposures = {}
    rejected = []
    for row in bundles:
        try:
            found = False
            for meta, spectrum, error in load_exposures(
                args.manifest.parent / row["path"], row
            ):
                found = True
                if error is not None:
                    rejected.append(error)
                elif meta["snr"] >= args.min_snr:
                    physical = (meta["observatory"], meta["exposure_id"])
                    previous = exposures.get(physical)
                    if previous is None or (meta["snr"], meta["id"]) > (
                        previous[0]["snr"],
                        previous[0]["id"],
                    ):
                        exposures[physical] = (meta, spectrum)
            if not found:
                rejected.append(
                    {
                        "id": row["_id"],
                        "reason": "No individual exposure HDUs; use a full BOSS FITS",
                    }
                )
        except (OSError, ValueError, KeyError) as exc:
            rejected.append({"id": row["_id"], "reason": str(exc)})

    ordered = sorted(
        exposures.values(),
        key=lambda item: (item[0]["snr"], item[0]["id"]),
        reverse=True,
    )
    return ordered, rejected


def check_source(bundles, args):
    exposures, rejected = source_exposures(bundles, args)
    wavelengths = BALMER[:3] if args.blue_only else BALMER
    thresholds = args.min_delta_km_s, args.min_sigma, args.min_baseline_days
    primary_visits = []
    primary = score_pairs([], *thresholds)
    references = []
    for index, (anchor, template) in enumerate(exposures):
        visits = measure_visits(
            exposures,
            anchor["id"],
            template,
            wavelengths,
            rejected if index == 0 else [],
        )
        score = score_pairs(visits, *thresholds)
        if index == 0:
            primary = score
            primary_visits = sorted(
                visits, key=lambda v: (v["tai_begin"], v["id"])
            )
        references.append(
            {
                "reference_id": anchor["id"],
                "reference_snr": anchor["snr"],
                "status": score["status"],
                "pairs_tested": score["pairs_tested"],
                "best_passing_pair": score["best_passing_pair"],
            }
        )
    return dict(
        reference_id=references[0]["reference_id"] if references else None,
        exposures=primary_visits,
        rejected=rejected,
        **primary,
        **summarize_references(references),
    )


def checks(args):
    targets = None
    if args.candidates:
        targets = {
            row["source_id"].split(":", 1)[1]
            for row in read_jsonl(args.candidates)
            if row["source_id"].startswith("gaia-dr3:")
        }
    sources = defaultdict(list)
    for row in read_jsonl(args.manifest):
        source = row["gaia_dr3_source_id"]
        if not isinstance(source, str) or not source.isdecimal():
            raise ValueError("Expected a decimal string Gaia DR3 source ID")
        if targets is None or source in targets:
            sources[source].append(row)
    for source in sorted(sources.keys() if targets is None else targets):
        yield dict(
            gaia_dr3_source_id=source,
            blue_only=args.blue_only,
            **check_source(sources[source], args),
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "manifest", type=Path, help="BOSS manifest pointing to full daily FITS"
    )
    parser.add_argument(
        "--candidates",
        type=Path,
        help="Limit to Gaia IDs in first-stage ranked JSONL[.gz]",
    )
    parser.add_argument(
        "--output",
        type=Path,
        required=True,
        help="Per-source JSONL review report",
    )
    parser.add_argument("--min-snr", type=float, default=10.0)
    parser.add_argument("--min-delta-km-s", type=float, default=30.0)
    parser.add_argument("--min-sigma", type=float, default=5.0)
    parser.add_argument("--min-baseline-days", type=float, default=0.5)
    parser.add_argument(
        "--blue-only",
        action="store_true",
        help="Separate exploratory pass using H-beta through H-delta",
    )
    args = parser.parse_args()
    thresholds = (
        args.min_snr,
        args.min_delta_km_s,
        args.min_sigma,
        args.min_baseline_days,
    )
    if any(not math.isfinite(x) or x < 0 for x in thresholds):
        parser.error("Thresholds must be finite and nonnegative")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(
        mode="w", encoding="utf-8", dir=args.output.parent, delete=False
    ) as out:
        partial = Path(out.name)
        try:
            for row in checks(args):
                out.write(json.dumps(row, allow_nan=False) + "\n")
            out.close()
            partial.replace(args.output)
        finally:
            partial.unlink(missing_ok=True)


if __name__ == "__main__":
    main()
