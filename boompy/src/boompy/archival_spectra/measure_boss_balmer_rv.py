"""Measure relative Balmer RVs from local SDSS-V BOSS daily-coadd FITS."""

import argparse
import gzip
import json
import re
import sys
from collections import defaultdict
from contextlib import nullcontext
from pathlib import Path

import numpy as np
from astropy.io import fits

from .export_archival_indices import read_jsonl
from .white_dwarf_rv import visit

C = 299792.458
BALMER = (4102.89, 4341.68, 4862.68, 6564.61)
SHIFTS = np.arange(-700.0, 701.0, 5.0)
WAVELENGTH_VETO = 20.0
BOSS_ID = re.compile(r"sdss:dr20:boss:spec-(\d+)-(\d+)-(\d+)\.fits")


def smooth(values, sigma):
    offset = np.arange(-int(4 * sigma), int(4 * sigma) + 1)
    kernel = np.exp(-0.5 * (offset / sigma) ** 2)
    padded = np.pad(values, len(offset) // 2, mode="edge")
    return np.convolve(padded, kernel / kernel.sum(), mode="valid")


def validate_boss_file(hdus, observation_id):
    header = hdus[0].header
    match = BOSS_ID.fullmatch(observation_id)
    if match is None or header.get("RUN2D") != "v6_2_1":
        raise ValueError(
            "Expected a DR20 BOSS daily spectrum ID and v6_2_1 FITS"
        )
    field, night, target = map(int, match.groups())
    summary = hdus["SPALL"].data
    targets = {
        int(summary[k][0]) for k in summary.names if k.startswith("CATALOGID")
    }
    if (field, night) != (
        int(header["FIELDID"]),
        int(header["MJD"]),
    ) or target not in targets:
        raise ValueError("BOSS FITS does not match the manifest observation ID")
    return night


def read_spectrum(data, header):
    x = C * np.log(10.0) * np.asarray(data["LOGLAM"], dtype=float)
    flux, ivar, sky = (
        np.asarray(data[k], dtype=float) for k in ("FLUX", "IVAR", "SKY")
    )
    mask = np.asarray(data["AND_MASK"], dtype=np.int64)
    good = np.isfinite(x + flux + ivar) & (ivar > 0) & ((mask & ~768) == 0)
    sky_good = np.isfinite(x + sky)
    if not np.all(np.diff(x[np.isfinite(x)]) > 0) or good.sum() < 200:
        raise ValueError("Missing or unordered usable BOSS pixels")
    exptime = float(header.get("EXPTIME", 0))
    spectrum = (
        (x[good], flux[good]),
        (x[sky_good], sky[sky_good]),
        float(header["HELIO_RV"]),
        exptime,
    )
    return spectrum, ivar[good]


def load(path, observation_id):
    with fits.open(path) as hdus:
        validate_boss_file(hdus, observation_id)
        spectrum, _ = read_spectrum(hdus["COADD"].data, hdus[0].header)
        return spectrum


def interpolate(ticks, x, y):
    if (
        ticks[0] < x[0]
        or ticks[-1] > x[-1]
        or np.max(
            np.diff(
                x[
                    np.searchsorted(x, ticks[0], side="right")
                    - 1 : np.searchsorted(x, ticks[-1]) + 1
                ]
            )
        )
        > 210
    ):
        raise ValueError("Incomplete spectral window")
    return np.interp(ticks, x, y)


def profile(ticks, spectrum):
    value = smooth(interpolate(ticks, *spectrum), 1.1)
    continuum = smooth(value, 19.0)
    if np.median(continuum) <= 0:
        raise ValueError("Nonpositive continuum")
    return value / np.maximum(continuum, 0.15 * np.median(continuum)) - 1


def peak(curve, grid):
    i = int(np.argmax(curve))
    if i in (0, len(curve) - 1):
        raise ValueError("Shift at search edge")
    a, b, c = curve[i - 1 : i + 2]
    denominator = a - 2 * b + c
    offset = (a - c) / (2 * denominator) if denominator < 0 else 0.0
    return float(grid[i] + offset * (grid[1] - grid[0]))


def correlation(ref, candidates):
    ref = ref - np.mean(ref)
    candidates = candidates - np.mean(candidates, axis=1, keepdims=True)
    return (candidates @ ref) / np.maximum(
        1e-12, np.linalg.norm(ref) * np.linalg.norm(candidates, axis=1)
    )


def sky_shift(ref, obs):
    grid = np.arange(C * np.log(7850), C * np.log(9350), 18.0)
    lag = np.arange(-162.0, 163.0, 18.0)
    pad = np.arange(grid[0] + lag[0], grid[-1] + lag[-1] + 9.0, 18.0)
    first, second = (
        interpolate(ticks, *spec) for ticks, spec in ((grid, ref), (pad, obs))
    )
    first = smooth(first, 1.0) - smooth(first, 16.0)
    second = smooth(second, 1.0) - smooth(second, 16.0)
    curve = correlation(
        first, np.array([np.interp(grid + shift, pad, second) for shift in lag])
    )
    if max(curve) < 0.6:
        raise ValueError("Weak sky-line registration")
    return peak(curve, lag)


def measure(reference, observation, wavelengths=BALMER):
    ref, ref_sky, ref_correction, _ = reference
    obs, obs_sky, obs_correction, _ = observation
    sky = sky_shift(ref_sky, obs_sky)
    # BOSS HELIO_RV is the velocity removed from the topocentric wavelength
    # grid. Stationary sky lines therefore move by the negative difference.
    if abs(sky + obs_correction - ref_correction) > WAVELENGTH_VETO:
        raise ValueError(
            "Sky-line registration disagrees with heliocentric correction"
        )
    lines = []
    for wavelength in wavelengths:
        center = C * np.log(wavelength)
        ticks = center + np.arange(-1500.0, 1501.0, 35.0)
        pad = center + np.arange(-2270.0, 2271.0, 35.0)
        try:
            r, p = profile(ticks, ref), profile(pad, obs)
            if min(r) > -0.04 or min(p) > -0.04:
                continue
            curve = correlation(
                r,
                np.array(
                    [np.interp(ticks + shift, pad, p) for shift in SHIFTS]
                ),
            )
            if max(curve) >= 0.58:
                lines.append((wavelength, peak(curve, SHIFTS), curve))
        except ValueError:
            continue
    if len(lines) < 3:
        raise ValueError("Fewer than three measurable Balmer lines")
    median = np.median([rv for _, rv, _ in lines])
    keep = [
        (line, rv, curve) for line, rv, curve in lines if abs(rv - median) <= 90
    ]
    if len(keep) < 3:
        raise ValueError("Discordant Balmer shifts")
    rv = peak(np.mean([curve for _, _, curve in keep], axis=0), SHIFTS)
    if max(abs(value - rv) for _, value, _ in keep) > 90:
        raise ValueError("Joint shift disagrees with individual lines")
    scatter = 1.4826 * np.median([abs(value - median) for _, value, _ in keep])
    error = max(9.0, float(scatter) / np.sqrt(len(keep)))
    return rv, error, {str(line): value for line, value, _ in keep}, sky


def rows(manifest, rejected):
    groups = defaultdict(list)
    seen = set()
    for row in read_jsonl(manifest):
        key = row["_id"]
        source = row["gaia_dr3_source_id"]
        if key in seen or not source.isdecimal():
            raise ValueError(
                "Expected a unique observation ID and a string Gaia DR3 ID"
            )
        seen.add(key)
        try:
            path = manifest.parent / row["path"]
            groups[source].append((row, load(path, key)))
        except (OSError, KeyError, ValueError) as exc:
            rejected.write(json.dumps({"id": key, "reason": str(exc)}) + "\n")
    for source, spectra in groups.items():
        ref_row, reference = max(
            spectra, key=lambda item: (item[0]["snr"], item[0]["_id"])
        )
        measured = []
        for row, spectrum in spectra:
            if row is ref_row:
                continue
            try:
                result = measure(reference, spectrum)
                measured.append((row, spectrum, result))
            except ValueError as exc:
                rejected.write(
                    json.dumps({"id": row["_id"], "reason": str(exc)}) + "\n"
                )
        if not measured:
            continue
        measured.append((ref_row, reference, (0.0, 9.0, {}, 0.0)))
        anchor = ref_row["_id"]
        for row, spectrum, (rv, error, windows, sky) in measured:
            exptime = spectrum[3]
            timing = (
                {"exptime_s": exptime}
                if np.isfinite(exptime) and exptime > 0
                else {}
            )
            yield visit(
                f"{row['_id']}:balmer:{anchor}",
                "sdss",
                "dr20",
                "boss-balmer",
                "BalmerCCF",
                source,
                row["ra"],
                row["dec"],
                row["mjd"],
                row["snr"],
                rv,
                error,
                "relative",
                row["spectrum"],
                granularity="visit_coadd",
                rv_reference_id=anchor,
                physical_observation_id=row["_id"],
                line_rvs=windows,
                sky_shift_km_s=sky,
                **timing,
            )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "manifest",
        type=Path,
        help="JSONL of DR20 BOSS daily spectra with local FITS paths",
    )
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--rejected", type=Path, help="Optional JSONL of rejected observations"
    )
    args = parser.parse_args()
    opener = gzip.open if args.output.suffix == ".gz" else open
    with (
        opener(args.output, "wt", encoding="utf-8") as out,
        (
            args.rejected.open("w", encoding="utf-8")
            if args.rejected
            else nullcontext(sys.stderr)
        ) as rejected,
    ):
        for row in rows(args.manifest, rejected):
            out.write(json.dumps(row, allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
