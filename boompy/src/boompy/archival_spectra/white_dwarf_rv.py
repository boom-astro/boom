"""Normalize public white-dwarf RV catalogs into BOOM archival visit JSONL."""

import argparse
import csv
import gzip
import json
import math
import re
from itertools import chain
from pathlib import Path

from astropy.io import fits

SDSS_TABLE = (
    "https://data.sdss.org/sas/dr19/vac/mwm/white-dwarf/"
    "da_white_dwarf_properties/1.0.3/SDSSV_DA_df.fits"
)
DESI_TABLES = "https://zenodo.org/records/23453342"
WARWICK = "https://cygnus.astro.warwick.ac.uk/phsdaj/WhiteDwarfs"
SDSS_ROOT = (
    "https://data.sdss.org/sas/dr19/spectro/boss/redux/v6_1_3/spectra/full"
)
WD_TYPES = {"DA", "DB", "DAZ", "DBA", "DBAZ", "DBZ", "DAH", "DAO"}
DESI_NAME = re.compile(
    r"WDJ(\d{2})(\d{2})(\d+\.\d+)([+-])(\d{2})(\d{2})(\d+\.\d+)"
)
GAIA = re.compile(r"Gaia DR3 ([1-9][0-9]*)")


def finite(value, fallback=math.nan):
    try:
        result = float(value)
    except (ValueError, TypeError):
        return fallback
    return result if math.isfinite(result) else fallback


def visit(
    row_id,
    survey,
    release,
    product,
    method,
    source,
    ra,
    dec,
    mjd,
    snr,
    velocity,
    error,
    frame,
    spectrum,
    **extra,
):
    return dict(
        _id=row_id,
        survey=survey,
        release=release,
        product=product,
        gaia_dr3_source_id=str(source),
        ra=ra,
        dec=dec,
        mjd=mjd,
        snr=snr,
        rv={
            "method": method,
            "value_km_s": velocity,
            "error_km_s": error,
            "frame": frame,
        },
        spectrum=spectrum,
        quality={"accepted": True},
        **extra,
    )


def sdss_visits(path):
    with fits.open(path) as hdus:
        for row in hdus[1].data:
            source, field, night, catalog = (
                int(row[key])
                for key in ("gaia_dr3_source_id", "fieldid", "mjd", "catalogid")
            )
            ra, dec, snr, probability, velocity, error = (
                float(row[key])
                for key in (
                    "ra",
                    "dec",
                    "snr",
                    "p_da",
                    "rv_corv_ind",
                    "e_rv_corv_ind_full",
                )
            )
            if min(source, field, night, catalog) <= 0 or not all(
                map(math.isfinite, (ra, dec, snr, probability, velocity, error))
            ):
                continue
            if (
                probability < 0.75
                or snr <= 0
                or not 0 < error <= 90
                or abs(velocity) > 1000
            ):
                continue
            name = f"spec-{field:06d}-{night}-{catalog}.fits"
            locator = f"{SDSS_ROOT}/{field:06d}/{night}/{name}"
            yield visit(
                f"sdss:dr19:wd:corv:{name}",
                "sdss",
                "dr19",
                "wd",
                "CORV",
                source,
                ra,
                dec,
                night,
                snr,
                velocity,
                error,
                "survey_native",
                {"format": "boss", "url": locator},
                granularity="visit_coadd",
                rv_metadata_url=SDSS_TABLE,
                p_da=probability,
            )


def csv_rows(path):
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", newline="", encoding="utf-8") as handle:
        yield from csv.DictReader(handle)


def desi_coordinates(name):
    match = DESI_NAME.fullmatch(name)
    if match is None:
        return None
    h, m, s, sign, d, dm, ds = match.groups()
    ra = 15 * (int(h) + int(m) / 60 + float(s) / 3600)
    dec = (int(d) + int(dm) / 60 + float(ds) / 3600) * (
        -1 if sign == "-" else 1
    )
    return ra, dec


def exposure_key(row):
    return (
        row["WDJname"],
        *(row[k].removesuffix(".0") for k in ("NIGHT", "EXPOSURE", "FIBER")),
    )


def desi_visits(catalog, exposures, velocities):
    stars = {}
    for row in csv_rows(catalog):
        name = row["WDJname"]
        source = GAIA.fullmatch(row["designation"])
        coords = desi_coordinates(name)
        if (
            row["primary"] == "True"
            and row["specType"] in WD_TYPES
            and finite(row["specType_confidence"], 0) >= 0.7
            and 0 <= finite(row["fluxContamination_DESI"], 1) < 0.15
            and source
            and coords
        ):
            stars[name] = (source[1], coords, row)

    metadata = {}
    for row in csv_rows(exposures):
        key = exposure_key(row)
        if row["WDJname"] not in stars:
            continue
        snr = finite(row["SNmeasured_B"], 0)
        mask = finite(row["fractionMasked_B"], 1)
        start = finite(row["MJD"])
        duration = finite(row["EXPTIME"])
        if (
            snr >= 10
            and 0 <= mask <= 0.12
            and start > 0
            and duration > 0
            and all(value.isdecimal() for value in (*key[1:], row["TARGETID"]))
        ):
            metadata[key] = (row, snr, start, duration)
    for row in csv_rows(velocities):
        key = exposure_key(row)
        if key not in metadata or row["fitType"] != "spectroscopic":
            continue
        name, night, exposure, fiber = key
        source, (ra, dec), star = stars[name]
        if row["model"] != star["model"]:
            continue
        blue, blue_error, red, red_error = (
            finite(row[k]) for k in ("RV_B", "RV_B_error", "RV_R", "RV_R_error")
        )
        if not 0 < blue_error <= 45 or not abs(blue) < 600:
            continue
        # Keep one arm's zero point across all visits. Use a precise red arm
        # only to reject a discordant blue measurement.
        if (
            0 < red_error <= 60
            and abs(red) < 600
            and abs(red - blue) > max(42, 3 * math.hypot(blue_error, red_error))
        ):
            continue
        meta, snr, start, duration = metadata[key]
        spectrum = {
            "format": "desi-wd",
            "url": f"{WARWICK}/J{name[3:7]}/{name}/{name}_DESI_DR1_spectra.tar.gz",
            "expid": int(exposure),
            "fiber": int(fiber),
            "targetid": meta["TARGETID"],
        }
        timing = finite(meta["BMJD"])
        extra = {"archive_bmjd": timing} if math.isfinite(timing) else {}
        yield visit(
            f"desi:dr1:wd:swan-blue:{night}:{exposure}:{fiber}",
            "desi",
            "dr1",
            "wd",
            "SwanBlue",
            source,
            ra,
            dec,
            start + duration / 172800,
            snr,
            blue,
            blue_error,
            "barycentric",
            spectrum,
            exposure_id=exposure,
            night=night,
            exptime_s=duration,
            granularity="exposure",
            rv_metadata_url=DESI_TABLES,
            wd_model=row["model"],
            **extra,
        )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sdss",
        type=Path,
        help="SDSSV_DA_df.fits from the DR19 white dwarf properties VAC",
    )
    parser.add_argument(
        "--desi", type=Path, nargs=3, metavar=("CATALOG", "EXPOSURES", "RVS")
    )
    parser.add_argument(
        "--output",
        required=True,
        type=Path,
        help="Normalized JSONL or JSONL.gz",
    )
    args = parser.parse_args()
    if not (args.sdss or args.desi):
        parser.error("Provide --sdss or --desi")
    rows = chain(
        sdss_visits(args.sdss) if args.sdss else (),
        desi_visits(*args.desi) if args.desi else (),
    )
    opener = gzip.open if args.output.suffix == ".gz" else open
    with opener(args.output, "wt", encoding="utf-8") as out:
        for row in rows:
            out.write(json.dumps(row, allow_nan=False) + "\n")


if __name__ == "__main__":
    main()
