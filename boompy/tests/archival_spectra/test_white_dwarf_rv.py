import csv
import gzip
import json
import subprocess
import sys

import numpy as np
import pytest

from boompy.archival_spectra.measure_boss_balmer_rv import (
    BALMER,
    C,
    measure,
)
from boompy.archival_spectra.search_archival_rv import normalize
from boompy.archival_spectra.white_dwarf_rv import desi_visits


def table(path, rows):
    with path.open("w", newline="") as stream:
        write = csv.DictWriter(stream, fieldnames=rows[0])
        write.writeheader()
        write.writerows(rows)


def test_desi_joins_archive_ids_and_keeps_one_rv_arm(tmp_path):
    cat, exp, vel = (tmp_path / f"{name}.csv" for name in ("cat", "exp", "vel"))
    wd = "WDJ085252.86+514246.63"
    table(
        cat,
        [
            {
                "WDJname": wd,
                "designation": "Gaia DR3 1017136594580182400",
                "primary": "True",
                "specType": "DA",
                "specType_confidence": ".9",
                "fluxContamination_DESI": ".1",
                "model": "H",
            }
        ],
    )
    keys = [
        {
            "WDJname": wd,
            "NIGHT": str(20210101 + i),
            "EXPOSURE": str(123 + i),
            "FIBER": "0",
        }
        for i in range(3)
    ]
    table(
        exp,
        [
            dict(
                key,
                SNmeasured_B="14",
                fractionMasked_B=".04",
                MJD=str(59000 + i),
                EXPTIME="900",
                TARGETID="39700000000000333",
                BMJD="",
            )
            for i, key in enumerate(keys)
        ],
    )
    table(
        vel,
        [
            dict(
                {k: v + ".0" if k != "WDJname" else v for k, v in key.items()},
                fitType="spectroscopic",
                model="H" if i != 2 else "He",
                RV_B="48",
                RV_B_error="6",
                RV_R="98" if i == 1 else "52",
                RV_R_error="8",
            )
            for i, key in enumerate(keys)
        ],
    )
    [row] = desi_visits(cat, exp, vel)
    assert row["rv"]["value_km_s"] == 48 and row["exposure_id"] == "123"
    assert row["mjd"] == pytest.approx(59000 + 450 / 86400)
    assert row["spectrum"]["targetid"] == "39700000000000333"
    assert normalize(row, 10)[4] == "123"


def test_relative_boss_shift_and_sky_veto():
    x = np.arange(C * np.log(3900), C * np.log(9500), 24.0)
    sky_positions = C * np.log([7900, 8150, 8500, 8720, 8910, 9210])

    def spectra(star_shift, sky_movement, correction):
        centers = C * np.log(BALMER) + star_shift
        flux = 1 - 0.45 * np.exp(
            -0.5 * ((x[:, None] - centers) / 320) ** 2
        ).sum(axis=1)
        sky = np.exp(
            -0.5 * ((x[:, None] - sky_positions - sky_movement) / 28) ** 2
        ).sum(axis=1)
        return (x, flux), (x, sky), correction, 900.0

    anchor = spectra(0, 0, 0)
    shift, error, lines, sky = measure(anchor, spectra(146, -45, 45))
    assert shift == pytest.approx(146, abs=12)
    assert sky == pytest.approx(-45, abs=6)
    assert len(lines) == 4 and error > 0
    with pytest.raises(ValueError, match="Sky-line registration"):
        measure(anchor, spectra(146, 45, 45))


def test_ranker_keeps_different_relative_anchors_apart(tmp_path):
    path = tmp_path / "relative.jsonl"
    output = tmp_path / "ranked.jsonl.gz"
    base = {
        "survey": "sdss",
        "release": "dr20",
        "product": "boss-balmer",
        "gaia_dr3_source_id": "123",
        "ra": 15.0,
        "dec": 3.0,
        "snr": 30.0,
        "quality": {"accepted": True},
    }

    def row(i, ref, value):
        return dict(
            base,
            _id=f"visit-{i}",
            mjd=59000 + i,
            rv_reference_id=ref,
            rv={
                "method": "BalmerCCF",
                "frame": "relative",
                "value_km_s": value,
                "error_km_s": 9.0,
            },
        )

    path.write_text(
        "\n".join(
            map(
                json.dumps,
                [
                    row(1, "ref:a", 0),
                    row(2, "ref:a", 200),
                    row(3, "ref:b", -400),
                ],
            )
        )
        + "\n"
    )
    subprocess.run(
        [
            sys.executable,
            "-m",
            "boompy.archival_spectra.search_archival_rv",
            "--white-dwarf-visits",
            str(path),
            "--output",
            str(output),
        ],
        check=True,
    )
    with gzip.open(output, "rt") as stream:
        [one] = list(map(json.loads, stream))
    assert one["delta_km_s"] == 200
    assert one["method"] == "BalmerCCF"
    assert {r["rv_reference_id"] for r in one["best_pair"]} == {"ref:a"}
