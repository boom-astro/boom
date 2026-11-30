import json
import subprocess
import sys

import numpy as np
import pytest
from astropy.io import fits

from boompy.archival_spectra.check_boss_exposures import (
    pair_lines,
    score_pairs,
    summarize_references,
)
from boompy.archival_spectra.measure_boss_balmer_rv import BALMER, C


def test_chromatic_veto_uses_paired_common_lines_and_keeps_next_pair():
    def exposure(i, velocity, line_shifts, reference=False):
        return {
            "id": str(i),
            "tai_begin": i * 86400.0,
            "tai_end": i * 86400.0 + 900.0,
            "rv_km_s": velocity,
            "effective_error_km_s": 15.0,
            "is_reference": reference,
            "line_rvs": {
                str(line): value for line, value in zip(BALMER, line_shifts)
            },
        }

    anchor = exposure(0, 0, [], True)
    wide = exposure(1, -140, [-212, -106, -77])
    consistent = exposure(2, -118, [-47, -72, -62, -107])
    check = score_pairs([anchor, wide, consistent], 30.0, 5.0, 0.5)
    assert check["status"] == "passed"
    assert check["best_nominal_pair"]["veto"] == "line_shift_spread"
    assert check["best_nominal_pair"]["line_spread_km_s"] == 135.0
    assert check["best_passing_pair"]["exposure_ids"] == ["0", "2"]
    assert score_pairs([anchor, wide], 30.0, 5.0, 0.5)["status"] == "vetoed"
    assert (
        pair_lines(anchor, exposure(3, 120, [80, 130]), 120)["veto"]
        == "fewer_than_three_common_lines"
    )
    assert (
        pair_lines(anchor, exposure(3, 120, [45, -15, 50]), 120)["veto"]
        == "disagreeing_shift_directions"
    )


def fake_boss(path, night, target, shift, ivar):
    x = np.arange(C * np.log(3900.0), C * np.log(9500.0), 24.0)
    centers = C * np.log(BALMER) + shift
    flux = 1 - 0.45 * np.exp(-0.5 * ((x[:, None] - centers) / 320.0) ** 2).sum(
        axis=1
    )
    sky_centers = C * np.log([7900.0, 8150.0, 8500.0, 8720.0, 8910.0, 9210.0])
    sky = np.exp(-0.5 * ((x[:, None] - sky_centers) / 28.0) ** 2).sum(axis=1)
    columns = [
        fits.Column(name="LOGLAM", format="D", array=x / (C * np.log(10.0))),
        fits.Column(name="FLUX", format="D", array=flux),
        fits.Column(name="IVAR", format="D", array=np.full(len(x), ivar)),
        fits.Column(name="SKY", format="D", array=sky),
        fits.Column(name="AND_MASK", format="J", array=np.zeros(len(x), int)),
    ]
    exp = fits.BinTableHDU.from_columns(columns, name=f"MJD_EXP_{night}-00")
    exp.header.update(
        {
            "MJD": night,
            "TAI-BEG": night * 86400.0 + 20000.0,
            "TAI-END": night * 86400.0 + 20900.0,
            "EXPTIME": 900.0,
            "HELIO_RV": 0.0,
            "EXPOSURE": night,
            "OBSERVAT": "APO",
        }
    )
    primary = fits.PrimaryHDU()
    primary.header.update({"RUN2D": "v6_2_1", "FIELDID": 15100, "MJD": night})
    spall = fits.BinTableHDU.from_columns(
        [fits.Column(name="CATALOGID", format="K", array=[target])],
        name="SPALL",
    )
    fits.HDUList([primary, spall, exp]).writeto(path)


def test_cli_checks_exposures_and_candidate_join(tmp_path):
    rows = []
    for night, shift, ivar in [(59000, 0.0, 900.0), (59001, 170.0, 625.0)]:
        name = f"spec-015100-{night}-456.fits"
        fake_boss(tmp_path / name, night, 456, shift, ivar)
        rows.append(
            {
                "_id": f"sdss:dr20:boss:{name}",
                "gaia_dr3_source_id": "123",
                "path": name,
                "spectrum": {"url": f"https://example.org/{name}"},
            }
        )
    manifest = tmp_path / "full.jsonl"
    manifest.write_text(
        "\n".join(
            map(
                json.dumps,
                [
                    *rows,
                    rows[1],
                    dict(
                        rows[0],
                        gaia_dr3_source_id="777",
                        path="unavailable.fits",
                    ),
                ],
            )
        )
        + "\n"
    )
    candidates = tmp_path / "candidates.jsonl"
    candidates.write_text(
        '{"source_id":"gaia-dr3:123"}\n{"source_id":"gaia-dr3:555"}\n'
    )
    output = tmp_path / "review.jsonl"
    subprocess.run(
        [
            sys.executable,
            "-m",
            "boompy.archival_spectra.check_boss_exposures",
            str(manifest),
            "--candidates",
            str(candidates),
            "--output",
            str(output),
        ],
        check=True,
    )
    accepted, missing = map(json.loads, output.read_text().splitlines())
    assert accepted["status"] == "passed"
    assert accepted["pairs_tested"] == 1
    assert accepted["best_passing_pair"]["delta_km_s"] == pytest.approx(
        170.0, abs=13.0
    )
    assert len(accepted["best_passing_pair"]["line_pair_shifts_km_s"]) == 4
    assert accepted["exposures"][0]["hdu"] == "MJD_EXP_59000-00"
    assert missing["gaia_dr3_source_id"] == "555"
    assert missing["status"] == "insufficient_exposures"
    assert accepted["reference_sensitive"] is False
    assert (
        accepted["scorable_references"] == accepted["passing_references"] == 2
    )
    assert missing["reference_sensitive"] is None


def test_reference_flag_distinguishes_disagreement_and_missing_coverage():
    def summary(*statuses):
        return summarize_references([{"status": s} for s in statuses])

    assert (
        summary("vetoed", "passed", "insufficient_exposures")[
            "reference_sensitive"
        ]
        is True
    )
    assert (
        summary("passed", "insufficient_exposures")["reference_sensitive"]
        is None
    )
    assert summary("vetoed", "below_threshold")["reference_sensitive"] is False
