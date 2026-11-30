import gzip
import json
import sqlite3
import subprocess
import sys

import pytest

from boompy.archival_spectra.diff_spectrum_watchlist import run


def test_watchlist_release_replay(tmp_path):
    database = tmp_path / "index.sqlite"
    seed = tmp_path / "seed.csv"
    seed.write_text("gaia_dr3_source_id\n123\n456\n789\n")
    with sqlite3.connect(database) as db:
        db.executescript("""
            CREATE TABLE object(id TEXT PRIMARY KEY, gaia TEXT, name TEXT, ra REAL, dec REAL, candidate TEXT);
            CREATE TABLE observation(id TEXT PRIMARY KEY, object_id TEXT, visit TEXT, mjd REAL,
                survey TEXT, release TEXT, product TEXT, locator TEXT, details TEXT, quality TEXT,
                rv REAL, rv_error REAL, snr REAL, frame TEXT);
            CREATE TABLE native_alias(native TEXT, gaia_object TEXT, PRIMARY KEY (native, gaia_object));
            INSERT INTO object VALUES
                ('gaia-dr3:123','123','waiting',25.,30.,NULL),
                ('gaia-dr3:456','456','unambiguous',25.,30.,NULL),
                ('lamost:lrs:one',NULL,'native',25.,30.,NULL),
                ('lamost:lrs:two',NULL,'ambiguous',25.,30.,NULL);
            INSERT INTO native_alias VALUES ('lamost:lrs:one','gaia-dr3:456'),
                ('lamost:lrs:two','gaia-dr3:123'), ('lamost:lrs:two','gaia-dr3:456');
        """)

        def add(
            key,
            obj,
            visit,
            mjd,
            survey="lamost",
            product="lrs",
            quality='{"fibermask":0}',
        ):
            db.execute(
                "INSERT INTO observation VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                (
                    key,
                    obj,
                    visit,
                    mjd,
                    survey,
                    "release",
                    product,
                    '{"url":"https://example.org/spectrum"}',
                    None,
                    quality,
                    50.0,
                    1.0,
                    15.0,
                    "survey_native",
                ),
            )

        add("original", "lamost:lrs:one", "physical", 60000.0)
        add("ambiguous", "lamost:lrs:two", "unmatched", 60001.0)
        db.commit()
        before = tmp_path / "before"
        assert run(database, seed, before, 1) == {
            "matched_targets": 2,
            "missing_targets": 1,
            "changed_visits": 1,
            "changed_objects": 2,
            "targets_with_alerts": 0,
        }
        assert "gaia-dr3:123" in (before / "changed-objects.jsonl").read_text()

        add("alternate", "lamost:lrs:one", "physical", 60000.0)
        add("new-exposure", "lamost:lrs:one", "other", 60000.1)
        add(
            "first-new-survey",
            "gaia-dr3:456",
            "boss-night",
            59000.0,
            "sdss",
            "boss",
            '{"flag_bad":false,"flag_warn":false}',
        )
        add(
            "first",
            "gaia-dr3:123",
            "first-physical",
            59001.0,
            quality='{"fibermask":64}',
        )
        db.execute(
            "INSERT INTO object VALUES ('gaia-dr3:789','789','new target',25.,30.,NULL)"
        )
        add("first-after-missing", "gaia-dr3:789", "real", 61000.0)
        db.execute(
            "UPDATE observation SET release='reprocessed' WHERE id='original'"
        )
        db.commit()

        after = tmp_path / "after"
        result = run(database, seed, after, 2, before / "state.json")
        assert result["targets_with_alerts"] == 3
        report = json.loads((after / "gains.json").read_text())
        waiting, linked, new_target = report["objects"]
        assert waiting["first_linked_spectrum"] == {"id": "first"}
        assert waiting["new_usable_rv_nights"] == []
        assert linked["first_spectra_by_new_survey"] == [
            {"id": "first-new-survey", "survey": "sdss"}
        ]
        assert {r["id"] for r in linked["new_independent_visits"]} == {
            "first-new-survey",
            "new-exposure",
        }
        assert linked["new_usable_rv_nights"] == [
            {"id": "first-new-survey", "survey": "sdss", "night_mjd": 59000}
        ]
        assert new_target["first_linked_spectrum"] == {
            "id": "first-after-missing"
        }
        assert report["watchlist_links"]["alternate"] == ["gaia-dr3:456"]
        assert "ambiguous" not in report["watchlist_links"]

        out = tmp_path / "staged"
        subprocess.run(
            [
                sys.executable,
                "-m",
                "boompy.archival_spectra.export_archival_indices",
                str(database),
                str(out),
                "--revision",
                "2",
                "--watchlist-batch",
                str(after),
            ],
            check=True,
        )
        visit_part = next(
            out.glob(
                "staged/archival-spectroscopy/*/archival-spectrum-visits/*.gz"
            )
        )
        with gzip.open(visit_part, "rt") as stream:
            exported = {r["_id"]: r for r in map(json.loads, stream)}
        assert exported["alternate"]["watchlist_gain"] == {
            "watchlist_object_ids": ["gaia-dr3:456"]
        }

        unchanged = run(
            database, seed, tmp_path / "unchanged", 3, after / "state.json"
        )
        assert (
            unchanged["changed_visits"] == unchanged["targets_with_alerts"] == 0
        )
        db.execute("DELETE FROM observation WHERE id='original'")
        db.commit()
        with pytest.raises(ValueError, match="disappeared"):
            run(database, seed, tmp_path / "truncated", 3, after / "state.json")
        assert not (tmp_path / "truncated").exists()
