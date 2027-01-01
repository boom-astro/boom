#!/usr/bin/env python3
"""Rewrite src/utils/{roman,jwst}_orbit.txt, their geocentric orbits, from JPL Horizons.

Horizons extends its tracked orbit with a prediction, which drifts from the
true one until the table is rewritten.
"""

import re
import urllib.parse
import urllib.request
from pathlib import Path

TABLES = Path(__file__).parents[1] / "src/utils"
URL = "https://ssd.jpl.nasa.gov/api/horizons.api"
# Horizons' number, the first and last day to ask for, and the step in days.
SPACECRAFT = {
    "Roman": ("-211", "2026-09-10", None, 2),
    "JWST": ("-170", "2022-02-01", "2028-01-01", 4),
}
QUERY = {
    "format": "text",
    "CENTER": "'500@399'",
    "EPHEM_TYPE": "VECTORS",
    "REF_PLANE": "FRAME",
    "OUT_UNITS": "KM-S",
    "VEC_TABLE": "2",
    "CSV_FORMAT": "YES",
}


def fetch(number: str, start: str, stop: str, step: int) -> str:
    asked = {
        "COMMAND": f"'{number}'",
        "START_TIME": f"'{start}'",
        "STOP_TIME": f"'{stop}'",
        "STEP_SIZE": f"'{step} d'",
    }
    query = urllib.parse.urlencode({**QUERY, **asked})
    with urllib.request.urlopen(f"{URL}?{query}", timeout=60) as response:
        return response.read().decode()


def update(name: str, number: str, start: str, end: str | None, step: int) -> None:
    header = fetch(number, "2026-09-10", "2026-09-20", step)
    tracked = re.search(
        r"(?:Last tracking data was|tracking data through) ([^,.]+)[,.]", header
    )
    end = (
        end
        or re.findall(r"^ RST_EPH\S+.*\s(\d{4}-[A-Z][a-z]{2}-\d{2}) ", header, re.M)[-1]
    )
    table = fetch(number, start, end, step)
    rows = table.split("$$SOE")[1].split("$$EOE")[0].strip().splitlines()
    lines = [
        f"# {name} from the Earth's center, ICRF: JD (TDB), x, y, z (km), vx, vy, vz (km/s).",
        f"# JPL Horizons {number}, tracked to {tracked[1] if tracked else 'an unstated date'}, predicted after.",
    ]
    states = [[field.strip() for field in row.split(",")] for row in rows]
    places = [[float(value) for value in state[2:5]] for state in states]
    for k, (jd, _, *state) in enumerate(states):
        # Where the orbit files leave a gap, Horizons freezes it or puts it at the origin.
        if (
            not any(places[k])
            or places[k] in places[max(k - 1, 0) : k] + places[k + 1 : k + 2]
        ):
            continue
        position = [f"{value:.1f}" for value in places[k]]
        velocity = [f"{float(value):.7f}" for value in state[3:6]]
        lines.append(",".join([f"{float(jd):.1f}", *position, *velocity]))
    (TABLES / f"{name.lower()}_orbit.txt").write_text("\n".join(lines) + "\n")
    print(f"{name}: {len(lines) - 2} of {len(rows)} epochs to {end}")


def main() -> None:
    for name, orbit in SPACECRAFT.items():
        update(name, *orbit)


if __name__ == "__main__":
    main()
