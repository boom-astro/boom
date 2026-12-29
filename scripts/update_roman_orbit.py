#!/usr/bin/env python3
"""Rewrite src/utils/roman_orbit.txt, Roman's geocentric orbit, from JPL Horizons.

Horizons extends its tracked orbit with a prediction, which drifts from the
true one until the table is rewritten.
"""

import re
import urllib.parse
import urllib.request
from pathlib import Path

TABLE = Path(__file__).parents[1] / "src/utils/roman_orbit.txt"
URL = "https://ssd.jpl.nasa.gov/api/horizons.api"
STEP_DAYS = 2
QUERY = {
    "format": "text",
    "COMMAND": "'-211'",
    "CENTER": "'500@399'",
    "EPHEM_TYPE": "VECTORS",
    "REF_PLANE": "FRAME",
    "OUT_UNITS": "KM-S",
    "VEC_TABLE": "2",
    "CSV_FORMAT": "YES",
    "START_TIME": "'2026-09-10'",
    "STEP_SIZE": f"'{STEP_DAYS} d'",
}


def fetch(stop: str) -> str:
    query = urllib.parse.urlencode({**QUERY, "STOP_TIME": f"'{stop}'"})
    with urllib.request.urlopen(f"{URL}?{query}", timeout=60) as response:
        return response.read().decode()


def main() -> None:
    header = fetch("2026-09-12")
    tracked = re.search(r"Last tracking data was ([^.]+)\.", header)
    end = re.findall(r"^ RST_EPH\S+.*\s(\d{4}-[A-Z][a-z]{2}-\d{2}) ", header, re.M)[-1]
    rows = fetch(end).split("$$SOE")[1].split("$$EOE")[0].strip().splitlines()
    lines = [
        "# Roman from the Earth's center, ICRF: JD (TDB), x, y, z (km), vx, vy, vz (km/s).",
        f"# JPL Horizons -211, tracked to {tracked[1] if tracked else 'an unstated date'}, predicted after.",
    ]
    states = [[field.strip() for field in row.split(",")] for row in rows]
    places = [[float(value) for value in state[2:5]] for state in states]
    for k, (jd, _, *state) in enumerate(states):
        # Where its orbit files leave a gap, Horizons freezes Roman or puts it at the origin.
        if (
            not any(places[k])
            or places[k] in places[max(k - 1, 0) : k] + places[k + 1 : k + 2]
        ):
            continue
        position = [f"{value:.1f}" for value in places[k]]
        velocity = [f"{float(value):.7f}" for value in state[3:6]]
        lines.append(",".join([f"{float(jd):.1f}", *position, *velocity]))
    TABLE.write_text("\n".join(lines) + "\n")
    print(f"{len(lines) - 2} of {len(rows)} epochs to {end}")


if __name__ == "__main__":
    main()
