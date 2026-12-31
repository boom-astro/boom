import re

import astropy.units as u
from astropy.coordinates import SkyCoord

from boompy.catalog.catalogs.gaia_dr4_lenses import read_lenses


def test_every_position_agrees_with_the_name_it_was_copied_with():
    table = read_lenses()
    names = table["name"].to_pylist()
    assert len(set(names)) == 63

    named = SkyCoord(
        [
            re.sub(
                r"DR4Gaia(\d\d)(\d\d)([\d.]+)([+-]\d\d)(\d\d)([\d.]+)",
                r"\1h\2m\3s \4d\5m\6s",
                name,
            )
            for name in names
        ]
    )
    listed = SkyCoord(
        table["ra"].to_pylist(), table["dec"].to_pylist(), unit="deg"
    )
    assert named.separation(listed).max() < 7 * u.arcsec
