"""Gaia DR4: the manifest and the column projection, on a synthetic file with
every column ESA publishes."""

import pyarrow as pa
import pyarrow.fs as pafs
import pyarrow.parquet as pq
import pytest

from boompy.catalog.catalogs import gaia_dr4

#: ESA's gaia_source columns, in file order.
PUBLISHED = [
    "solution_id",
    "designation",
    "source_id",
    "winning_source_id_astro",
    "winning_source_id_phot",
    "random_index",
    "astrometry_origin",
    "unreliable_astrometry",
    "unreliable_g_photometry",
    "ref_epoch",
    "ra",
    "ra_error",
    "dec",
    "dec_error",
    "parallax",
    "parallax_error",
    "parallax_over_error",
    "pm",
    "pmra",
    "pmra_error",
    "pmdec",
    "pmdec_error",
    "pseudocolour",
    "pseudocolour_error",
    "astrometric_params",
    "tentative_parallax_bias",
    "blended",
    "ra_dec_corr",
    "ra_parallax_corr",
    "ra_pmra_corr",
    "ra_pmdec_corr",
    "dec_parallax_corr",
    "dec_pmra_corr",
    "dec_pmdec_corr",
    "parallax_pmra_corr",
    "parallax_pmdec_corr",
    "pmra_pmdec_corr",
    "ra_pseudocolour_corr",
    "dec_pseudocolour_corr",
    "parallax_pseudocolour_corr",
    "pmra_pseudocolour_corr",
    "pmdec_pseudocolour_corr",
    "astrometric_n_obs_al",
    "astrometric_n_obs_ac",
    "astrometric_n_good_obs_al",
    "astrometric_gof_al",
    "astrometric_chi2_al",
    "astrometric_excess_noise",
    "astrometric_primary_flag",
    "rv_used_in_astrometry",
    "nu_eff_used_in_astrometry",
    "astrometric_matched_transits",
    "visibility_periods_used",
    "astrometric_sigma5d_max",
    "ipd_gof_harmonic_amplitude",
    "ipd_gof_harmonic_phase",
    "ipd_frac_multi_peak",
    "ipd_frac_odd_win",
    "ipd_frac_high_gof",
    "ruwe",
    "g_photometry_origin",
    "phot_g_n_obs",
    "phot_g_mean_flux",
    "phot_g_mean_flux_error",
    "phot_g_mean_flux_over_error",
    "phot_g_mean_mag",
    "colour_origin",
    "phot_bp_n_obs",
    "phot_bp_mean_flux",
    "phot_bp_mean_flux_error",
    "phot_bp_mean_flux_over_error",
    "phot_bp_mean_mag",
    "phot_rp_n_obs",
    "phot_rp_mean_flux",
    "phot_rp_mean_flux_error",
    "phot_rp_mean_flux_over_error",
    "phot_rp_mean_mag",
    "phot_proc_flag",
    "bp_rp",
    "radial_velocity_origin",
    "radial_velocity",
    "radial_velocity_error",
    "rv_nb_transits",
    "rv_expected_sig_to_noise",
    "rv_renormalised_gof",
    "rv_invalid_reason",
    "rv_single_outlier_probability",
    "has_systemic_rv",
    "vbroad_origin",
    "vbroad",
    "vbroad_error",
    "vbroad_nb_transits",
    "vbroad_invalid_reason",
    "grvs_mag",
    "grvs_mag_error",
    "grvs_mag_nb_transits",
    "grvs_mag_invalid_reason",
    "rvs_spec_sig_to_noise",
    "rv_assumed_sb2",
    "fraction_double_lined",
    "fraction_emission_lines",
    "external_apparent_grvs",
    "external_apparent_grvs_origin",
    "phot_variable_flag",
    "phot_variable_score",
    "phot_variable_best_class",
    "classprob_dsc_combmod_quasar",
    "classprob_dsc_combmod_galaxy",
    "classprob_dsc_combmod_star",
    "distance_gspphot",
    "ap_origin",
    "teff",
    "logg",
    "mh",
    "extinction_origin",
    "ag",
    "ebpminrp",
    "l",
    "b",
    "ecl_lon",
    "ecl_lat",
    "healpix_id",
    "healpix29",
]

CHUNK = "region=A000/sector_001/GaiaSource_A000_001_001.parquet"


@pytest.fixture
def bucket(tmp_path, monkeypatch):
    monkeypatch.setattr(gaia_dr4, "ROOT", str(tmp_path / "data"))
    monkeypatch.setattr(gaia_dr4, "_filesystem", pafs.LocalFileSystem)
    path = tmp_path / "data" / CHUNK
    path.parent.mkdir(parents=True)
    columns = {name: [1.0, 2.0] for name in PUBLISHED}
    columns["source_id"] = [7, 8]
    columns["phot_variable_flag"] = ["VARIABLE", "NOT_AVAILABLE"]
    pq.write_table(pa.table(columns), path)
    return tmp_path


def test_published_columns_cover_the_projection():
    assert len(PUBLISHED) == 123
    assert set(gaia_dr4.COLUMNS) <= set(PUBLISHED)


def test_a_chunk_keeps_only_the_projected_columns(bucket):
    [path] = gaia_dr4.fetch_chunk(CHUNK, bucket / "out")
    assert path.name == "GaiaSource_A000_001_001.parquet"
    table = pq.read_table(path)
    assert table.column_names == gaia_dr4.COLUMNS
    assert table.column("source_id").to_pylist() == [7, 8]


def test_a_rerun_replaces_a_partial_chunk(bucket):
    out = bucket / "out"
    out.mkdir()
    (out / "GaiaSource_A000_001_001.parquet").write_bytes(b"PAR1 truncated")
    [path] = gaia_dr4.fetch_chunk(CHUNK, out)
    assert pq.read_table(path).num_rows == 2


def test_chunk_ids_come_from_the_manifest(monkeypatch):
    first = "region=000/sector_001/GaiaSource_000_001_001.parquet"
    manifest = f"./data/{first}\t250284572\n./data/{CHUNK}\t311543291\n"
    monkeypatch.setattr(gaia_dr4, "_manifest", lambda: manifest)
    chunks = gaia_dr4.list_chunks()
    assert [c.id for c in chunks] == [first, CHUNK]
    assert chunks[1].label == "GaiaSource_A000_001_001.parquet"


@pytest.mark.parametrize(
    "line", ["./data/../secrets.parquet\t1", "./data/region=000/x.csv\t1"]
)
def test_an_unexpected_manifest_entry_fails_the_listing(monkeypatch, line):
    monkeypatch.setattr(gaia_dr4, "_manifest", lambda: line)
    with pytest.raises(RuntimeError, match="unexpected manifest entry"):
        gaia_dr4.list_chunks()


def test_a_malformed_chunk_id_is_refused(tmp_path):
    with pytest.raises(ValueError, match="malformed"):
        gaia_dr4.fetch_chunk("../../etc/passwd", tmp_path)
