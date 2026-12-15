"""Euclid DR1 photometric redshifts, from IRSA's HATS mirror on S3.

Deep fields only: IRSA has not yet published the Wide photo-z as HATS. Adding
it then takes an entry in `SURVEYS` and dropping Wide twins of Deep objects,
as `euclid_dr1_spe` does.

Kept: rows with `phz_flags` 0 that PHZ accepts as a galaxy and not as a star,
which is what a host redshift needs. The 601-point PDF is not read.

Each row also gets its MER morphology `flux_radius`, a half-light radius in
0.1" MER pixels, as `r_half_arcsec`, so host association can place galaxies too
faint for Legacy Survey. The morphology table is partitioned more coarsely than
PHZ, so a chunk reads the rows of the overlapping morphology partitions inside
its own HEALPix pixel. `mag_vis` is the unified VIS flux as an AB magnitude.
"""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from .. import hats
from ..base import Chunk, ensure_dir
from ..http import log

ID = "euclid-dr1-phz"

ROOT = "nasa-irsa-euclid-dr1/contributed/dr1/hats/reformatted_catalogs"

#: Chunk-id prefix to IRSA's table name.
SURVEYS = {"deep": "phz_photo_z_deep_survey"}

#: The MER morphology table of each survey.
MORPHOLOGY = {"deep": "mer_morphology_deep_survey"}

#: MER mosaic pixel, arcsec.
PIXEL_ARCSEC = 0.1

#: `phz_classification` bits.
STAR, GALAXY = 1, 2

COLUMNS = [
    "object_id",
    "ra_from_object_id",
    "dec_from_object_id",
    "phz_median",
    "phz_70_int",
    "phz_90_int",
    "phz_mode_1",
    "phz_mode_1_area",
    "phz_mode_2",
    "phz_mode_2_area",
    "phz_classification",
    "phz_flags",
    "phz_weight",
    "best_chi2",
    # The matching `fluxerr_*_unif` columns are published as all zeros.
    "flux_vis_unif",
    "flux_y_unif",
    "flux_j_unif",
    "flux_h_unif",
]

#: Interval columns published as two-element lists, stored as IRSA's TAP
#: service names them.
INTERVALS = ["phz_70_int", "phz_90_int"]


def _hats_root(name: str) -> str:
    return f"{ROOT}/{name}/euclid_dr1_reformatted_catalogs_{name}-hats"


def root(survey: str) -> str:
    return _hats_root(SURVEYS[survey])


def morphology_root(survey: str) -> str:
    return _hats_root(MORPHOLOGY[survey])


def _filesystem():
    return hats.s3()


def list_chunks() -> list[Chunk]:
    chunks = []
    for survey in SURVEYS:
        parts = hats.partitions(_filesystem(), root(survey))
        log(f"Euclid DR1 PHZ {survey}: {len(parts)} partitions")
        chunks += [
            Chunk(
                id=f"{survey}_order{p.order}_pix{p.pixel}",
                label=f"{survey}, HEALPix order {p.order} pixel {p.pixel}",
            )
            for p in parts
        ]
    return chunks


def _parse_chunk_id(chunk_id: str) -> tuple[str, hats.Partition]:
    try:
        survey, order, pixel = chunk_id.split("_")
        if survey not in SURVEYS:
            raise ValueError(survey)
        return survey, hats.Partition(
            int(order.removeprefix("order")), int(pixel.removeprefix("pix"))
        )
    except ValueError as e:
        raise ValueError(f"malformed Euclid PHZ chunk id {chunk_id!r}") from e


def half_light_radii(survey: str, partition: hats.Partition) -> pa.Table:
    """`object_id` and `flux_radius` of the morphology rows inside `partition`."""
    fs = _filesystem()
    shift = 2 * (29 - partition.order)
    inside = (pc.field("_healpix_29") >= partition.pixel << shift) & (
        pc.field("_healpix_29") < (partition.pixel + 1) << shift
    )
    tables = [
        hats.read(
            fs,
            morphology_root(survey),
            part,
            ["object_id", "flux_radius"],
            inside,
        )
        for part in hats.partitions(fs, morphology_root(survey))
        if part.overlaps(partition)
    ]
    if not tables:
        return pa.table(
            {
                "object_id": pa.array([], pa.int64()),
                "flux_radius": pa.array([], pa.float64()),
            }
        )
    return pa.concat_tables(tables, promote_options="permissive")


def _with_sizes(table: pa.Table, radii: pa.Table) -> pa.Table:
    """`r_half_arcsec` from the morphology join, and `mag_vis` from the VIS flux."""
    table = table.join(radii, keys="object_id", join_type="left outer").sort_by(
        "object_id"
    )
    radius = pc.cast(table.column("flux_radius"), pa.float64())
    radius = pc.if_else(
        pc.greater(radius, 0.0), pc.multiply(radius, PIXEL_ARCSEC), None
    )
    table = table.drop_columns(["flux_radius"]).append_column(
        "r_half_arcsec", radius
    )
    flux = pc.cast(table.column("flux_vis_unif"), pa.float64())
    positive = pc.greater(flux, 0.0)
    mag = pc.add(
        pc.multiply(pc.log10(pc.if_else(positive, flux, 1.0)), -2.5), 23.9
    )
    return table.append_column("mag_vis", pc.if_else(positive, mag, None))


def galaxies(survey: str, partition: hats.Partition) -> pa.Table:
    """The rows of `partition` PHZ is confident are galaxies, with their sizes."""
    classification = pc.field("phz_classification")
    where = (
        (pc.field("phz_flags") == 0)
        & (pc.bit_wise_and(classification, GALAXY) != 0)
        & (pc.bit_wise_and(classification, STAR) == 0)
    )
    table = hats.read(_filesystem(), root(survey), partition, COLUMNS, where)
    for name in INTERVALS:
        bounds = table.column(name)
        index = table.schema.get_field_index(name)
        table = table.remove_column(index)
        for i in (1, 2):
            bound = pc.list_element(bounds, i - 1)
            table = table.add_column(index + i - 1, f"{name}_{i}", bound)
    table = table.rename_columns(
        {"ra_from_object_id": "ra", "dec_from_object_id": "dec"}
    )
    table = _with_sizes(table, half_light_radii(survey, partition))
    return table.append_column("survey", pa.array([survey] * len(table)))


def fetch_chunk(chunk_id: str, dest: Path) -> list[Path]:
    survey, partition = _parse_chunk_id(chunk_id)
    path = ensure_dir(dest) / f"{chunk_id}.parquet"
    table = galaxies(survey, partition)
    pq.write_table(table, path)
    log(f"Euclid DR1 PHZ {chunk_id}: {len(table)} galaxies")
    return [path]
