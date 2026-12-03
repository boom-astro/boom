"""Build and encode spectrum events in the BOOM spectra schema."""

from __future__ import annotations

import hashlib
import io
import json
import math
from importlib import resources
from pathlib import Path

import fastavro

SCHEMA_VERSION = "0.1"
SURVEYS = ("FRITZ", "DESI", "SDSS", "LAMOST", "FOURMOST")

_CANDIDATE_REQUIRED = (
    "exposure_id",
    "revision",
    "pipeline",
    "jd",
    "ra",
    "dec",
    "coadd",
    "good",
)
_CANDIDATE_OPTIONAL = (
    "release",
    "instrument",
    "snr",
    "rv",
    "rv_err",
    "z",
    "z_err",
    "class",
    "subclass",
    "flags",
    "gaia_dr3_id",
    "fits_url",
    "fits_md5",
)


def load_schema() -> dict:
    text = resources.files(__package__).joinpath("alert.avsc").read_text()
    return fastavro.parse_schema(json.loads(text))


def topic(survey: str) -> str:
    return f"{survey.lower()}_spectra"


def candid(survey: str, exposure_id: str, pipeline: str, revision: int) -> int:
    """A positive 63-bit ID that is the same every time for one revision of one entry."""
    key = f"{survey}|{exposure_id}|{pipeline}|{revision}".encode()
    digest = hashlib.blake2b(key, digest_size=8).digest()
    return int.from_bytes(digest, "big") & 0x7FFF_FFFF_FFFF_FFFF


def _finite(value):
    if value is None:
        return None
    value = float(value)
    return value if math.isfinite(value) else None


def make_event(
    survey: str,
    object_id: str,
    candidate: dict,
    publisher: str,
    spectrum: dict | None = None,
) -> dict:
    """Fill the schema's optional fields and derive `candid` from the entry key."""
    survey = survey.upper()
    if survey not in SURVEYS:
        raise ValueError(f"{survey} is not a spectroscopic survey: {SURVEYS}")
    missing = [key for key in _CANDIDATE_REQUIRED if candidate.get(key) is None]
    if missing:
        raise ValueError(f"spectrum candidate is missing {missing}")
    unknown = set(candidate) - set(_CANDIDATE_REQUIRED + _CANDIDATE_OPTIONAL)
    unknown.discard("groups")
    if unknown:
        raise ValueError(
            f"spectrum candidate has unknown fields {sorted(unknown)}"
        )

    fields = {key: candidate.get(key) for key in _CANDIDATE_OPTIONAL}
    for key in ("snr", "rv", "rv_err", "z", "z_err"):
        fields[key] = _finite(fields[key])
    fields.update(
        exposure_id=str(candidate["exposure_id"]),
        revision=int(candidate["revision"]),
        pipeline=str(candidate["pipeline"]),
        jd=float(candidate["jd"]),
        ra=float(candidate["ra"]),
        dec=float(candidate["dec"]),
        coadd=bool(candidate["coadd"]),
        good=bool(candidate["good"]),
        groups=[int(group) for group in candidate.get("groups") or []],
    )
    if fields["gaia_dr3_id"] is not None:
        fields["gaia_dr3_id"] = str(fields["gaia_dr3_id"])
    if fields["flags"] is not None:
        fields["flags"] = int(fields["flags"])
    return {
        "schemavsn": SCHEMA_VERSION,
        "publisher": publisher,
        "candid": candid(
            survey,
            fields["exposure_id"],
            fields["pipeline"],
            fields["revision"],
        ),
        "objectId": str(object_id),
        "candidate": fields,
        "spectrum": spectrum,
    }


def encode(event: dict, schema: dict | None = None) -> bytes:
    """One event as an Avro object container, the framing BOOM's workers decode."""
    buffer = io.BytesIO()
    fastavro.writer(buffer, schema or load_schema(), [event], codec="null")
    return buffer.getvalue()


def decode(payload: bytes) -> dict:
    (event,) = fastavro.reader(io.BytesIO(payload))
    return event


class Publisher:
    """Sends encoded events to Kafka, or writes them to a directory for replay.

    Events are keyed by objectId so one object's spectra stay in order on one
    partition, which keeps concurrent workers off the same object document.
    """

    def __init__(
        self,
        survey: str,
        bootstrap_servers: str | None = None,
        output_dir: Path | None = None,
    ):
        if (bootstrap_servers is None) == (output_dir is None):
            raise ValueError(
                "give exactly one of bootstrap_servers or output_dir"
            )
        self.topic = topic(survey)
        self.schema = load_schema()
        self.output_dir = output_dir
        self.producer = None
        self.sent = 0
        self.failed = 0
        if bootstrap_servers is not None:
            from confluent_kafka import Producer

            self.producer = Producer({"bootstrap.servers": bootstrap_servers})
        else:
            output_dir.mkdir(parents=True, exist_ok=True)

    def send(self, event: dict) -> None:
        payload = encode(event, self.schema)
        if self.producer is not None:
            self.producer.produce(
                self.topic,
                value=payload,
                key=event["objectId"],
                on_delivery=self._delivered,
            )
            self.producer.poll(0)
        else:
            (self.output_dir / f"{event['candid']}.avro").write_bytes(payload)
        self.sent += 1

    def _delivered(self, error, _message) -> None:
        if error is not None:
            self.failed += 1

    def flush(self) -> None:
        if self.producer is not None:
            remaining = self.producer.flush(60)
            if remaining or self.failed:
                raise RuntimeError(
                    f"{remaining + self.failed} spectrum events were not delivered"
                )

    def close(self) -> None:
        self.flush()
