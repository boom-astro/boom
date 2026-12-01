"""Binary batch format shared by the AppleCiDEr server and replay client."""
import hashlib
import json
import struct
from pathlib import Path

import numpy as np

INPUTS = {
    "tempo_x": ((512, 5), "<f4"),
    "tempo_pad_mask": ((512,), "?"),
    "tempo_global": ((24,), "<f4"),
    "metadata": ((55,), "<f4"),
    "image": ((3, 63, 63), "<f4"),
}
OUTPUTS = ("probs", "alpha", "fusion_embedding")
MODEL_SHA256 = "6f8b8d8aea02e714942d793e7ae7b0fdc152f2fa0fb94170b7e682b37ed5f570"
BODY_LIMIT = 4 * 1024 * 1024
ROW_BYTES = 58696
BATCH_LIMIT = 64


def model_digest(path):
    with Path(path).open("rb") as file:
        digest = hashlib.file_digest(file, "sha256").hexdigest()
    if digest != MODEL_SHA256:
        raise ValueError("Unexpected AppleCiDEr model SHA-256")
    return digest


def encode(header, arrays):
    payload = json.dumps(header, separators=(",", ":")).encode()
    return struct.pack("<I", len(payload)) + payload + b"".join(
        np.ascontiguousarray(value).tobytes() for value in arrays
    )


def decode(body):
    if not 4 <= len(body) <= BODY_LIMIT:
        raise ValueError("Invalid message size")
    size = struct.unpack_from("<I", body)[0]
    if not 1 <= size <= min(16_384, len(body) - 4):
        raise ValueError("Invalid header size")
    header = json.loads(body[4:4 + size])
    if not isinstance(header, dict):
        raise ValueError("Invalid header")
    return header, memoryview(body)[4 + size:]


def read_batch(body):
    header, payload = decode(body)
    ids = header.get("candids")
    if (header.get("version") != 1 or not isinstance(ids, list)
            or not 1 <= len(ids) <= BATCH_LIMIT
            or any(type(value) is not int or value <= 0 for value in ids)
            or len(set(ids)) != len(ids)):
        raise ValueError("Invalid batch identifiers")
    if len(payload) != len(ids) * ROW_BYTES:
        raise ValueError("Invalid input tensor size")
    inputs = {}
    offset = 0
    for name, (shape, dtype) in INPUTS.items():
        count = len(ids) * int(np.prod(shape))
        value = np.frombuffer(payload, dtype=dtype, count=count, offset=offset)
        offset += value.nbytes
        if not np.isfinite(value).all():
            raise ValueError("Non-finite input")
        inputs[name] = value.reshape((len(ids), *shape))
    return ids, inputs


def read_result(body, ids, digest, shapes):
    header, payload = decode(body)
    if (header.get("version") != 1 or header.get("candids") != ids
            or header.get("model_sha256") != digest
            or header.get("widths") != [shape[1] for shape in shapes]):
        raise ValueError("Remote result identifiers, model, or shapes differ")
    outputs = []
    offset = 0
    for shape in shapes:
        count = int(np.prod(shape))
        value = np.frombuffer(payload, dtype="<f4", count=count, offset=offset).reshape(shape)
        offset += value.nbytes
        if not np.isfinite(value).all():
            raise ValueError("Non-finite remote output")
        outputs.append(value)
    if offset != len(payload):
        raise ValueError("Unexpected trailing output bytes")
    return header, outputs
