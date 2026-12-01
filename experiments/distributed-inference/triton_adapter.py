"""Translate BOOM direct inference requests to Triton's loopback binary API."""

import http.client
import json
import os
import socket
import threading
from pathlib import Path

import numpy as np
from applecider_wire import (
    BATCH_LIMIT,
    BODY_LIMIT,
    BTSBOT_INPUTS,
    INPUTS,
    OUTPUTS,
    model_digest,
)
from applecider_worker import Handler, LoadedModel, Server

MODELS = {
    "applecider": ("cider_fusion_plus_embedding.onnx", INPUTS, (8, 8, 384), OUTPUTS),
    "btsbot": ("btsbot-v2.0.0.onnx", BTSBOT_INPUTS, (1,), ("logits",)),
}
MODEL_REPOSITORY = Path("/models")
MAX_IN_FLIGHT = 16


def triton_request(method, path, body=None, headers=None, timeout=0.9):
    conn = http.client.HTTPConnection("127.0.0.1", 8000, timeout=timeout)
    try:
        conn.request(method, path, body=body, headers=headers or {})
        response = conn.getresponse()
        return response.status, response.headers, response.read(BODY_LIMIT + 1)
    finally:
        conn.close()


class TritonSession:
    def __init__(self, name, widths):
        self.name = name
        self.widths = widths

    def get_providers(self):
        return ("Triton_ONNXRuntime_CUDA",)

    def run(self, outputs, inputs):
        info = []
        tensors = []
        for name, value in inputs.items():
            data = np.ascontiguousarray(value).tobytes()
            info.append(
                {
                    "name": name,
                    "shape": list(value.shape),
                    "datatype": "BOOL" if value.dtype == np.dtype("?") else "FP32",
                    "parameters": {"binary_data_size": len(data)},
                }
            )
            tensors.append(data)
        header = json.dumps(
            {
                "inputs": info,
                "outputs": [
                    {"name": name, "parameters": {"binary_data": True}}
                    for name in outputs
                ],
            }
        ).encode()
        try:
            status, headers, result = triton_request(
                "POST",
                f"/v2/models/{self.name}/versions/1/infer",
                header + b"".join(tensors),
                {
                    "Content-Type": "application/octet-stream",
                    "Inference-Header-Content-Length": str(len(header)),
                },
                timeout=2.0,
            )
        except (OSError, http.client.HTTPException) as exc:
            raise RuntimeError("Triton request failed") from exc
        if status != 200 or len(result) > BODY_LIMIT:
            raise RuntimeError(f"Triton infer returned HTTP {status}")
        try:
            return self.read_outputs(outputs, inputs, headers, result)
        except (ValueError, TypeError, KeyError) as exc:
            raise RuntimeError("Invalid Triton inference response") from exc

    def read_outputs(self, outputs, inputs, headers, result):
        offset = int(headers["Inference-Header-Content-Length"])
        if not 0 < offset <= min(16_384, len(result)):
            raise ValueError("Triton response header has invalid size")
        details = json.loads(result[:offset])
        if (
            details.get("model_name") != self.name
            or details.get("model_version") != "1"
        ):
            raise ValueError("Unexpected Triton model version")
        expected = dict(zip(outputs, self.widths, strict=True))
        rows = next(iter(inputs.values())).shape[0]
        arrays = {}
        for entry in details["outputs"]:
            name = entry["name"]
            width = expected[name]
            size = entry["parameters"]["binary_data_size"]
            if (
                name in arrays
                or entry["datatype"] != "FP32"
                or entry["shape"] != [rows, width]
            ):
                raise ValueError("Unexpected Triton tensor metadata")
            if size != 4 * rows * width or offset + size > len(result):
                raise ValueError("Unexpected Triton tensor size")
            arrays[name] = np.frombuffer(
                result, dtype="<f4", count=rows * width, offset=offset
            ).reshape(rows, width)
            offset += size
        if offset != len(result) or arrays.keys() != expected.keys():
            raise ValueError("Unexpected Triton response body")
        return [arrays[name] for name in outputs]


class TritonHandler(Handler):
    def do_GET(self):
        if self.path != "/readyz":
            return self.reply(404, b"{}")
        try:
            status, _, _ = triton_request("GET", "/v2/health/ready", timeout=0.4)
        except (OSError, http.client.HTTPException):
            status = 503
        return self.reply(200 if status == 200 else 503, b"{}")

    def do_POST(self):
        if self.path.startswith("/v1/jobs/"):
            return self.reply(404, b"{}")
        return super().do_POST()


class TritonServer(Server):
    pad_batches = False
    request_queue_size = 2 * MAX_IN_FLIGHT


def main():
    token = os.environ["APPLECIDER_REPLAY_TOKEN"]
    if len(token) < 32:
        raise ValueError("Bearer token must have at least 32 characters")
    with TritonServer(
        ("0.0.0.0", 8080), TritonHandler, bind_and_activate=False
    ) as server:
        server.socket.setsockopt(socket.IPPROTO_TCP, socket.TCP_MAXSEG, 1200)
        server.server_bind()
        server.server_activate()
        server.auth = ("Bearer " + token).encode()
        server.models = {
            name: LoadedModel(
                model_digest(MODEL_REPOSITORY / name / "1/model.onnx", expected=None),
                TritonSession(name, widths),
                layout,
                outputs,
            )
            for name, (_, layout, widths, outputs) in MODELS.items()
        }
        server.batch_size = BATCH_LIMIT
        server.available = threading.BoundedSemaphore(MAX_IN_FLIGHT)
        print(
            json.dumps(
                {
                    "models": {
                        name: model.digest for name, model in server.models.items()
                    }
                }
            ),
            flush=True,
        )
        server.serve_forever()


if __name__ == "__main__":
    main()
