"""Serve version-pinned ONNX inference through direct and queued requests."""

import argparse
import hmac
import json
import os
import socket
import threading
import time
from dataclasses import dataclass
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from uuid import UUID

import numpy as np
import onnxruntime as ort
from applecider_wire import (
    BATCH_LIMIT,
    BODY_LIMIT,
    BTSBOT_INPUTS,
    INPUTS,
    OUTPUTS,
    encode,
    model_digest,
    read_batch,
)
from inference_queue import Jobs


def session(model, gpu, *, allow_tf32=True):
    if gpu:
        ort.preload_dlls(directory="")
        if "CUDAExecutionProvider" not in ort.get_available_providers():
            raise RuntimeError("CUDA execution provider is unavailable")
    options = ort.SessionOptions()
    options.intra_op_num_threads = 1
    options.inter_op_num_threads = 1
    providers = ["CPUExecutionProvider"]
    if gpu:
        providers.insert(
            0,
            (
                "CUDAExecutionProvider",
                {
                    "cudnn_conv_use_max_workspace": "0",
                    "arena_extend_strategy": "kSameAsRequested",
                    "use_tf32": "1" if allow_tf32 else "0",
                },
            ),
        )
    model_session = ort.InferenceSession(
        model, sess_options=options, providers=providers
    )
    if gpu and model_session.get_providers()[0] != "CUDAExecutionProvider":
        raise RuntimeError("ONNX Runtime did not initialize CUDA")
    model_session.disable_fallback()
    return model_session


def predict(model_session, inputs, batch_size, output_names=OUTPUTS):
    real = next(iter(inputs.values())).shape[0]
    if not 1 <= real <= batch_size:
        raise ValueError("Batch exceeds worker capacity")
    if real < batch_size:
        inputs = {
            name: np.concatenate(
                (value, np.repeat(value[:1], batch_size - real, axis=0))
            )
            for name, value in inputs.items()
        }
    outputs = [
        np.asarray(value[:real], dtype="<f4").reshape(real, -1)
        for value in model_session.run(list(output_names), inputs)
    ]
    if any(
        value.ndim != 2 or value.shape[0] != real or not np.isfinite(value).all()
        for value in outputs
    ):
        raise ValueError("Invalid model output")
    return outputs


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self):
        super().setup()
        self.connection.settimeout(40)

    def log_message(self, *_):
        pass

    def reply(self, status, payload, mime="application/json"):
        self.close_connection = True
        try:
            self.send_response(status)
            self.send_header("Content-Type", mime)
            self.send_header("Content-Length", str(len(payload)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Connection", "close")
            self.end_headers()
            self.wfile.write(payload)
        except (BrokenPipeError, ConnectionResetError):
            if status == 200 and self.path == "/v1/predict":
                print("prediction response disconnected", flush=True)

    def authenticated(self):
        token = self.headers.get("Authorization", "").encode()
        return hmac.compare_digest(token, self.server.auth)

    def reply_result(self, status, payload):
        self.reply(
            status,
            payload,
            "application/octet-stream" if status == 200 else "application/json",
        )

    def job_key(self):
        pieces = self.path.split("/")
        if len(pieces) != 5 or pieces[:3] != ["", "v1", "jobs"]:
            return None
        name, job_id = pieces[3:]
        if name not in self.server.models:
            return None
        try:
            return name, str(UUID(job_id))
        except ValueError:
            return None

    def do_POST(self):
        if not self.authenticated():
            return self.reply(401, b"{}")
        job_key = self.job_key()
        legacy = self.path == "/v1/predict"
        name = (
            job_key[0]
            if job_key
            else "applecider"
            if legacy
            else self.path.removeprefix("/v1/predict/")
        )
        model = self.server.models.get(name)
        if model is None or (
            not job_key and not legacy and self.path != "/v1/predict/" + name
        ):
            return self.reply(404, b"{}")
        try:
            length = int(self.headers.get("Content-Length", "0"))
            if not 1 <= length <= BODY_LIMIT:
                return self.reply(413, b"{}")
            body = self.read_body(length)
            if body is None:
                return self.reply(408, b"{}")
            ids, inputs = read_batch(
                body, model.layout, None if legacy else model.digest
            )
            if job_key:
                return self.reply_result(
                    *self.server.jobs.submit(
                        job_key, sha256(body).digest(), model, ids, inputs
                    )
                )
            if not self.server.available.acquire(blocking=False):
                return self.reply(429, b"{}")
            try:
                return self.reply_result(200, self.server.run_model(model, ids, inputs))
            finally:
                self.server.available.release()
        except (ValueError, OSError, KeyError, TypeError):
            return self.reply(400, b"{}")
        except Exception as error:  # noqa: BLE001 - isolate provider failures to one job
            print(f"Inference failed: {type(error).__name__}", flush=True)
            return self.reply(500, b"{}")

    def read_body(self, length):
        start = time.monotonic()
        body = bytearray()
        mss = self.connection.getsockopt(socket.IPPROTO_TCP, socket.TCP_MAXSEG)
        print(f"upload started bytes={length} tcp_mss={mss}", flush=True)
        try:
            while len(body) < length:
                block = self.rfile.read1(min(65_536, length - len(body)))
                if not block:
                    break
                body.extend(block)
        except OSError:
            pass
        elapsed = time.monotonic() - start
        print(
            f"upload finished received={len(body)} expected={length} seconds={elapsed:.3f}",
            flush=True,
        )
        return body if len(body) == length else None

    def do_GET(self):
        if self.path == "/readyz":
            return self.reply(200, b"{}")
        if not self.authenticated():
            return self.reply(401, b"{}")
        job_key = self.job_key()
        if job_key is None:
            return self.reply(404, b"{}")
        self.reply_result(*self.server.jobs.get(job_key))


@dataclass
class LoadedModel:
    digest: str
    session: ort.InferenceSession
    layout: dict
    outputs: tuple


class Server(ThreadingHTTPServer):
    pad_batches = True

    def run_model(self, model, ids, inputs):
        start = time.perf_counter()
        batch_size = self.batch_size if self.pad_batches else len(ids)
        outputs = predict(model.session, inputs, batch_size, model.outputs)
        header = {
            "version": 1,
            "candids": ids,
            "model_sha256": model.digest,
            "widths": [value.shape[1] for value in outputs],
            "provider": model.session.get_providers()[0],
            "inference_ms": (time.perf_counter() - start) * 1000,
        }
        result = encode(header, outputs)
        print(
            f"prediction response bytes={len(result)} inference_ms={header['inference_ms']:.1f}",
            flush=True,
        )
        return result

    def run_queued(self, model, ids, inputs):
        with self.available:
            return self.run_model(model, ids, inputs)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--model")
    parser.add_argument("--btsbot-model")
    parser.add_argument("--batch-size", type=int, default=BATCH_LIMIT)
    parser.add_argument("--listen", default="0.0.0.0:8080")
    parser.add_argument("--tcp-mss", type=int)
    parser.add_argument("--cpu", action="store_true")
    parser.add_argument("--disable-tf32", action="store_true")
    args = parser.parse_args()
    if not (args.model or args.btsbot_model):
        parser.error("Set --model or --btsbot-model")
    if not 1 <= args.batch_size <= BATCH_LIMIT:
        parser.error("invalid batch size")
    auth = os.environ.get("APPLECIDER_REPLAY_TOKEN", "")
    if len(auth) < 32:
        parser.error("APPLECIDER_REPLAY_TOKEN must be set")
    models = {}
    for name, path, layout, outputs, pinned in (
        ("applecider", args.model, INPUTS, OUTPUTS, True),
        ("btsbot", args.btsbot_model, BTSBOT_INPUTS, ("logits",), False),
    ):
        if path:
            digest = model_digest(path) if pinned else model_digest(path, expected=None)
            models[name] = LoadedModel(
                digest,
                session(path, not args.cpu, allow_tf32=not args.disable_tf32),
                layout,
                outputs,
            )
    host, port = args.listen.rsplit(":", 1)
    with Server((host, int(port)), Handler, bind_and_activate=False) as server:
        if args.tcp_mss:
            server.socket.setsockopt(
                socket.IPPROTO_TCP, socket.TCP_MAXSEG, args.tcp_mss
            )
        server.server_bind()
        server.server_activate()
        server.auth = ("Bearer " + auth).encode()
        server.models = models
        server.batch_size = args.batch_size
        server.available = threading.BoundedSemaphore()
        server.jobs = Jobs(server.run_queued)
        print(
            json.dumps(
                {
                    "status": "ready",
                    "batch_size": args.batch_size,
                    "models": {name: model.digest for name, model in models.items()},
                }
            ),
            flush=True,
        )
        server.serve_forever()


if __name__ == "__main__":
    main()
