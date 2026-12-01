import http.client
import json
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

import numpy as np
from applecider_wire import BTSBOT_INPUTS, INPUTS, OUTPUTS, encode, read_result
from applecider_worker import Handler, LoadedModel, Server
from inference_queue import Jobs
from provider_registry import Registry
from triton_adapter import MODELS, TritonServer, TritonSession

TOKEN = "test-" * 8
DIGEST = "a" * 64


class FakeSession:
    def run(self, names, inputs):
        batch = inputs["image"].shape[0]
        widths = {"alpha": 8, "fusion_embedding": 384, "probs": 8, "logits": 1}
        return [np.full((batch, widths[name]), 0.5, dtype="<f4") for name in names]

    def get_providers(self):
        return ["CPUExecutionProvider"]


class WireTest(unittest.TestCase):
    def setUp(self):
        self.server = Server(("127.0.0.1", 0), Handler)
        self.server.auth = ("Bearer " + TOKEN).encode()
        self.server.batch_size = 4
        self.server.available = threading.BoundedSemaphore()
        self.server.models = {
            "applecider": LoadedModel(DIGEST, FakeSession(), INPUTS, OUTPUTS),
            "btsbot": LoadedModel(DIGEST, FakeSession(), BTSBOT_INPUTS, ("logits",)),
        }
        self.server.jobs = Jobs(self.server.run_queued)
        threading.Thread(target=self.server.serve_forever, daemon=True).start()
        self.addCleanup(self.server.server_close)
        self.addCleanup(self.server.shutdown)

    def request(self, method, path, body=None):
        conn = http.client.HTTPConnection(*self.server.server_address, timeout=3)
        try:
            conn.request(method, path, body, {"Authorization": "Bearer " + TOKEN})
            response = conn.getresponse()
            return response.status, response.read()
        finally:
            conn.close()

    def payload(self, layout, digest=DIGEST):
        inputs = [np.zeros((2, *dims), dtype=dtype) for dims, dtype in layout.values()]
        return encode(
            {"version": 1, "candids": [12, 8], "model_sha256": digest}, inputs
        )

    def test_named_batch_and_partial_queue(self):
        for model, layout, widths in (
            ("applecider", INPUTS, (8, 8, 384)),
            ("btsbot", BTSBOT_INPUTS, (1,)),
        ):
            body = self.payload(layout)
            code, direct = self.request("POST", f"/v1/predict/{model}", body)
            self.assertEqual(code, 200)
            read_result(direct, [12, 8], DIGEST, [(2, width) for width in widths])
            self.assertEqual(
                self.request(
                    "POST", f"/v1/predict/{model}", self.payload(layout, "b" * 64)
                )[0],
                400,
            )
            path = f"/v1/jobs/{model}/{uuid4()}"
            self.assertEqual(self.request("POST", path, body)[0], 202)
            for _ in range(100):
                code, queued = self.request("GET", path)
                if code != 202:
                    break
                time.sleep(0.01)
            self.assertEqual(code, 200)
            self.assertEqual(self.request("POST", path, body), (200, queued))
            _, results = read_result(
                queued, [12, 8], DIGEST, [(2, width) for width in widths]
            )
            self.assertTrue(all(np.all(value == 0.5) for value in results))
            modified = bytearray(body)
            modified[-4:] = np.float32(1).tobytes()
            self.assertEqual(self.request("POST", path, modified)[0], 409)

    def test_queue_rejects_work_when_bounded(self):
        started, release = threading.Event(), threading.Event()

        def infer(*_):
            started.set()
            release.wait(3)
            return b"result"

        queue = Jobs(infer, backlog=1)
        self.addCleanup(release.set)
        self.assertEqual(queue.submit("a", b"x", None, None, None)[0], 202)
        self.assertTrue(started.wait(2))
        self.assertEqual(queue.submit("b", b"x", None, None, None)[0], 202)
        self.assertEqual(queue.submit("c", b"x", None, None, None)[0], 429)


class TritonAdapterTest(unittest.TestCase):
    def test_server_passes_unpadded_batches_to_triton(self):
        ids = list(range(1, 9))
        inputs = {"image": np.zeros((len(ids), 3, 63, 63), dtype="<f4")}
        for server_type, expected_rows in ((Server, 64), (TritonServer, 8)):
            with self.subTest(server=server_type.__name__):
                session = FakeSession()
                with server_type(("127.0.0.1", 0), Handler) as server:
                    server.batch_size = 64
                    model = LoadedModel(DIGEST, session, BTSBOT_INPUTS, ("logits",))
                    with patch.object(session, "run", wraps=session.run) as run:
                        result = server.run_model(model, ids, inputs)
                        self.assertEqual(
                            run.call_args.args[1]["image"].shape[0], expected_rows
                        )
                read_result(result, ids, DIGEST, [(8, 1)])

    @patch("triton_adapter.triton_request")
    def test_binary_request_and_response(self, request):
        for name, (_, layout, widths, outputs) in MODELS.items():
            with self.subTest(model=name):
                inputs = {
                    key: np.ones((64, *shape), dtype=dtype)
                    for key, (shape, dtype) in layout.items()
                }
                tensors = [
                    (key, np.full((64, width), i + 1, dtype="<f4"))
                    for i, (key, width) in enumerate(zip(outputs, widths, strict=True))
                ]
                metadata = {
                    "model_name": name,
                    "model_version": "1",
                    "outputs": [
                        {
                            "name": key,
                            "shape": list(value.shape),
                            "datatype": "FP32",
                            "parameters": {"binary_data_size": value.nbytes},
                        }
                        for key, value in reversed(tensors)
                    ],
                }
                header = json.dumps(metadata).encode()
                body = header + b"".join(
                    value.tobytes() for _, value in reversed(tensors)
                )
                headers = {"Inference-Header-Content-Length": str(len(header))}
                request.return_value = (200, headers, body)
                session = TritonSession(name, widths)
                actual = session.run(list(outputs), inputs)
                for received, (_, expected) in zip(actual, tensors, strict=True):
                    np.testing.assert_array_equal(received, expected)

                method, path, data, headers = request.call_args.args
                self.assertEqual(
                    (method, path), ("POST", f"/v2/models/{name}/versions/1/infer")
                )
                split = int(headers["Inference-Header-Content-Length"])
                encoded = json.loads(data[:split])
                self.assertEqual([x["name"] for x in encoded["inputs"]], list(inputs))
                self.assertEqual(
                    [x["datatype"] for x in encoded["inputs"]],
                    [
                        "BOOL" if value.dtype == np.dtype("?") else "FP32"
                        for value in inputs.values()
                    ],
                )
                self.assertEqual(
                    data[split:], b"".join(x.tobytes() for x in inputs.values())
                )

    @patch("triton_adapter.triton_request", side_effect=TimeoutError)
    def test_backend_timeout_is_an_inference_error(self, request):
        with self.assertRaisesRegex(RuntimeError, "Triton request failed"):
            TritonSession("btsbot", (1,)).run(
                ["logits"], {"metadata": np.zeros((1, 25))}
            )
        request.assert_called_once()


class TritonModelConfigTest(unittest.TestCase):
    def test_model_batching_overrides_are_independent(self):
        with tempfile.TemporaryDirectory() as tmp:
            source = Path(tmp)
            repository = source / "models"
            for filename, *_ in MODELS.values():
                (source / filename).write_bytes(b"model stub")
            command = [
                sys.executable,
                "-B",
                str(Path(__file__).resolve().with_name("triton_model_config.py")),
                "--source",
                str(source),
                "--repository",
                str(repository),
            ]
            cases = (
                ([], (None, None)),
                (["--applecider-batching-delay-ms=0"], (0, None)),
                (
                    [
                        "--applecider-batching-delay-ms=0",
                        "--btsbot-batching-delay-ms=5",
                    ],
                    (0, 5000),
                ),
                (["--btsbot-batching-delay-ms=5"], (None, 5000)),
                ([], (None, None)),
            )
            for flags, expected in cases:
                with self.subTest(flags=flags):
                    subprocess.run(
                        [*command, *flags],
                        capture_output=True,
                        check=True,
                    )
                    for model, delay in zip(MODELS, expected, strict=True):
                        config = (repository / model / "config.pbtxt").read_text()
                        self.assertIn("max_batch_size: 64", config)
                        if delay is None:
                            self.assertNotIn("dynamic_batching", config)
                        else:
                            self.assertIn("dynamic_batching {", config)
                            self.assertIn(
                                f"max_queue_delay_microseconds: {delay}\n", config
                            )


class RegistryTest(unittest.TestCase):
    @patch("provider_registry.time")
    def test_register_renew_and_expire(self, now):
        provider = {
            "ttl": 10,
            "endpoint": "https://provider.example",
            "models": {"applecider": DIGEST, "btsbot": DIGEST},
            "queued": True,
        }
        registry = Registry()
        now.return_value = 1
        self.assertTrue(registry.write("example", provider))
        self.assertEqual(registry.read()[0]["expires_at"], 11)
        now.return_value = 5
        self.assertTrue(registry.write("example", provider))
        now.return_value = 11
        self.assertEqual(len(registry.read()), 1)
        now.return_value = 15
        self.assertEqual(registry.read(), [])
        with self.assertRaises(ValueError):
            registry.write(
                "insecure", {**provider, "endpoint": "http://provider.example"}
            )


if __name__ == "__main__":
    unittest.main()
