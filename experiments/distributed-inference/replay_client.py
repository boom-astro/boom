"""Replay identical public ZTF tensor batches locally and on Nautilus."""

import argparse
import json
import os
import time
import urllib.request
from pathlib import Path
from urllib.parse import urlsplit

import numpy as np
from applecider_wire import (
    BODY_LIMIT,
    OUTPUTS,
    decode,
    model_digest,
    read_batch,
    read_result,
)
from applecider_worker import predict, session


def compare(reference, actual):
    if not np.isfinite(reference).all():
        raise ValueError("Non-finite local output")
    diff = np.abs(reference - actual)
    return {
        "max_abs": float(diff.max()),
        "mean_abs": float(diff.mean()),
        "allclose": bool(np.allclose(reference, actual, rtol=1e-4, atol=1e-5)),
    }


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, request, fp, code, msg, headers, newurl):
        return None


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--model", required=True)
    parser.add_argument("--endpoint", required=True)
    parser.add_argument("--worker-batch-size", type=int, default=64)
    parser.add_argument("--local-gpu", action="store_true")
    parser.add_argument(
        "--expected-remote-provider",
        default="CUDAExecutionProvider",
        choices=("CUDAExecutionProvider", "CPUExecutionProvider"),
    )
    parser.add_argument("--allow-loopback-http", action="store_true")
    parser.add_argument("--calibration-output", type=Path)
    parser.add_argument("batches", nargs="+", type=Path)
    args = parser.parse_args()
    token = os.environ.get("APPLECIDER_REPLAY_TOKEN")
    if not token:
        parser.error("APPLECIDER_REPLAY_TOKEN must be set")
    endpoint = urlsplit(args.endpoint)
    loopback_tunnel = (
        args.allow_loopback_http
        and endpoint.scheme == "http"
        and endpoint.hostname in {"127.0.0.1", "::1"}
    )
    if (
        (endpoint.scheme != "https" and not loopback_tunnel)
        or not endpoint.hostname
        or endpoint.username
    ):
        parser.error("endpoint must use HTTPS or an explicitly enabled loopback tunnel")
    http = urllib.request.build_opener(NoRedirect())
    digest = model_digest(args.model)
    local = session(args.model, args.local_gpu)
    sizes, providers, results, calibration = [], set(), [], []
    for path in args.batches:
        body = path.read_bytes()
        ids, inputs = read_batch(body)
        start = time.perf_counter()
        reference = predict(local, inputs, args.worker_batch_size)
        local_ms = (time.perf_counter() - start) * 1000
        req = urllib.request.Request(
            args.endpoint.rstrip("/") + "/v1/predict",
            data=body,
            method="POST",
            headers={
                "Authorization": "Bearer " + token,
                "Content-Type": "application/octet-stream",
            },
        )
        start = time.perf_counter()
        with http.open(req, timeout=60) as response:
            payload = response.read(BODY_LIMIT + 1)
        remote_ms = (time.perf_counter() - start) * 1000
        header, actual = read_result(
            payload, ids, digest, [value.shape for value in reference]
        )
        if args.calibration_output:
            detections = decode(body)[0].get("detections", [])
            if len(detections) != len(ids):
                raise ValueError("Missing counts for BOOM calibration")
            calibration.extend(
                {
                    "detections": count,
                    "local_alpha": a.tolist(),
                    "remote_alpha": b.tolist(),
                }
                for count, a, b in zip(detections, reference[1], actual[1])
            )
        providers.add(header["provider"])
        sizes.append(len(ids))
        results.append(
            {
                "rows": len(ids),
                "upload_bytes": len(body),
                "local_ms": local_ms,
                "remote_inference_ms": header["inference_ms"],
                "remote_round_trip_ms": remote_ms,
                "argmax_agreement": int(
                    np.sum(reference[0].argmax(axis=1) == actual[0].argmax(axis=1))
                ),
                "outputs": {
                    name: compare(a, b)
                    for name, a, b in zip(OUTPUTS, reference, actual)
                },
            }
        )
    report = {
        "model_sha256": digest,
        "alerts": sum(sizes),
        "local_provider": local.get_providers()[0],
        "remote_providers": sorted(providers),
        "batches": results,
    }
    print(json.dumps(report, indent=2))
    if args.calibration_output:
        args.calibration_output.write_text(json.dumps(calibration))
    if providers != {args.expected_remote_provider} or any(
        b["argmax_agreement"] != b["rows"]
        or any(not out["allclose"] for out in b["outputs"].values())
        for b in results
    ):
        raise SystemExit(1)


if __name__ == "__main__":
    main()
