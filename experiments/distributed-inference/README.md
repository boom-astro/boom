# Distributed ZTF inference experiment

This experiment runs a version-pinned ONNX worker with no BOOM database or
archive access. The Caltech replay ran the BOOM tensor exporter over public
ZTF packets, then sent the prepared tensors to Nautilus over HTTPS.

## Worker

Copy the AppleCiDEr ONNX file from `data/models/` into this directory after
fetching the Git LFS object, then build this directory with Docker. Run the
image on a CUDA-capable host with the NVIDIA container runtime. Supply a
random bearer token in `APPLECIDER_REPLAY_TOKEN` on both the client and worker.
Publish the worker behind an HTTPS reverse proxy. For paths that stall on
jumbo TCP segments, the worker accepts `--tcp-mss 1200`.

## Public replay

From this repository's root, download a public night sample and build the
offline exporter. The exporter uses the history in each packet. It doesn't
read auxiliary history or survey matches from MongoDB.

```sh
python experiments/distributed-inference/fetch_ztf_sample.py 20250311 public --packets 700
cargo run --locked --bin applecider_export -- export \
  --model data/models/cider_fusion_plus_embedding.onnx \
  --input public --output batches --batch-size 64 --limit 80
```

Install NumPy 2.4.2 and ONNX Runtime 1.24.4 on the replay host. Run the
client with the worker's HTTPS URL and the same pinned local model.

```sh
python experiments/distributed-inference/replay_client.py \
  --model data/models/cider_fusion_plus_embedding.onnx \
  --endpoint "$PROVIDER_HTTPS_URL" \
  --calibration-output calibration.json batches/batch-*.bin
cargo run --locked --bin applecider_export -- compare-calibrated calibration.json
```

## Opt-in BOOM routing

Set `BOOM_ZTF_INFERENCE_CONFIG` to the absolute path of the routing JSON in
the ZTF scheduler. Mount the JSON into the container if using Compose.
Set `BOOM_ZTF_INFERENCE_TOKEN` to the worker's bearer token. The scheduler
uses local inference when the config path is unset. Remote routing
sends only public ZTF rows whose input history through the alert epoch is also public. The other models and GPU light-curve fits
still run locally.

An example routing file follows. Use the SHA-256 hashes of the actual ONNX
files read by the scheduler.

```json
{
  "timeout_ms": 1500,
  "discovery_url": "https://registry.example.org/v1/providers",
  "providers": [
    {
      "endpoint": "https://provider.example.org",
      "queued": false,
      "models": {
        "applecider": "<sha256 of cider_fusion_plus_embedding.onnx>",
        "btsbot": "<sha256 of btsbot-v2.0.0.onnx>"
      }
    }
  ]
}
```

Either `discovery_url` or a nonempty list of static `providers` suffices.
The deadline applies to each model per enrichment batch, including
discovery and queue polling. Remote requests use at most 64 rows each.
BOOM falls back locally for rows it cannot complete inside that budget.

### Two models

Start the worker with `--btsbot-model /path/to/btsbot-v2.0.0.onnx` to
serve BTSbot alone or alongside AppleCiDEr. When running the
container, mount the BTSbot model file into the container. The worker
prints the loaded hashes at startup. The `--cpu` mode supports local
smoke checks and `--disable-tf32` fits CPU/GPU parity comparisons.
For the live client, the named endpoints are `/v1/predict/applecider` and
`/v1/predict/btsbot`. The offline replay client also supports the original
AppleCiDEr-only `/v1/predict` endpoint.

### Discovery and queueing

Run `provider_registry.py` behind HTTPS and give it the shared read token
in `BOOM_ZTF_INFERENCE_TOKEN` and a distinct write token in
`BOOM_INFERENCE_REGISTRY_WRITE_TOKEN`. Only the operator or deployment
controller should hold the write token. A registry entry authorizes the
endpoint to receive public alert tensors and the inference bearer token.

Register or renew a lease using `PUT /v1/providers/<name>` with the write
token and the fields `endpoint`, `models`, `queued`, and `ttl` in seconds.
The registry only returns live leases. Renew before expiry and
re-register after a registry restart.

Set `queued: true` on a provider to use its asynchronous interface.
BOOM submits to `/v1/jobs/<model>/<job UUID>` and polls the same URI.
The provider retains a bounded number of jobs and results in memory for
60 seconds. A duplicate submission uses its existing result when the
payload hash matches. Queue overflow, provider restart, malformed
response, and deadline expiry all lead to local inference. Only BOOM
writes scores. Late remote results expire without re-entering filtering.

Run the protocol tests with `python -m unittest discover -s experiments/distributed-inference`
in an environment with the worker's Python dependencies installed.
