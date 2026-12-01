# Distributed ZTF inference experiment

This experiment runs a version-pinned ONNX worker with no BOOM database or
archive access. The Caltech replay ran the BOOM tensor exporter over public
ZTF packets, then sent the prepared tensors to Nautilus over HTTPS.

## Worker

The worker image bundles the AppleCiDEr and BTSbot ONNX files from
`data/models/`. The build checks both SHA-256 digests and the worker loads both
models at startup. Build locally from the repository root:

```sh
git lfs pull --include='data/models/cider_fusion_plus_embedding.onnx,data/models/btsbot-v2.0.0.onnx' --exclude=''
docker buildx build --platform linux/amd64 --load \
  -f experiments/distributed-inference/Dockerfile -t boom-inference-worker .
```

Run on a CUDA-capable host with the NVIDIA container runtime. Supply a shared
bearer token of at least 32 characters via `APPLECIDER_REPLAY_TOKEN` and expose
the worker behind HTTPS.

### Nautilus

The **Build ZTF inference worker** workflow publishes the image to
`ghcr.io/boom-astro/boom-inference-worker` and uploads a
`nautilus-worker-manifest` artifact with the exact image digest. Download and
unzip that artifact. The source template lives in [`nautilus.yaml`](nautilus.yaml).
Set the ingress hostname in both places if deploying to a different hostname.
For a private image package, configure an image pull secret in the target
namespace and reference it in the Deployment's pod spec.

Create the inference Secret once from the bearer token used by the BOOM
scheduler, then apply the rendered manifest:

```sh
printf '%s' "$BOOM_ZTF_INFERENCE_TOKEN" |
  kubectl --context nautilus -n umn-boom-gw create secret generic \
    boom-inference-worker-auth --from-file=token=/dev/stdin
kubectl --context nautilus -n umn-boom-gw apply -f nautilus.yaml
kubectl --context nautilus -n umn-boom-gw rollout status deployment/boom-inference-worker
curl --fail https://boom-inference-umn.nrp-nautilus.io/readyz
```

The deployment asks for one generic NVIDIA GPU with compute capability 7.5
or later and at least 8 GiB of reported device memory. It keeps a single
replica so queued jobs and their polls share the same in-memory store. Its
HAProxy HTTPS route uses the 1,200-byte TCP MSS workaround from the replay.
Use it as a static provider or register it with an existing registry.

### Optional Triton backend

Download the `nautilus-triton-manifest` artifact from the same workflow to
run Triton. Its [source template](nautilus-triton.yaml) pins the Triton
release and uses the BOOM worker image to initialize the model repository
with both checksum-verified ONNX files. The pod needs a CUDA 13.2-compatible
driver and one NVIDIA GPU with compute capability 7.5 or later.
[Triton 26.05 compatibility](https://docs.nvidia.com/deeplearning/triton-inference-server/release-notes/rel-26-05.html)

Use a dedicated bearer Secret for the Triton provider:

```sh
printf '%s' "$BOOM_ZTF_INFERENCE_TOKEN" |
  kubectl --context nautilus -n umn-boom-gw create secret generic \
    boom-inference-triton-auth --from-file=token=/dev/stdin
kubectl --context nautilus -n umn-boom-gw apply -f nautilus-triton.yaml
kubectl --context nautilus -n umn-boom-gw rollout status deployment/boom-inference-triton
curl --fail https://boom-inference-triton-umn.nrp-nautilus.io/readyz
```

In the scheduler routing JSON, use that HTTPS endpoint, both model
digests, and `queued: false`. A discovery lease for Triton must also set
`queued: false`. The adapter serves the BOOM authentication and tensor
contract and forwards calls to Triton's binary HTTP V2 API on pod loopback.
Its readiness follows Triton, and the scheduler applies its usual local
fallback on errors or deadline expiry. The adapter forwards partial batches
without padding and admits up to 16 concurrent requests per replica.

Dynamic batching defaults to off for both models. To enable it, add
`--applecider-batching-delay-ms` or `--btsbot-batching-delay-ms` to the
`models` init container's `args` in your copy of the rendered manifest.
Each flag takes a nonnegative whole number of milliseconds. For
AppleCiDEr at 0 ms with BTSbot off, use this `args` list:

```yaml
args: ["--applecider-batching-delay-ms=0"]
```

Apply the edited manifest to initialize the new pod. With a flag set to
zero, Triton can combine requests already waiting without adding a
collection delay. Remove a model's flag to turn its dynamic batching
off. Enabled models can combine up to 64 alerts and queue up to 16
requests per model.
[Delay sweep and recommendations](../../docs/distributed-inference.md#triton-batching-delay-sweep)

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

The base Compose file already forwards `BOOM_ZTF_INFERENCE_CONFIG` and
`BOOM_ZTF_INFERENCE_TOKEN` to `scheduler-ztf`. Set the token in the deployment
environment and add a site Compose override for the read-only routing file:

```yaml
services:
  scheduler-ztf:
    environment:
      BOOM_ZTF_INFERENCE_CONFIG: /etc/boom/ztf-inference.json
    volumes:
      - /absolute/host/path/ztf-inference.json:/etc/boom/ztf-inference.json:ro
```

Recreate `scheduler-ztf` with the site's usual Compose files plus this
override. The scheduler reads the routing file at startup and uses local
inference when the config path is unset. Remote routing
sends only public ZTF rows whose input history through the alert epoch is also public. The other models and GPU light-curve fits
still run locally.

An example routing file follows. For the Nautilus manifest, use
`https://boom-inference-umn.nrp-nautilus.io` as the endpoint. Use the SHA-256
hashes of the actual ONNX files read by the scheduler and check that they
match the worker's startup log. Omit `discovery_url` for a static endpoint.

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

The worker image serves both models and prints their hashes at startup.
When running the Python worker directly, use `--model` and `--btsbot-model`
to select which ONNX files it serves. The `--cpu` mode supports local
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
