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
