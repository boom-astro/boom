# Distributed ZTF inference

This proposal turns BOOM's ZTF classifiers into optional GPU workloads that
can run at a separate institution. It builds on
[#699](https://github.com/boom-astro/boom/pull/699).
BOOM prepares and submits tensors, validates the predictions, calibrates
AppleCiDEr, and writes results. A provider needs the configured model
weights and a GPU. It receives no MongoDB, Valkey, Kafka, or archive
credentials.

## Replay evidence

A Caltech replay used 80 alerts from the March 11, 2025 public ZTF archive.
The Nautilus A10 processed a full 64-row request and one 16-row request over
direct HTTPS, with the worker warmed and TF32 disabled. The largest
difference in calibrated probability from the Caltech CPU baseline was
`9.54e-7`. All 80 calibrated decisions matched. Raw probabilities,
concentrations, and embeddings passed `rtol=1e-4, atol=1e-5`.

| Rows | Payload | Remote round trip | Caltech CPU |
| ---: | ---: | ---: | ---: |
| 64 | 3,758,051 bytes | 0.758 s | 3.543 s |
| 16 | 939,548 bytes | 0.504 s | 3.134 s |

The original Fullerton backend stalled on large requests from HAProxy.
An A/B test on the same node and backend port reproduced HTTP 502 at the
default MSS and passed with the backend listener advertising a 1,200-byte
TCP MSS. Keep this workaround at the affected deployment. The exact failed
network hop is unknown. These measurements compare an A10 with CPU
inference, and omit the rest of the broker pipeline.

## Triton full-batch replay

Caltech replayed two batches of 64 public ZTF alerts per model directly
to Nautilus over HTTPS. The existing BOOM worker ran before and after
Triton on the same RTX 2080 Ti, using the same pod, ingress, weights, and
1,200-byte TCP MSS setting. Both used ONNX Runtime 1.24.4 with TF32
disabled. The alert tensors stayed in request bodies. The Caltech L40S
provided the local baseline and fallback.

| Inference path | AppleCiDEr median | BTSbot median |
| --- | ---: | ---: |
| Caltech local L40S | 57.9 ms | 5.7 ms |
| BOOM worker over HTTPS | 291.2 ms | 160.6 ms |
| Triton with BOOM adapter over HTTPS | 310.8 ms | 166.3 ms |

Each median covers 10 timed batches per model. Triton and the BOOM worker
agreed on all 640 AppleCiDEr decision evaluations. The maximum difference in
calibrated probability was `1.9e-7`. The maximum BTSbot logit difference
was `2.9e-6`. All compared tensors passed `rtol=1e-4, atol=1e-5`.

Stopping Triton caused the ingress to return HTTP 503. All eight outage
batches fell back to the Caltech GPU and produced bit-identical local
outputs. Median total fallback latency was 68.0 ms for AppleCiDEr and
11.9 ms for BTSbot. All four recovery batches returned from Triton after
restart. [Full replay metrics](assets/distributed-inference/triton-replay.json)

Triton adds a model server with a standard inference API and model
statistics. The optional deployment uses a BOOM adapter for authentication
and the current binary contract. It supports direct requests, including
discovered providers with `queued: false`. The current worker also
supports submit-and-poll. The full Triton image was 7.5 GiB compressed,
compared with 2.0 GiB for the BOOM worker image. The optional deployment
pulls both because the BOOM image supplies the adapter and weights.

The recorded comparison used a single test container with an adapter.
The optional manifest runs Triton and its adapter in separate containers
in the same pod. The timings cover sequential requests with prebuilt,
full batches. The adapter preserves BOOM's 64-row padding and permits one
in-flight inference per replica. Evaluating Triton dynamic batching would
require passing partial batches through and allowing concurrent requests.
The replay did not measure live broker throughput.

## Model and provider contracts

A request identifies a model, its expected SHA-256 digest, the ordered
candidate IDs, and a versioned binary tensor layout. A provider advertises
each exact digest. The v1 worker and client limit batches to 64 rows. BOOM validates row IDs, dimensions,
digest, finite values, and model-specific output ranges before accepting a
response. The digest matches the local enrichment set. BOOM still trusts the provider
to load those weights and report the digest correctly. The first two model contracts are AppleCiDEr
(five tensors, evidence and embeddings) and BTSbot (images and metadata,
logits). BOOM owns their eligibility and output transformations.

Static endpoints give an operator a way to address a single service. A
discovery registry can additionally return active HTTPS providers with
expiring leases and a model-to-digest map. An explicitly authorized
operator or deployment controller registers and renews the leases. Match a
provider by exact digest, distribute work among eligible endpoints, and
fall back locally if discovery fails or no valid provider is available.

## Direct and queued work

Direct inference uses one HTTPS request per prepared batch. Queued inference
acknowledges a job ID, then lets the provider drain its own bounded queue
and publish the result for that ID. Both transports share one validation
path. A worker can poll asynchronously under a deadline and keep a local
fallback. The draft implementation joins the model result before filtering under a
bounded per-model deadline. A late result has no writer and expires at the provider, so it
cannot change an alert that has already been filtered. The prototype provider bounds the queue and result cache, deduplicates
job IDs within their retention window, and expires both jobs and results
after 60 seconds. Its queue and registry are in memory. Retrying inference is safe since
BOOM alone commits the output.

## Questions for review

- Who may issue provider leases, and which survey programs may leave the
  site? The draft limits egress to public ZTF alerts with public input history.
- Which deadline balances a successful remote inference with filter latency
  during bursts? Should eligible models have independent budgets?
- Do we want a persistent queue at the provider or a broker-owned queue
  with workers pulling over an authenticated relay? These have different
  failure and credential boundaries.
- Should a future asynchronous mode publish late results? That would need
  a separate decision about enrichment versions, filtering, and duplicate
  publications.
- What parity, tail latency, and backlog thresholds must a shadow replay
  satisfy against the Caltech **GPU** baseline before a live canary?
- Does Triton's model management and metrics justify the larger image
  and extra process? Does it improve throughput under concurrent or
  partial-batch traffic?

See the [replay instructions](https://github.com/boom-astro/boom/blob/main/experiments/distributed-inference/README.md)
for the worker and offline comparison.
