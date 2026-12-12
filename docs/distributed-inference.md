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
full batches. The original adapter preserved BOOM's 64-row padding and
permitted one in-flight inference per replica. The replay did not measure
dynamic batching or live broker throughput.

## Triton concurrent small-batch replay

Caltech split the same 128 public alerts per model into 8- and 16-alert
requests and replayed them over direct HTTPS. All test arms shared one
Nautilus RTX A6000, pod, CPU and memory limits, and ingress. BOOM alert
tensors arrived in POST bodies. The current worker used its default
64-row padding and one in-flight inference. The Triton adapter forwarded
unpadded requests and admitted up to 16 in flight. Triton combined up to
64 rows with a 10 ms collection delay and a per-model queue capped at 16
requests.

The table uses eight closed-loop clients per model. Throughput counts only
alerts in successful responses. p95 measures HTTPS round trips for
successful requests, so check the rejection counts alongside latency.

| Model | Alerts/request | BOOM alerts/s | Triton alerts/s | BOOM p95 | Triton p95 | BOOM HTTP 429 | Triton HTTP 429 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| AppleCiDEr | 8 | 89.4 | 359.6 | 178.8 ms | 192.0 ms | 107/128 | 0/128 |
| BTSbot | 8 | 215.7 | 507.2 | 110.0 ms | 137.2 ms | 84/128 | 0/128 |
| AppleCiDEr | 16 | 179.0 | 624.5 | 192.6 ms | 216.1 ms | 78/96 | 0/96 |
| BTSbot | 16 | 479.9 | 988.9 | 121.8 ms | 144.6 ms | 54/96 | 0/96 |

The fixed offered-load case sent eight 8-alert requests every 350 ms.
Triton completed 182.9 alerts/s per model. BOOM completed 22.9 alerts/s for
AppleCiDEr and 30.5 for BTSbot. Successful-request p95 changed from 184.6
to 190.4 ms for AppleCiDEr and 142.4 to 129.4 ms for BTSbot. For four
concurrent clients, Triton combined 96 eight-alert requests per model
into exactly 24 executions of 32 alerts.

An otherwise identical Triton control disabled only its dynamic batcher.
With eight clients sending 8-alert requests, that control completed
429.1 AppleCiDEr and 602.9 BTSbot alerts/s. The 10 ms batcher reduced
throughput by about 16% for both models at that load. AppleCiDEr p95
improved from 265.7 to 192.0 ms, while BTSbot p95 rose from 119.9 to
137.2 ms. Both Triton modes accepted every request in these cases.
Unpadding and higher admission concurrency accompanied the gains over
the current worker. The BOOM repeat produced the same rejection counts
under paced load. Its closed-loop BTSbot throughput ranged from 216 to
278 alerts/s across the two 8-alert runs.

Every successful response passed the wire checks. Comparing one output
per distinct request payload per case gave 640 sampled rows per model.
All sampled tensors passed `rtol=1e-4, atol=1e-5`, and all 640 sampled
AppleCiDEr decisions agreed.
[Full concurrent replay metrics](assets/distributed-inference/triton-dynamic-replay.json)

This was an inference-endpoint replay. It did not exercise live scheduler
concurrency, retries, or Caltech fallback. The code keeps the ordinary
BOOM worker's direct and queued behavior and selects Triton by endpoint.

## Triton batching delay sweep

Caltech repeated the small-batch HTTPS replay on one Nautilus RTX A6000
with the same adapter, ingress, 128 public alerts per model, and no staged
alert data. Each arm changed only Triton's scheduler for both models.
Batching off removed the `dynamic_batching` stanza. The 0, 1, and 5 ms
arms kept that stanza and changed the collection delay. At 0 ms Triton
can still combine requests already waiting for a model instance.

The sweep used 8 and 16 alerts per request and the same client counts
and 350 ms paced bursts as the preceding replay. The three eight-client
cases were repeated in a different order. Throughput pools successful
alerts over both timing windows, and p95 pools successful request
latencies. The runs used the inference endpoint without scheduler
retries or local fallback.

Each cell shows **successful alerts/s / successful-request p95 in ms**.

| Workload | Model | Off | 0 ms | 1 ms | 5 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| 8 alerts, 8 closed-loop clients | AppleCiDEr | 490.4 / 149.4 | 458.0 / 182.4 | 465.6 / 183.1 | 421.6 / 171.6 |
| 8 alerts, 8 closed-loop clients | BTSbot | 615.5 / 114.2 | 581.8 / 133.9 | 523.1 / 137.4 | 517.4 / 136.3 |
| 16 alerts, 8 closed-loop clients | AppleCiDEr | 739.6 / 209.3 | 709.3 / 246.3 | 703.5 / 248.3 | 670.7 / 234.8 |
| 16 alerts, 8 closed-loop clients | BTSbot | 1056.7 / 140.6 | 1017.3 / 150.0 | 1030.3 / 150.8 | 925.7 / 151.9 |
| Eight 8-alert requests every 350 ms | AppleCiDEr | 182.9 / 210.4 | 182.9 / 194.5 | 182.9 / 193.1 | 182.9 / 190.2 |
| Eight 8-alert requests every 350 ms | BTSbot | 182.9 / 127.1 | 182.9 / 135.7 | 182.9 / 137.5 | 182.9 / 135.9 |

All 6,400 timed requests succeeded. At 0 ms in the paced case,
AppleCiDEr processed 192 requests in 48 GPU executions. Batching off
used 192 executions for the same requests. All sampled tensors matched
the batching-off reference within tolerance, and all 768 sampled
AppleCiDEr decision evaluations per setting agreed.
[Full delay-sweep metrics](assets/distributed-inference/triton-delay-sweep.json)

- **AppleCiDEr:** Start with batching off for sustained traffic.
  It led both closed-loop sizes on throughput and p95. For a workload
  dominated by bursts like the paced test, try 0 ms first. It cut
  paced p95 from 210.4 to 194.5 ms at the same offered throughput.
  A 5 ms wait cut another 4.3 ms in that case and had a larger sustained
  throughput cost.
- **BTSbot:** Start with batching off. It led both closed-loop sizes on
  throughput and p95 and had the lowest paced p95.

The Nautilus manifest defaults to batching off for both models. To try
AppleCiDEr at 0 ms with BTSbot off, set the `models` init container's
`args` to `["--applecider-batching-delay-ms=0"]`.

## Triton mixed-model replay

Caltech sent AppleCiDEr and BTSbot requests concurrently to one Nautilus
RTX A6000 over direct HTTPS. It reused the same 128 public alerts per
model in 8- and 16-alert requests. All alert tensors arrived in request
bodies. Both settings used the same pod, adapter, ingress and GPU. The
adapter admitted up to 16 concurrent requests shared between the two
models.

The two settings were batching off for both models and AppleCiDEr at
0 ms with BTSbot off. The run order was off, AppleCiDEr 0 ms, AppleCiDEr
0 ms, off. Each closed-loop run had equal client counts per model and
ran both streams for six seconds before draining outstanding requests.
The paced case sent eight requests per model every 350 ms. Throughput
counts successful alerts over the shared wall-clock window, and p95
pools successful request latencies across the two runs per setting.
These are inference endpoint measurements without retries or local
fallback.

Each cell shows **successful alerts/s / successful-request p95 in ms**.

| Workload | Model | Both off | AppleCiDEr 0 ms, BTSbot off |
| --- | --- | ---: | ---: |
| 8 alerts, 8 clients per model | AppleCiDEr | 497.8 / 134.2 | 475.9 / 174.4 |
| 8 alerts, 8 clients per model | BTSbot | 581.5 / 117.9 | 579.7 / 120.7 |
| 16 alerts, 8 clients per model | AppleCiDEr | 679.1 / 189.0 | 667.7 / 220.8 |
| 16 alerts, 8 clients per model | BTSbot | 972.6 / 141.4 | 883.0 / 177.5 |
| Eight 8-alert requests per model every 350 ms | AppleCiDEr | 182.9 / 227.3 | 182.9 / 220.3 |
| Eight 8-alert requests per model every 350 ms | BTSbot | 182.9 / 163.4 | 182.9 / 144.8 |

All 8,636 timed requests succeeded. At 16 alerts per request in the
closed-loop test, enabling AppleCiDEr at 0 ms reduced total throughput
by 6% and raised both models' p95. BTSbot completed 9% fewer alerts per
second even though its batching setting remained off. At the fixed
burst rate, AppleCiDEr handled 192 requests in 48 GPU executions, down
from 192 executions with batching off. Both models served the full
offered load and had lower p95 with the override.

Both off remains the starting point for sustained mixed traffic.
AppleCiDEr at 0 ms is worth testing when arrival patterns resemble
the paced bursts. Sampled tensors matched the baseline within
`rtol=1e-4, atol=1e-5`, and all 1,280 sampled AppleCiDEr decision
evaluations agreed.
[Full mixed-model metrics](assets/distributed-inference/triton-mixed-replay.json)

## Triton one-GPU-per-model replay

Caltech replayed the same 128 public ZTF alerts per model over direct
HTTPS. Both streams ran concurrently, and all alert tensors arrived in
request bodies. No alert files were staged on Nautilus.

The shared layout served both models from one pod on an RTX A6000. The
split layout kept AppleCiDEr on the same pod and A6000, and served BTSbot
from a separate pod on an NVIDIA A10 at another Nautilus site. Both
layouts used the same ingress hostname and Triton runtime. The split
also changed BTSbot's GPU type, network path, and share of the pod CPU
budget. Within each layout, the two batching settings kept placement
fixed.

Each eight-client workload ran twice per setting, with the second pass
reversing the order. Closed-loop clients ran for six seconds and drained
outstanding work. The paced test sent 12 bursts of eight requests per
model every 350 ms. Timed requests used neither retries nor local
fallback.

Each cell shows **successful alerts/s / successful-request p95 in ms**.
The 0 ms columns enable batching for AppleCiDEr only. BTSbot batching
is off throughout.

| Workload | Model | Shared, both off | Shared, AppleCiDEr 0 ms | Split, both off | Split, AppleCiDEr 0 ms |
| --- | --- | ---: | ---: | ---: | ---: |
| 8 alerts, 8 clients per model | AppleCiDEr | 480.7 / 151.6 | 315.5 / 534.1 | 495.2 / 130.4 | 483.9 / 165.8 |
| 8 alerts, 8 clients per model | BTSbot | 567.0 / 124.5 | 382.8 / 458.9 | 195.3 / 339.9 | 194.8 / 344.5 |
| 16 alerts, 8 clients per model | AppleCiDEr | 680.5 / 189.6 | 652.1 / 219.0 | 749.6 / 164.0 | 738.5 / 195.6 |
| 16 alerts, 8 clients per model | BTSbot | 966.2 / 146.7 | 932.6 / 162.6 | 335.8 / 401.1 | 325.3 / 412.6 |
| Eight 8-alert requests per model every 350 ms | AppleCiDEr | 182.9 / 227.0 | 182.9 / 218.1 | 182.6 / 210.7 | 182.6 / 210.0 |
| Eight 8-alert requests per model every 350 ms | BTSbot | 182.9 / 165.8 | 182.9 / 136.1 | 182.6 / 362.6 | 182.6 / 379.0 |

At 16 alerts per request, the override reduced BTSbot throughput by
3.5% and raised its p95 by 15.9 ms on the shared A6000. With a dedicated
A10, BTSbot still lost 3.1% throughput and added 11.4 ms at p95. Both
repeats moved in the same direction in each layout. The split improved
AppleCiDEr throughput and p95 at this load, while combined throughput
with the override fell from 1,585 to 1,064 alerts/s. The result supports
keeping both defaults off for sustained mixed traffic on these
placements.

At eight alerts per request, one shared-GPU 0 ms repeat slowed sharply
for both models. BTSbot ran at 588 and 179 alerts/s in those two repeats.
The cause was undetermined. The table retains both repeats, and the
aggregate metrics include per-run values. Both layouts served the full
paced load. All 12,292 timed requests succeeded, and sampled predictions
agreed with the shared both-off run within `rtol=1e-4, atol=1e-5`.
[Full one-GPU-per-model replay metrics](assets/distributed-inference/triton-split-gpu-replay.json)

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
  and extra process? Which batching delay best balances throughput and
  tail latency under realistic scheduler traffic?

See the [replay instructions](https://github.com/boom-astro/boom/blob/main/experiments/distributed-inference/README.md)
for the worker and offline comparison.
