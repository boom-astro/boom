<div id="toc" align="center">
  <ul>
    <summary>
      <h1>
        <img src="docs/boom_logo.png" alt="BOOM logo" width="160">
        <br/>
        BOOM
      </h1>
    </summary>
  </ul>
  <em>Burst & Outburst Observations Monitor</em>
</div>

## Description

BOOM is an alert broker. What sets it apart from other alert brokers is that it is written to be modular, scalable, and performant. Essentially, the pipeline is composed of multiple types of workers, each with a specific task:

1. The `Kafka` consumer(s), reading alerts from astronomical surveys' `Kafka` topics to transfer them to `Redis`/`Valkey` in-memory queues.
2. The Alert Ingestion workers, reading alerts from the `Redis`/`Valkey` queues, responsible of formatting them to BSON documents, and enriching them with crossmatches from archival astronomical catalogs and other surveys before writing the formatted alert packets to a `MongoDB` database.
3. The enrichment workers, running alerts through a series of enrichment classifiers (ML inference) and per-alert light-curve fitting (Gaussian-process fits on the CPU, and Villar fits, GPU-accelerated when enabled), and writing the results back to the `MongoDB` database.
4. The Filter workers, running user-defined filters on the alerts, and sending the results to Kafka topics for other services to consume.

Workers are managed by a Scheduler that can spawn or kill workers of each type.
Currently, the number of workers is static, but we are working on dynamically scaling the number of workers based on the load of the system.

BOOM also comes with an HTTP API, under development, which will allow users to query the `MongoDB` database, to define their own filters, and to have those filters run on alerts in real-time. Its Python client is [boom-client](https://github.com/boom-astro/boom-client).

## System Requirements

BOOM runs on macOS and Linux. You'll need:

- `Docker` and `docker compose`: used to run the database, cache/task queue, and `Kafka`;
- `Rust` (a systems programming language) `>= 1.55.0`;
- `tar`: used to extract archived alerts for testing purposes.
- `git-lfs`: required to pull the large files (e.g. ML models) tracked via Git LFS.
- `libssl`, `libsasl2`: required for some Rust crates that depend on native libraries for secure connections and authentication.
- On Linux, you **need** to set `ORT_DYLIB_PATH` to a local ONNX Runtime shared library before running BOOM (for both CPU-only and GPU builds). See the [Linux ONNX runtime setup](#onnx-runtime-setup) section below for details.

**Note:** On Linux, BOOM will fail to start with a clear error if `ORT_DYLIB_PATH` is not set. This is a hard requirement due to ONNX Runtime's dynamic loading behavior. The process will not run without it.

### Installation steps

#### macOS

- Docker: On macOS we recommend using [Docker Desktop](https://www.docker.com/products/docker-desktop) to install docker. You can download it from the website, and follow the installation instructions. The website will ask you to "choose a plan", but really you just need to create an account and stick with the free tier that offers all of the features you will ever need. Once installed, you can verify the installation by running `docker --version` in your terminal, and `docker compose version` to check that docker compose is installed as well.
- Rust: You can either use [rustup](https://www.rust-lang.org/tools/install) to install Rust, or you can use [Homebrew](https://brew.sh/) to install it. If you choose the latter, you can run `brew install rust` in your terminal. We recommend using rustup, as it allows you to easily switch between different versions of Rust, and to keep your Rust installation up to date. Once installed, you can verify the installation by running `rustc --version` in your terminal. You also want to make sure that cargo is installed, which is the Rust package manager. You can verify this by running `cargo --version` in your terminal.
- System packages are essential for compiling and linking some Rust crates. All those used by BOOM should come with macOS by default, but if you get any errors when compiling it you can try to install them again with Homebrew: `brew install openssl@3 cyrus-sasl gnu-tar`.

#### Linux

- Docker: You can either install Docker Desktop (same instructions as for macOS), or you can just install Docker Engine. The latter is more lightweight. You can follow the [official installation instructions](https://docs.docker.com/engine/install/) for your specific Linux distribution. If you only installed Docker Engine, you'll want to also install [docker compose](https://docs.docker.com/compose/install/). Once installed, you can verify the installation by running `docker --version` in your terminal, and `docker compose version` to check that docker compose is installed as well.
- Rust: You can use [rustup](https://www.rust-lang.org/tools/install) to install Rust. Once installed, you can verify the installation by running `rustc --version` in your terminal. You also want to make sure that cargo is installed, which is the Rust package manager. You can verify this by running `cargo --version` in your terminal.
- `wget` and `tar`: Most Linux distributions come with `wget` and `tar` pre-installed. If not, you can install them with your package manager.
- System packages are essential for compiling and linking some Rust crates. On linux, you can install them with your package manager. For example with `apt` on Ubuntu or Debian-based systems, you can run:

  ```bash
  sudo apt update
  sudo apt install build-essential pkg-config libssl-dev libsasl2-dev -y
  ```

- If you want to use GPU hardware acceleration for enrichment, you need to have the appropriate NVIDIA drivers installed, along with CUDA and cuDNN. See the [Linux GPU inference](#gpu-inference) subsection below for more details.

## Setup

### Environment configuration

BOOM uses environment variables for sensitive configuration like passwords
and API keys.
For local development, you can use the defaults in `.env.example`
by copying it to `.env`:

```sh
cp .env.example .env
```

**Note:** Do not commit `.env` to Git or use the example values in production.

When `.env.example` gains a variable, an existing `.env` goes stale and the dev
targets fail during interpolation. `make check-env` lists what is missing, in a
form you can paste straight into `.env`; the dev targets run it for you before
starting anything. Note that this includes variables belonging to services the
dev profile never starts (the ZTF/WINTER consumers, for instance) — Compose
interpolates every file it loads before it filters by profile, so those values
have to resolve regardless.

#### Email configuration (for notifications)

In order to send emails to users, e.g.,
to send Babamul account activation codes,
the email related environmental variables in `.env.example` must be set.

If email is not configured or disabled,
Babamul activation codes will be printed to the console logs instead,
and users will need to contact an administrator to retrieve their activation
code.

### Cutout storage

BOOM supports three backends for storing alert cutout images. Choose one before
starting the stack, then use the corresponding `make` target.

#### Option 1 — Shared MongoDB (simplest, default)

Cutouts are stored as a `{survey}_alerts_cutouts` collection (e.g.
`ztf_alerts_cutouts`) inside the same `boom` database and MongoDB instance as
the alerts. No extra container or credentials needed.

```bash
make dev
```

This is the default and requires no configuration beyond the base `.env`. If
you want to isolate cutouts into a separate database on the same instance, set
`cutouts_storage.name` in `config.yaml` (or `BOOM_CUTOUTS_STORAGE__NAME`) to a
different value (e.g. `boom_cutouts`).

#### Option 2 — Dedicated MongoDB container

Cutouts are stored in a separate `mongo-cutouts` container. This lets you put
the cutout data on a different disk or volume by setting
`BOOM_CUTOUTS_MONGO_VOLUME` in your `.env`:

```env
BOOM_CUTOUTS_MONGO_VOLUME=/mnt/large-disk/boom_cutouts
```

```bash
make dev-mongo
```

`BOOM_CUTOUTS_STORAGE__PASSWORD` must be set in `.env` (it defaults to
`BOOM_DATABASE__PASSWORD` in `.env.example`, which is fine for local dev).
The compose overlay sets `BOOM_CUTOUTS_STORAGE__HOST=mongo-cutouts` automatically —
no `config.yaml` edits are needed for Docker deployments.

In production:

```bash
docker compose -f docker-compose.yaml -f docker-compose.cutouts-mongo.yaml up
```

#### Option 3 — S3-compatible object storage (local rustfs)

Cutouts are stored in a rustfs (S3-compatible) bucket. Best for high-throughput
workloads or when you want cutout storage decoupled from MongoDB entirely.

This mode also spins up a **dedicated `valkey-cutouts` container** used as a
read-through cache for cutouts. It is capped at a fixed memory budget
(`BOOM_CUTOUTS_STORAGE__CACHE__MAX_MEMORY`, default `1024mb`) and uses the `volatile-ttl`
eviction policy: when full, keys closest to expiry (shortest remaining TTL) are
evicted first, so the cache degrades gracefully without ever blocking writes.

Required env vars (present in `.env.example`):

- `BOOM_CUTOUTS_STORAGE__ACCESS_KEY`
- `BOOM_CUTOUTS_STORAGE__SECRET_KEY`

```bash
make dev-s3
```

The compose overlay injects all infrastructure-determined settings as environment
variables (`BOOM_CUTOUTS_STORAGE__TYPE=s3`, endpoint URL, region, credentials
provider, cache host/port), so **`config.yaml` does not need to be edited for
Docker deployments** — only the two credentials above are required.

For non-Docker deployments (running the binaries directly), set
`type: s3` in the `cutouts_storage` block of `config.yaml` (or
`BOOM_CUTOUTS_STORAGE__TYPE=s3`), then supply credentials and the cache
host. The S3 fields are already present in `config.yaml` with sensible
defaults — only these vars need to be set:

```bash
BOOM_CUTOUTS_STORAGE__TYPE=s3
BOOM_CUTOUTS_STORAGE__ACCESS_KEY=<your-key>
BOOM_CUTOUTS_STORAGE__SECRET_KEY=<your-secret>
BOOM_CUTOUTS_STORAGE__CACHE__HOST=<valkey-host>
```

In production:

```bash
# Optionally pin data and cache sizes via env vars
BOOM_OBJECT_STORAGE_VOLUME=/mnt/fast-disk/cutouts \
BOOM_CUTOUTS_STORAGE__CACHE__MAX_MEMORY=2gb \
  docker compose -f docker-compose.yaml -f docker-compose.cutouts-s3.yaml up
```

For local access to the rustfs web UI on port 9000/9001, add a `ports` override
to your local `docker-compose.override.yaml`:

```yaml
services:
  rustfs:
    ports:
      - "9000:9000"
      - "9001:9001"
```

#### Option 4 — External S3 bucket (AWS S3, Wasabi, Backblaze B2, …)

Use this when you already have a bucket on a managed S3 service and do not want
to run a local rustfs container. All surveys share a single bucket, namespaced
by per-survey key prefixes (`ztf/`, `lsst/`, …), so per-survey S3 lifecycle
rules can still be applied using prefix filters.

Required env vars:

- `BOOM_CUTOUTS_STORAGE__ACCESS_KEY` — access key / key ID
- `BOOM_CUTOUTS_STORAGE__SECRET_KEY` — secret key
- `BOOM_CUTOUTS_STORAGE__REGION` — bucket region (e.g. `us-east-1`)

Optional env vars:

- `BOOM_CUTOUTS_STORAGE__BUCKET_NAME` — name of the pre-existing bucket (default: `boom-cutouts`)
- `BOOM_CUTOUTS_STORAGE__ENDPOINT_URL` — custom endpoint for non-AWS providers
  (e.g. `https://s3.us-west-1.wasabisys.com`). Omit for AWS S3 — the SDK
  derives the endpoint from the region automatically.
- `BOOM_CUTOUTS_STORAGE__CACHE__MAX_MEMORY` — memory cap for the read-through cutout cache (default: `1024mb`)

```bash
make dev-s3-external
```

In production:

```bash
docker compose -f docker-compose.yaml -f docker-compose.cutouts-s3-external.yaml up
```

### Linux only

#### ONNX runtime setup

On Linux, BOOM links to the ONNX Runtime shared library at process start via `ORT_DYLIB_PATH`. This is required regardless of whether you use GPU inference or not. You must set this variable before running any BOOM binary natively.

The easiest way is to install the Python wheel and point to the bundled `.so` file. We recommend [uv](https://docs.astral.sh/uv/getting-started/installation/):

**CPU-only:**

```bash
uv venv --python 3.13 .venv
source .venv/bin/activate
uv pip install "onnxruntime>=1.24,<1.25"
export ORT_DYLIB_PATH="$PWD/.venv/lib/python3.13/site-packages/onnxruntime/capi/libonnxruntime.so.1.24.4"
```

Adjust the version number (`1.24.4`) to match the file actually present in `.venv`:

```bash
ls .venv/lib/python3.13/site-packages/onnxruntime/capi/libonnxruntime.so.*
```

You must export `ORT_DYLIB_PATH` in each shell where you run BOOM natively on Linux, or add it once to your shell's configuration file (e.g., `.bashrc` or `.zshrc`) and source it.

#### GPU inference

For GPU inference on Linux you need, in addition to the above:

1. NVIDIA driver installed and working.
2. A CUDA major version compatible with your driver (we recommend CUDA 12.8).
3. cuDNN 9 for that CUDA major version.
4. At least 10 GiB (10240 MiB) of free VRAM on each configured CUDA device for ZTF enrichment.

BOOM validates this requirement at scheduler startup when running ZTF with GPU enabled, and exits early if a configured device is below the threshold.

And the GPU variant of the ONNX Runtime wheel instead of the CPU one:

```bash
uv venv --python 3.13 .venv
source .venv/bin/activate
uv pip install "onnxruntime-gpu>=1.24,<1.25"
export ORT_DYLIB_PATH="$PWD/.venv/lib/python3.13/site-packages/onnxruntime/capi/libonnxruntime.so.1.24.4"
```

Then enable GPU inference in your BOOM config:

```yaml
# config.yaml
gpu:
  enabled: true
  device_ids: [0]
```

See [docs/gpu.md](docs/gpu.md) for container-vs-native details, troubleshooting, and version notes.

### Milvus vector database (optional)

BOOM can store the CIDER fusion model's embeddings in a
[Milvus](https://milvus.io) vector database, so that objects can be retrieved by
similarity. This is disabled by default; deployments that don't use it need no
configuration.

Enable it with `milvus.read_embeddings` (API search) and
`milvus.write_embeddings` (enrichment upserts), set per deployment in
`overrides.yaml` or locally with `BOOM_MILVUS__READ_EMBEDDINGS` /
`BOOM_MILVUS__WRITE_EMBEDDINGS`. One vector database serves the whole
project, so `config.yaml` already names it. BOOM connects with an administrative
account, so only the username and password come from the environment — they go
in `.env` (gitignored) or the deployment's secret store, never in `config.yaml`
or `.env.example`, both of which are committed. Once set, verify the connection
without writing any data:

```bash
cargo run --bin milvus_check
```

See [docs/milvus.md](docs/milvus.md) for the collection schema and how each
deployment supplies those settings.

### Start services for local development

1. Install lfs and pull the large files:
    ```bash
    git lfs install
    git lfs pull
    ```
2. Bring up the local dev stack:

- With docker, using the provided `docker-compose.yaml` and `docker-compose.override.yaml` files:
  ```bash
  make dev
  ```
  This brings up the hot-reloading `api`, `consumer-ztf`, and `scheduler-ztf` with `cargo watch`, the
  `frontend` web app with the Vite dev server (hot module reload), plus the supporting Docker services
  they need.
  This may take a couple of minutes the first time you run it, as it needs to download the docker image for each service.
  To check if the containers are running and healthy, run `docker ps`.

  Once the stack is up:
  - The web app is served at [http://localhost:5173](http://localhost:5173)
  - The API is served at [http://localhost:4000](http://localhost:4000)

  The frontend lives in [`frontend/`](frontend/) (React + TypeScript + Vite). Editing files under
  `frontend/src` triggers a live rebuild in the container — no restart needed. The dev server proxies
  `/api` requests to the `api` service, so the full stack works locally out of the box.

  **Note:** Docker Compose will automatically use the environment variables from your `.env` file to configure the MongoDB container with your specified credentials.

3. Delete existing ZTF Kafka topics and produce alerts for testing:

    ```bash
    make delete-produce-ztf
    ```
   _If you change the producer date or program, make sure the consumer is reading the same topic date/program combination._

### Alert Production (not required for production use)

BOOM is meant to be run in production, reading from a real-time Kafka stream of astronomical alerts. **That said, we made it possible to process ZTF alerts from the [ZTF alerts public archive](https://ztf.uw.edu/alerts/public/).**
This is a great way to test BOOM on real data at scale, and not just using the unit tests. To start a Kafka producer, you can run the following command:

```bash
cargo run --release --bin kafka_producer <SURVEY> [DATE] [PROGRAMID]
```

_To see the list of all parameters, documentation, and examples, run the following command:

```bash
cargo run --release --bin kafka_producer -- --help
```

As an example, let's say you want to produce public ZTF alerts that were observed on `20240617` UTC. You can run the following command:

```bash
cargo run --release --bin kafka_producer ztf 20240617 public
```

You can leave that running in the background, and start the rest of the pipeline in another terminal.

*If you'd like to clear the `Kafka` topic before starting the producer, you can run the following command:*

```bash
docker exec -it broker /opt/kafka/bin/kafka-topics.sh --bootstrap-server broker:9092 --delete --topic ztf_YYYYMMDD_programid1
```

### Alert Consumption

Next, you can start the `Kafka` consumer with:

```bash
cargo run --release --bin kafka_consumer <SURVEY> --programids [PROGRAMIDS]
```

This will start a `Kafka` consumer, which will read the alerts from a given `Kafka` topic and transfer them to `Redis`/`Valkey` in-memory queue that the processing pipeline will read from.

Which night(s) it reads is set by `--from` or `--on`, both taking a UTC date in
`YYYYMMDD` format. They are mutually exclusive, and with neither the consumer
starts on today's topic(s):

- `--from DATE` starts at that date and keeps going: every night since is
  subscribed at once, each new nightly topic is picked up as it appears, and the
  process never exits. Partitions the consumer group has already read resume
  where they left off.
- `--on DATE` replays that date's topic(s) alone, never rolling onto new nights.
  It runs in its own consumer group (the configured one suffixed with the date)
  and commits no offsets, so it leaves the long-running consumers alone and the
  night can be replayed as often as needed. It keeps running once the topics are
  drained, unless you add `--exit-on-eof`, which is only accepted alongside
  `--on`.

To continue with the previous example, you can run:

```bash
# Consume that night and every night after it:
cargo run --release --bin kafka_consumer ztf --from 20240617 --programids public

# Re-ingest that single night, then exit:
cargo run --release --bin kafka_consumer ztf --on 20240617 --programids public --exit-on-eof
```

### Alert Processing

Now that alerts have been queued for processing, let's start the workers that will process them. Instead of starting each worker manually, we provide the `scheduler` binary. You can run it with:

```bash
cargo run --release --bin scheduler <SURVEY> [CONFIG_PATH]
```

Where `<SURVEY>` is the name of the stream you want to process.
For example, to process ZTF alerts, you can run:

```bash
cargo run --release --bin scheduler ztf
```

## Running BOOM in production

### Using Docker

In production, BOOM runs the default services alongside a set of dedicated services defined in `docker-compose.yaml` under the `prod` profile: `api`, `consumer-ztf-public`, `consumer-ztf-partnership`, `consumer-ztf-caltech`, `consumer-lsst`, `consumer-winter`, `scheduler-ztf`, `scheduler-lsst`, `scheduler-winter`, `scheduler-askap`, and `frontend`. `consumer-decam` and `scheduler-decam` sit in a separate `decam` profile, which the deploy workflow adds only when `BOOM_KAFKA__CONSUMER__DECAM__SERVER` is set. The Rust services each start their binary automatically at container startup; `frontend` builds the web app and serves it with nginx.

Bring up the full prod stack with:

```bash
docker compose --profile prod up -d
```

Or start individual services:

```bash
docker compose --profile prod up -d consumer-ztf-public scheduler-ztf
```

One-shot operational work — catalog ingests, migrations, reprocessing — runs through the [task system](docs/task-system.md) rather than as a binary. Start one from the admin page, or submit it to the API:

```bash
curl -X POST http://localhost:4000/tasks \
  -H "Authorization: Bearer $TOKEN" -H 'Content-Type: application/json' \
  -d '{"task_type": "migrate_snr", "params": {"survey": "ztf"}}'
```

There is deliberately no binary to run over SSH. These jobs take hours, so they have to survive a deploy, stream their logs while running, and be cancellable — and each one records who ran it, with which parameters, under which release, in the append-only `data_mutations` ledger. None of that is available to a process started from a shell.

To tail logs or open a shell in a running container:

```bash
docker compose logs -f scheduler-ztf
docker compose exec scheduler-ztf /bin/bash
```

The scheduler prints a variety of messages to your terminal, e.g.:

- At the start you should see a bunch of `Processed alert with candid: <alert_candid>, queueing for classification` messages, which means that the fake alert worker is picking up on the alerts, processed them, and is queueing them for classification.
- You should then see some `received alerts len: <nb_alerts>` messages, which means that the enrichment worker is processing the alerts successfully.
- You should not see anything related to the filter worker. **This is normal, as we did not define any filters yet!** The next version of the README will include instructions on how to upload a dummy filter to the system for testing purposes.
- What you should definitely see is a lot of `heart beat (MAIN)` messages, which means that the scheduler is running and managing the workers correctly.

Metrics are collected by Prometheus and visible on a Grafana dashboard.
See the [observability docs](docs/observability.md) for more information.

Babamul user-facing usage — who calls the API and who consumes the Kafka
stream — is tracked separately in PostHog and Grafana; see the
[analytics docs](docs/analytics.md).

## Stopping BOOM

To stop BOOM, you can simply stop the `Kafka` consumer with `CTRL+C`, and then stop the scheduler with `CTRL+C` as well.
You can also stop the docker containers with:

```bash
docker compose down
```

When you stop the scheduler, it will attempt to gracefully stop all the workers by sending them interrupt signals.
This is still a work in progress, so you might see some error handling taking place in the logs.

**In the next version of the README, we'll provide the user with example scripts to read the output of BOOM (i.e. the alerts that passed the filters) from `Kafka` topics. For now, alerts are send back to `Redis`/`valkey` if they pass any filters.**

## Logging

The logging level is configured using the `RUST_LOG` environment variable, which can be set to one or more directives described in the [`tracing_subscriber` docs](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/filter/struct.EnvFilter.html).
The simplest directives are "trace", "debug", "info", "warn", "error", and "off", though more advanced directives can be used to set the level for particular crates.
An example of this is boom's default directive---what boom uses when `RUST_LOG` is not set---which is "info,ort=error".
This directive means boom will log at the INFO level, with events from the `ort` crate specifically limited to ERROR.

Setting `RUST_LOG` overwrites the default directive. For instance, `RUST_LOG=debug` will show all DEBUG events from all crates (including `ort`).
If you need to change the general level while keeping `ort` events limited to ERROR, then you'll have to specify that explicitly, e.g., `RUST_LOG=debug,ort=error`.
If you find the filtering on `ort` too restrictive, but you don't want to open it up to INFO, you can set `RUST_LOG=info,ort=warn`.
There's nothing special about `ort` here; directives can be used to control events from any crate.
It's just that `ort` tends to be significantly "noisier" than all of our other dependencies, so it's a useful example.

Span events can be added to the log by setting the `BOOM_SPAN_EVENTS` environment variable to one or more of the following [span lifecycle options](https://docs.rs/tracing-subscriber/latest/tracing_subscriber/fmt/struct.Layer.html#method.with_span_events): "new", "enter", "exit", "close", "active", "full", or "none", where multiple values are separated by a comma.
For example, to see events for when spans open and close, set `BOOM_SPAN_EVENTS=new,close`.
"close" is notable because it creates events with execution time information, which may be useful for profiling.

As a more complete example, the following sets the logging level to DEBUG, with `ort` specifically set to WARN, and enables "new" and "close" span events while running the scheduler:

```bash
RUST_LOG=debug,ort=warn BOOM_SPAN_EVENTS=new,close cargo run --bin scheduler -- ztf
```

## Running Benchmark

This repository includes a benchmark to test the system and get an idea of the time it takes to process a certain number of alerts.
This benchmark uses Docker to build the image and run the benchmark.
The steps to run the benchmark are as follows:

### Download Data

Download the ZTF alerts auxiliary data dump

```
mkdir -p ./data/alerts
```

**For Linux:**
```
wget -q https://github.com/boom-astro/boom/releases/download/test-data-v1/boom_throughput.ZTF_alerts_aux.dump.gz -O ./data/alerts/boom_throughput.ZTF_alerts_aux.dump.gz
```
**For macOS:**
```
curl -sL https://github.com/boom-astro/boom/releases/download/test-data-v1/boom_throughput.ZTF_alerts_aux.dump.gz -o ./data/alerts/boom_throughput.ZTF_alerts_aux.dump.gz
```

Download the NED catalog for crossmatching.
```
wget -q https://github.com/boom-astro/boom/releases/download/test-data-v1/BOOM.NED.json.gz -O ./data/alerts/BOOM.NED.json.gz
```
**For macOS:**
```
curl -sL https://github.com/boom-astro/boom/releases/download/test-data-v1/BOOM.NED.json.gz -o ./data/alerts/BOOM.NED.json.gz
```

### Start Benchmark
Using Docker:
```bash
uv run tests/throughput/run.py
```

`--clickhouse` also runs ClickHouse and has the alert workers copy photometry
there after MongoDB; afterward the run checks that ClickHouse holds exactly the
points the night added to aux, and writes `clickhouse_stats.json` to the logs
directory.

Another night is picked with environment variables: `NIGHT` (and `NIGHT_DIR` if
its alerts live outside `data/alerts`), `AUX_DUMP` for its aux history, and the
counts to expect, `EXPECTED_ALERTS`, `EXPECTED_AUX_ALERTS` and
`EXPECTED_OUTPUT_ALERTS` (empty skips the last two checks).
`EXTRA_COMPOSE_FILES`, colon-separated, adds compose overrides, such as one that
starts from a prepared MongoDB volume instead of restoring the night each run.

## Contributing

We welcome contributions! Please read the [CONTRIBUTING.md](CONTRIBUTING.md) file for more information.
We rely on [GitHub issues](https://github.com/boom-astro/boom/issues) to track bugs and feature requests.
