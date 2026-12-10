"""Script to benchmark BOOM."""
# /// script
# requires-python = ">=3.13,<3.15"
# dependencies = [
#     "pyyaml",
#     "pandas>2",
#     "astropy",
# ]
# ///

import argparse
import json
import os
import re
import subprocess
import urllib.parse

import pandas as pd
import yaml
from astropy.time import Time

# Match an ISO-8601 timestamp like `2026-05-07T18:00:00.000000Z` anywhere in
# the line. Boom log lines may now be prefixed with `trace_id=<hex> span_id=<hex>`
# from the OTel formatter when an active span is in scope, so positional
# splitting (`line.split()[2]`) is no longer reliable.
TIMESTAMP_RE = re.compile(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z")


def parse_log_timestamp(line: str) -> pd.Timestamp:
    # Strip any ANSI escapes that older log lines might still contain.
    cleaned = line.replace("\x1b[2m", "").replace("\x1b[0m", "")
    match = TIMESTAMP_RE.search(cleaned)
    if not match:
        raise ValueError(f"Could not find ISO timestamp in log line: {line!r}")
    return pd.to_datetime(match.group(0))

# First, create the config
parser = argparse.ArgumentParser(description="Benchmark BOOM")
parser.add_argument(
    "--n-alert-workers",
    type=int,
    default=4,
    help="Number of alert workers to use for benchmarking.",
)
parser.add_argument(
    "--n-enrichment-workers",
    type=int,
    default=4,
    help="Number of enrichment workers to use for benchmarking.",
)
parser.add_argument(
    "--n-filter-workers",
    type=int,
    default=2,
    help="Number of filter workers to use for benchmarking.",
)
parser.add_argument(
    "--keep-up",
    action="store_true",
    help="Whether to keep the BOOM services up after the benchmark completes.",
    default=False,
)
parser.add_argument(
    "--cutouts-storage-type",
    choices=["s3", "mongo"],
    default="mongo",
    help="Cutout storage backend to benchmark (default: mongo).",
)
parser.add_argument(
    "--cache-ttl-seconds",
    type=int,
    default=30,
    help="Cutout cache TTL in seconds, S3 only (default: 30).",
)
parser.add_argument(
    "--cache-max-memory",
    default="1gb",
    help="Cutout cache max memory, S3 only (default: 1gb).",
)
parser.add_argument(
    "--boom-repo-dir",
    help="Path to the BOOM repo directory.",
    default=".",
)
parser.add_argument(
    "--base-enrichment",
    action="store_true",
    help="Skip AppleCiDEr, the Villar fits and the light-curve fits.",
    default=False,
)
parser.add_argument(
    "--timeout",
    type=int,
    default=300,
    help="Number of seconds to wait before considering the benchmark a failure.",
)
external = parser.add_argument_group(
    "external MongoDB",
    "Benchmark against a running MongoDB holding the production catalogs, "
    "crossmatching against them as --prod-config does. The containers that use it "
    "share the host's network. The login is MONGO_USER/MONGO_PASS from the "
    "environment or --env-file; the password never reaches disk.",
)
external.add_argument("--external-mongo", action="store_true", default=False)
external.add_argument("--mongo-host", default="127.0.0.1")
external.add_argument("--mongo-port", type=int, default=27017)
external.add_argument(
    "--mongo-db",
    default="boom",
    help="Database holding the catalogs; its ZTF_alerts* and filters are "
    "dropped and rewritten (default: boom).",
)
external.add_argument("--env-file", default=".env")
external.add_argument("--prod-config", default="config/prod/umn/config.yaml")
external.add_argument(
    "--exclude-catalogs",
    nargs="*",
    default=[],
    help="Catalogs dropped from the production crossmatch.",
)
args = parser.parse_args()


def mongo_login() -> tuple[str, str]:
    values = dict(os.environ)
    path = os.path.join(args.boom_repo_dir, args.env_file)
    if "MONGO_PASS" not in values and os.path.exists(path):
        with open(path) as f:
            for line in f:
                key, sep, value = line.strip().partition("=")
                if sep and not key.startswith("#"):
                    values.setdefault(key.strip(), value.strip().strip("'\""))
    if not values.get("MONGO_USER") or not values.get("MONGO_PASS"):
        parser.error(f"--external-mongo needs MONGO_USER and MONGO_PASS (env or {path})")
    return values["MONGO_USER"], values["MONGO_PASS"]


if args.external_mongo:
    if args.cutouts_storage_type != "mongo":
        parser.error("--external-mongo only supports --cutouts-storage-type mongo")
    mongo_username, mongo_password = mongo_login()
    db_name = args.mongo_db
    # On the host network, Kafka, Valkey and ClickHouse are their published ports.
    hosts = {"mongo": args.mongo_host, "redis": "localhost", "kafka": "localhost"}
    ports = {"mongo": args.mongo_port, "redis": 6379, "kafka": 9092}
    clickhouse_url = "http://localhost:18123"
else:
    mongo_username, mongo_password = "mongoadmin", "mongoadminsecret"
    db_name = "boom-benchmarking"
    hosts = {"mongo": "mongo", "redis": "valkey", "kafka": "broker"}
    ports = {"mongo": 27017, "redis": 6379, "kafka": 29092}
    clickhouse_url = "http://clickhouse:8123"
# An external password reaches the containers only through the environment.
config_password = "" if args.external_mongo else mongo_password
with open(os.path.join(args.boom_repo_dir, "config.yaml"), "r") as f:
    config = yaml.safe_load(f)
config["database"]["host"] = hosts["mongo"]
config["database"]["port"] = ports["mongo"]
config["database"]["name"] = db_name
config["database"]["username"] = mongo_username
config["database"]["password"] = config_password
config["redis"]["host"] = hosts["redis"]
config["redis"]["port"] = ports["redis"]
config["kafka"]["consumer"]["ztf"]["server"] = f"{hosts['kafka']}:{ports['kafka']}"
config["kafka"]["consumer"]["ztf"]["group_id"] = "throughput-benchmarking"
config["kafka"]["producer"]["server"] = f"{hosts['kafka']}:{ports['kafka']}"
config["api"]["port"] = 4000
config["api"]["auth"]["secret_key"] = "1234"
config["api"]["auth"]["admin_password"] = "adminsecret"
config["cutouts_storage"]["type"] = args.cutouts_storage_type
if args.cutouts_storage_type == "s3":
    config["cutouts_storage"]["access_key"] = "rustfsadmin"
    config["cutouts_storage"]["secret_key"] = "rustfsadminsecret"
    config["cutouts_storage"]["cache"]["host"] = "valkey-cutouts"
    config["cutouts_storage"]["cache"]["ttl_seconds"] = args.cache_ttl_seconds
    config["cutouts_storage"]["cache"]["max_memory"] = args.cache_max_memory
elif args.cutouts_storage_type == "mongo":
    config["cutouts_storage"]["host"] = hosts["mongo"]
    config["cutouts_storage"]["port"] = ports["mongo"]
    config["cutouts_storage"]["name"] = db_name
    config["cutouts_storage"]["username"] = mongo_username
    config["cutouts_storage"]["password"] = config_password
if "clickhouse" in config:  # main has no ClickHouse
    config["clickhouse"]["url"] = clickhouse_url
    config["clickhouse"]["password"] = "boomthroughput"
config.setdefault("babamul", {})["enabled"] = True
config["workers"]["ztf"]["alert"]["n_workers"] = args.n_alert_workers
config["workers"]["ztf"]["enrichment"]["n_workers"] = args.n_enrichment_workers
config["workers"]["ztf"]["filter"]["n_workers"] = args.n_filter_workers
if args.base_enrichment:
    for stage in ("cider", "villar", "lightcurve_fits"):
        config["workers"]["ztf"]["enrichment"][stage] = False
crossmatch_catalogs = []
if args.external_mongo:
    with open(os.path.join(args.boom_repo_dir, args.prod_config), "r") as f:
        prod_crossmatch = yaml.safe_load(f)["crossmatch"]["ztf"]
    config["crossmatch"]["ztf"] = {
        name: entry
        for name, entry in prod_crossmatch.items()
        if entry is not None and name not in args.exclude_catalogs
    }
    crossmatch_catalogs = list(config["crossmatch"]["ztf"])
    print(f"Crossmatching against {len(crossmatch_catalogs)} catalogs: "
          + ", ".join(crossmatch_catalogs))
with open(
    os.path.join(args.boom_repo_dir, "tests", "throughput", "config.yaml"), "w"
) as f:
    yaml.safe_dump(config, f, default_flow_style=False, sort_keys=False)

# Reformat filter for insertion into database
with open(
    os.path.join(
        args.boom_repo_dir, "tests", "throughput", "cats150.pipeline.json"
    ),
    "r",
) as f:
    cats150 = json.load(f)

now_jd = Time.now().jd
for_insert = {
    "_id": "replaced-in-mongo-init-script",
    "name": "cats150-replaced-in-mongo-init-script",
    "survey": "ZTF",
    "user_id": "benchmarking",
    "permissions": {"ZTF": [1, 2, 3]},
    "active": True,
    "active_fid": "first",
    "fv": [
        {
            "fid": "first",
            "created_at": now_jd,
            "pipeline": json.dumps(cats150),
        }
    ],
    "created_at": now_jd,
    "updated_at": now_jd,
}
with open(
    os.path.join(
        args.boom_repo_dir, "tests", "throughput", "cats150.filter.json"
    ),
    "w",
) as f:
    json.dump(for_insert, f)

if os.environ.get("BOOM_GPU__ENABLED", "false").lower() == "true":
    gpus = len(
        [d for d in os.environ.get("BOOM_GPU__DEVICE_IDS", "0").split(",") if d.strip()]
    )
else:
    gpus = 0

logs_dir = os.path.join(
    f"{args.boom_repo_dir}/logs",
    "boom-"
    + (
        f"na={args.n_alert_workers}-"
        f"ne={args.n_enrichment_workers}-"
        f"nf={args.n_filter_workers}-"
        f"gpu={gpus}"
        + (f"-xmatch={len(crossmatch_catalogs)}cat" if args.external_mongo else "")
    ),
)

# Now run the benchmark
os.environ["BOOM_REPO_ROOT"] = os.path.abspath(args.boom_repo_dir)
os.environ["TIMEOUT_SECS"] = str(args.timeout)
os.environ["BOOM_CUTOUTS_STORAGE__TYPE"] = args.cutouts_storage_type
os.environ["BOOM_DB_NAME"] = db_name
if args.external_mongo:
    os.environ["EXTERNAL_MONGO"] = "true"
    os.environ["MONGO_BASE_URI"] = (
        f"mongodb://{urllib.parse.quote(mongo_username, safe='')}:"
        f"{urllib.parse.quote(mongo_password, safe='')}@{args.mongo_host}:{args.mongo_port}"
    )
    # compose.external-mongo.yaml hands these to the services that connect
    os.environ["BOOM_DATABASE__PASSWORD"] = mongo_password
    os.environ["BOOM_CUTOUTS_STORAGE__PASSWORD"] = mongo_password
    os.environ["CROSSMATCH_CATALOGS"] = ",".join(crossmatch_catalogs)
else:
    for name in ("EXTERNAL_MONGO", "MONGO_BASE_URI", "CROSSMATCH_CATALOGS"):
        os.environ.pop(name, None)
cmd = [
    "bash",
    os.path.join(args.boom_repo_dir, "tests", "throughput", "_run.sh"),
    logs_dir,
]
if args.keep_up:
    cmd.append("--keep-up")
subprocess.run(cmd, check=True)

# Now analyze the logs and raise an error if we're too slow
t1_b, t2_b = None, None

# To calculate BOOM wall time, take:
# - Start: timestamp of the first message received by the consumer
# - End: last timestamp in the scheduler log
with open(f"{logs_dir}/consumer.log") as f:
    lines = f.readlines()
    for line in lines:
        if "Consumer received first message, continuing..." in line:
            t1_b = parse_log_timestamp(line)
            break

if t1_b is None:
    raise ValueError("Could not find start time in consumer log")
with open(f"{logs_dir}/scheduler.log") as f:
    lines = f.readlines()
    if len(lines) < 3:
        raise ValueError(
            "Scheduler log has fewer than 3 lines; cannot determine end time."
        )
    t2_b = parse_log_timestamp(lines[-3])

wall_time_s = (t2_b - t1_b).total_seconds()
print(f"BOOM throughput test wall time: {wall_time_s:.1f} seconds")

# Save the wall time to a file
os.makedirs(logs_dir, exist_ok=True)
with open(os.path.join(logs_dir, "wall_time.txt"), "w") as f:
    f.write(f"{wall_time_s:.1f}\n")
