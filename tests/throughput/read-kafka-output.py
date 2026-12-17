"""Script to read the Kafka output from the BOOM throughput test."""
# /// script
# requires-python = ">=3.13,<3.15"
# dependencies = [
#     "confluent-kafka",
# ]
# ///

import argparse
import os
from confluent_kafka import Consumer, KafkaException

parser = argparse.ArgumentParser(description="Read the Kafka output from the BOOM throughput test.")
parser.add_argument(
    "--server",
    required=False,
    default="localhost:9092",
    help="The bootstrap server to connect to."
)
args = parser.parse_args()

# Now let's check that we can read all the alerts from babamul.* kafka topics.
consumer_conf = {
    "bootstrap.servers": args.server,
    "group.id": "throughput-benchmarking-verify",
    "auto.offset.reset": "earliest",
}
consumer = Consumer(consumer_conf)
topic = "^babamul.*"
consumer.subscribe([topic])
n_alerts = 0
try:
    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            break
        if msg.error():
            raise KafkaException(msg.error())
        n_alerts += 1
finally:
    consumer.close()

# The default night's count; another night sets its own, or an empty value to skip.
n_expected = os.environ.get("EXPECTED_OUTPUT_ALERTS", "22677")

if n_expected and n_alerts != int(n_expected):
    raise RuntimeError(f"Expected {n_expected} alerts, but got {n_alerts}")

print(f"Read {n_alerts} alerts from topic {topic}")
