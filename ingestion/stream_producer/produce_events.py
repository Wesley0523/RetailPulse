"""
produce_events.py

Generates fake e-commerce clickstream events and either writes them
locally as JSON Lines (for testing without AWS) or pushes them to a
Kinesis Data Stream one record at a time, simulating real-time traffic.

Like the batch generator, the mess here is deliberate: inconsistent
event_type casing, occasional anonymous (missing customer_id) events,
and a few duplicate event_ids — Kinesis only guarantees at-least-once
delivery, so a real consumer has to handle duplicates anyway.

Usage:
    # Local mode — no AWS needed, good for testing the Lambda handler
    python produce_events.py --count 30 --out events_local.jsonl

    # Stream mode — pushes to a real Kinesis stream
    python produce_events.py --count 30 --stream retailpulse-clickstream --delay 0.5
"""

import argparse
import json
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

# Deliberately inconsistent casing, like events logged by two different
# app versions that never agreed on a naming convention.
EVENT_TYPES = ["page_view", "PAGE_VIEW", "add_to_cart", "remove_from_cart",
               "checkout_start", "purchase"]

PRODUCT_IDS = [f"P{n:03d}" for n in range(1, 9)]


def random_timestamp(minutes_back=60):
    ts = datetime.now(timezone.utc) - timedelta(minutes=random.randint(0, minutes_back))
    return ts.isoformat()


def make_event():
    customer_id = f"C{random.randint(1000, 1099)}"
    if random.random() < 0.1:
        customer_id = ""  # anonymous / unauthenticated session

    return {
        "event_id": str(uuid.uuid4()),
        "event_type": random.choice(EVENT_TYPES),
        "customer_id": customer_id,
        "session_id": f"S{random.randint(10000, 10999)}",
        "product_id": random.choice(PRODUCT_IDS),
        "timestamp": random_timestamp(),
    }


def generate_events(n):
    events = [make_event() for _ in range(n)]

    n_dupes = max(1, n // 25)
    for _ in range(n_dupes):
        events.append(dict(random.choice(events)))

    random.shuffle(events)
    return events


def write_local(events, path):
    with open(path, "w") as f:
        for e in events:
            f.write(json.dumps(e) + "\n")
    print(f"Wrote {len(events)} events to {path}")


def push_to_kinesis(events, stream_name, delay):
    import boto3
    client = boto3.client("kinesis")
    for e in events:
        client.put_record(
            StreamName=stream_name,
            Data=json.dumps(e).encode("utf-8"),
            PartitionKey=e["session_id"],
        )
        if delay:
            time.sleep(delay)
    print(f"Pushed {len(events)} events to Kinesis stream '{stream_name}'")


def main():
    parser = argparse.ArgumentParser(description="Generate fake RetailPulse clickstream events.")
    parser.add_argument("--count", type=int, default=30, help="Number of base events to generate")
    parser.add_argument("--out", type=str, default="events_local.jsonl",
                         help="Local output path (used when --stream is not set)")
    parser.add_argument("--stream", type=str, default=None,
                         help="Kinesis stream name. If set, pushes events there instead of writing locally")
    parser.add_argument("--delay", type=float, default=0.0,
                         help="Seconds to sleep between records when streaming, to simulate real traffic")
    args = parser.parse_args()

    events = generate_events(args.count)

    if args.stream:
        push_to_kinesis(events, args.stream, args.delay)
    else:
        write_local(events, args.out)


if __name__ == "__main__":
    main()
