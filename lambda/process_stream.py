"""
process_stream.py

Minimal Lambda handler for the RetailPulse streaming path. Triggered by
the Kinesis stream, it decodes each batch of records and writes them as
JSON Lines to the S3 raw zone. Deliberately does nothing clever — this
is the MVP stand-in; real cleaning happens later in transform_events.py.

Deploy: set this as the handler for a Lambda with a Kinesis trigger,
and set the RETAILPULSE_BUCKET environment variable to your S3 bucket.

Local testing: run this file directly. With no RETAILPULSE_BUCKET set,
it writes to a local file instead of S3, so you can verify the decode
logic before any AWS resources exist.
"""

import base64
import json
import os
from datetime import datetime, timezone

BUCKET = os.environ.get("RETAILPULSE_BUCKET")
RAW_PREFIX = os.environ.get("RAW_EVENTS_PREFIX", "raw/events")


def decode_record(record):
    payload = base64.b64decode(record["kinesis"]["data"])
    return json.loads(payload)


def write_batch(events):
    """Write a batch of decoded events as JSON Lines.

    Writes to S3 when RETAILPULSE_BUCKET is set (real Lambda deployment);
    otherwise falls back to a local file, so this logic is testable
    before any Kinesis stream or bucket actually exists.
    """
    body = "\n".join(json.dumps(e) for e in events) + "\n"
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    key = f"{RAW_PREFIX}/events_{timestamp}.jsonl"

    if BUCKET:
        import boto3
        boto3.client("s3").put_object(Bucket=BUCKET, Key=key, Body=body)
        print(f"Wrote {len(events)} events to s3://{BUCKET}/{key}")
    else:
        local_path = f"events_{timestamp}.jsonl"
        with open(local_path, "w") as f:
            f.write(body)
        print(f"[local mode] Wrote {len(events)} events to {local_path}")


def handler(event, context=None):
    """Entry point Lambda invokes for each batch of Kinesis records."""
    events = [decode_record(r) for r in event.get("Records", [])]
    if events:
        write_batch(events)
    return {"processed": len(events)}


if __name__ == "__main__":
    # Local smoke test: build a fake Kinesis event payload in the same
    # shape AWS would actually send, and run it through the handler
    # without needing any AWS resources provisioned.
    sample_events = [
        {"event_id": "e1", "event_type": "PAGE_VIEW", "customer_id": "C1001",
         "session_id": "S10042", "product_id": "P002", "timestamp": "2026-06-27T10:15:00+00:00"},
        {"event_id": "e2", "event_type": "add_to_cart", "customer_id": "",
         "session_id": "S10042", "product_id": "P004", "timestamp": "2026-06-27T10:16:30+00:00"},
    ]
    fake_kinesis_event = {
        "Records": [
            {"kinesis": {"data": base64.b64encode(json.dumps(e).encode()).decode()}}
            for e in sample_events
        ]
    }
    result = handler(fake_kinesis_event)
    print(f"Handler result: {result}")
