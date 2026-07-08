"""
transform_events.py

Local pandas version of the RetailPulse clickstream transform. Reads raw
JSON Lines event files (as written by the Lambda stream processor) and
writes a cleaned curated CSV — the MVP stand-in for a future Glue/Spark job.

Usage:
    python transform_events.py --in events_local.jsonl --out curated_events.csv
    python transform_events.py --in "events_*.jsonl" --out curated_events.csv

    python transform_events.py --bucket retailpulse-dev-yourname \\
        --raw-prefix raw/events --curated-key curated/events/events.csv
"""

import argparse
import glob
import json
import sys

import pandas as pd


def normalize_event_type(value):
    return str(value).strip().lower()


def load_local_jsonl(path_or_glob):
    paths = sorted(glob.glob(path_or_glob)) or [path_or_glob]
    rows = []
    for path in paths:
        with open(path) as f:
            for line in f:
                line = line.strip()
                if line:
                    rows.append(json.loads(line))
    return pd.DataFrame(rows)


def load_from_s3(bucket, prefix):
    import boto3
    s3 = boto3.client("s3")
    rows = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            body = s3.get_object(Bucket=bucket, Key=obj["Key"])["Body"].read().decode("utf-8")
            for line in body.splitlines():
                if line.strip():
                    rows.append(json.loads(line))
    return pd.DataFrame(rows)


def transform(df):
    rows_in = len(df)

    # 1. Normalize timestamp to a real datetime column.
    #    Renamed to event_timestamp because TIMESTAMP is a reserved word
    #    in Athena/Presto SQL and would need quoting everywhere otherwise.
    df["event_timestamp"] = pd.to_datetime(df["timestamp"], errors="coerce", utc=True)
    df = df.drop(columns=["timestamp"])

    # 2. Normalize event_type casing ("PAGE_VIEW" vs "page_view")
    df["event_type"] = df["event_type"].apply(normalize_event_type)

    # 3. Flag anonymous events rather than dropping them
    is_blank = df["customer_id"].astype(str).str.strip() == ""
    df["is_anonymous"] = df["customer_id"].isna() | is_blank

    # 4. Drop exact duplicate event_ids — expected under Kinesis's
    #    at-least-once delivery guarantee, not a sign something broke
    duplicate_count = int(df["event_id"].duplicated().sum())
    df = df.drop_duplicates(subset="event_id", keep="first")

    rows_out = len(df)
    print(f"Rows in: {rows_in} | duplicate event_ids removed: {duplicate_count} | rows out: {rows_out}")
    print(f"Anonymous events: {int(df['is_anonymous'].sum())}")
    print(f"Unparseable timestamps: {int(df['event_timestamp'].isna().sum())}")

    return df


def main():
    parser = argparse.ArgumentParser(description="Clean raw RetailPulse clickstream events.")
    parser.add_argument("--in", dest="in_path", type=str,
                         help="Local input path or glob (e.g. 'events_*.jsonl')")
    parser.add_argument("--out", dest="out_path", type=str, default="curated_events.csv",
                         help="Local output CSV path")
    parser.add_argument("--bucket", type=str, default=None, help="S3 bucket (switches to S3 mode)")
    parser.add_argument("--raw-prefix", type=str, default=None, help="S3 prefix containing raw event files")
    parser.add_argument("--curated-key", type=str, default=None, help="S3 key for curated output")
    args = parser.parse_args()

    if args.bucket:
        if not args.raw_prefix or not args.curated_key:
            sys.exit("--bucket mode requires --raw-prefix and --curated-key")
        df = load_from_s3(args.bucket, args.raw_prefix)
    else:
        if not args.in_path:
            sys.exit("Provide --in for local mode, or --bucket/--raw-prefix/--curated-key for S3 mode")
        df = load_local_jsonl(args.in_path)

    df = transform(df)

    if args.bucket:
        import boto3
        from io import StringIO
        buf = StringIO()
        df.to_csv(buf, index=False)
        boto3.client("s3").put_object(Bucket=args.bucket, Key=args.curated_key, Body=buf.getvalue())
        print(f"Wrote curated data to s3://{args.bucket}/{args.curated_key}")
    else:
        df.to_csv(args.out_path, index=False)
        print(f"Wrote curated data to {args.out_path}")


if __name__ == "__main__":
    main()
