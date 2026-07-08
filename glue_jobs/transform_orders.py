"""
transform_orders.py

Local pandas version of the RetailPulse batch transform. Reads a raw,
messy orders export and writes a cleaned curated version.

This is the MVP stand-in for what later becomes an AWS Glue (PySpark) job —
the logic here is what you'll port over once the shape of the cleaning
rules is proven.

Usage:
    # Local file in, local file out
    python transform_orders.py --in orders_2026-06-27.csv --out curated_orders.csv

    # Read raw from S3, write curated back to S3 (requires boto3 + credentials)
    python transform_orders.py --bucket retailpulse-dev-yourname \\
        --raw-key raw/orders/orders_2026-06-27.csv \\
        --curated-key curated/orders.csv
"""

import argparse
import sys

import pandas as pd

DATE_FORMATS = ["%Y-%m-%d", "%m/%d/%Y", "%d-%m-%Y"]


def parse_messy_date(value):
    """Try each known export format until one parses successfully."""
    for fmt in DATE_FORMATS:
        try:
            return pd.to_datetime(value, format=fmt)
        except (ValueError, TypeError):
            continue
    return pd.NaT  # unparseable — flagged downstream, never silently dropped


def clean_unit_price(value):
    """Strip currency symbols/whitespace and coerce to float."""
    if pd.isna(value):
        return None
    cleaned = str(value).replace("$", "").replace(",", "").strip()
    try:
        return float(cleaned)
    except ValueError:
        return None


def transform(df):
    rows_in = len(df)

    # 1. Normalize dates to a single ISO 8601 column
    df["order_date"] = df["order_date"].apply(parse_messy_date)

    # 2. Normalize price formatting (handles "$19.99" vs "19.99")
    df["unit_price"] = df["unit_price"].apply(clean_unit_price)

    # 3. Flag rows with a missing customer_id rather than dropping them —
    #    a real pipeline surfaces data quality issues, it doesn't hide them
    is_blank = df["customer_id"].astype(str).str.strip() == ""
    df["is_missing_customer"] = df["customer_id"].isna() | is_blank

    # 4. Drop exact duplicate order_ids, keeping the first occurrence
    duplicate_count = int(df["order_id"].duplicated().sum())
    df = df.drop_duplicates(subset="order_id", keep="first")

    # 5. Derived column useful for downstream BI / dbt marts
    df["line_total"] = df["quantity"] * df["unit_price"]

    rows_out = len(df)
    print(f"Rows in: {rows_in} | duplicate order_ids removed: {duplicate_count} | rows out: {rows_out}")
    print(f"Rows with missing customer_id: {int(df['is_missing_customer'].sum())}")
    print(f"Rows with unparseable order_date: {int(df['order_date'].isna().sum())}")

    return df


def load_local(path):
    return pd.read_csv(path)


def load_from_s3(bucket, key):
    import boto3
    s3 = boto3.client("s3")
    obj = s3.get_object(Bucket=bucket, Key=key)
    return pd.read_csv(obj["Body"])


def save_local(df, path):
    df.to_csv(path, index=False)
    print(f"Wrote curated data to {path}")


def save_to_s3(df, bucket, key):
    import boto3
    from io import StringIO

    buf = StringIO()
    df.to_csv(buf, index=False)
    boto3.client("s3").put_object(Bucket=bucket, Key=key, Body=buf.getvalue())
    print(f"Wrote curated data to s3://{bucket}/{key}")


def main():
    parser = argparse.ArgumentParser(description="Clean a raw RetailPulse orders export.")
    parser.add_argument("--in", dest="in_path", type=str, help="Local input CSV path")
    parser.add_argument("--out", dest="out_path", type=str, default="curated_orders.csv",
                         help="Local output CSV path")
    parser.add_argument("--bucket", type=str, default=None, help="S3 bucket (switches to S3 mode)")
    parser.add_argument("--raw-key", type=str, default=None, help="S3 key for raw input")
    parser.add_argument("--curated-key", type=str, default=None, help="S3 key for curated output")
    args = parser.parse_args()

    if args.bucket:
        if not args.raw_key or not args.curated_key:
            sys.exit("--bucket mode requires --raw-key and --curated-key")
        df = load_from_s3(args.bucket, args.raw_key)
    else:
        if not args.in_path:
            sys.exit("Provide --in for local mode, or --bucket/--raw-key/--curated-key for S3 mode")
        df = load_local(args.in_path)

    df = transform(df)

    if args.bucket:
        save_to_s3(df, args.bucket, args.curated_key)
    else:
        save_local(df, args.out_path)


if __name__ == "__main__":
    main()
