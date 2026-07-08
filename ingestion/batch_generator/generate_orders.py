"""
generate_orders.py

Generates a fake, deliberately messy batch of e-commerce order data,
simulating a daily ERP export. This is the batch source for the
RetailPulse MVP pipeline.

The mess is intentional: duplicate order_ids, missing customer_ids, and
inconsistent date formats — the same kinds of problems a real ERP export
would produce, so the downstream transform step has real work to do.

Usage:
    # Write 60 rows to a local CSV
    python generate_orders.py --rows 60

    # Write to a specific local path
    python generate_orders.py --rows 60 --out orders_2026-06-27.csv

    # Generate and upload straight to S3 (requires boto3 + AWS credentials)
    python generate_orders.py --rows 60 --upload --bucket retailpulse-dev-yourname
"""

import argparse
import csv
import random
from datetime import datetime, timedelta

PRODUCTS = [
    ("P001", "Wireless Mouse", 19.99),
    ("P002", "Mechanical Keyboard", 79.99),
    ("P003", "USB-C Hub", 34.50),
    ("P004", "Laptop Stand", 24.99),
    ("P005", "Webcam HD", 45.00),
    ("P006", "Noise Cancelling Headphones", 129.99),
    ("P007", "Desk Lamp", 22.30),
    ("P008", "Monitor Arm", 59.00),
]

STATUSES = ["completed", "completed", "completed", "cancelled", "refunded", "pending"]

# Deliberately inconsistent date formats across rows, like a real export
# pulled from a system that changed its locale settings at some point.
DATE_FORMATS = ["%Y-%m-%d", "%m/%d/%Y", "%d-%m-%Y"]

FIELDNAMES = [
    "order_id", "customer_id", "order_date", "product_id",
    "product_name", "quantity", "unit_price", "status",
]


def random_date(days_back=30):
    base = datetime.now() - timedelta(days=random.randint(0, days_back))
    fmt = random.choice(DATE_FORMATS)
    return base.strftime(fmt)


def make_row(order_id):
    product_id, product_name, price = random.choice(PRODUCTS)
    quantity = random.randint(1, 5)

    customer_id = f"C{random.randint(1000, 1099)}"
    if random.random() < 0.15:
        customer_id = ""  # missing customer_id — happens in real exports

    price_str = f"{price:.2f}"
    if random.random() < 0.2:
        price_str = f"${price:.2f}"  # inconsistent currency formatting

    return {
        "order_id": order_id,
        "customer_id": customer_id,
        "order_date": random_date(),
        "product_id": product_id,
        "product_name": product_name,
        "quantity": quantity,
        "unit_price": price_str,
        "status": random.choice(STATUSES),
    }


def generate_rows(n_rows):
    rows = [make_row(f"O{10000 + i}") for i in range(n_rows)]

    # Inject a handful of duplicate order_ids — real ERP exports occasionally
    # re-send a row, and your transform step needs to handle that, not assume
    # order_id is a clean unique key.
    n_dupes = max(1, n_rows // 20)
    for _ in range(n_dupes):
        rows.append(dict(random.choice(rows)))

    random.shuffle(rows)
    return rows


def write_csv(rows, path):
    with open(path, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDNAMES)
        writer.writeheader()
        writer.writerows(rows)


def upload_to_s3(local_path, bucket, key):
    import boto3
    s3 = boto3.client("s3")
    s3.upload_file(local_path, bucket, key)
    print(f"Uploaded to s3://{bucket}/{key}")


def main():
    parser = argparse.ArgumentParser(description="Generate fake, messy RetailPulse order data.")
    parser.add_argument("--rows", type=int, default=60, help="Number of base rows to generate")
    parser.add_argument("--out", type=str, default=None,
                         help="Local output path (default: orders_<today>.csv)")
    parser.add_argument("--upload", action="store_true", help="Upload result to S3 after generating")
    parser.add_argument("--bucket", type=str, default=None, help="S3 bucket name (required if --upload)")
    parser.add_argument("--prefix", type=str, default="raw/orders", help="S3 key prefix")
    args = parser.parse_args()

    today = datetime.now().strftime("%Y-%m-%d")
    out_path = args.out or f"orders_{today}.csv"

    rows = generate_rows(args.rows)
    write_csv(rows, out_path)
    n_dupes = len(rows) - args.rows
    print(f"Wrote {len(rows)} rows ({args.rows} base + {n_dupes} injected duplicates) to {out_path}")

    if args.upload:
        if not args.bucket:
            raise SystemExit("--upload requires --bucket")
        key = f"{args.prefix}/orders_{today}.csv"
        upload_to_s3(out_path, args.bucket, key)


if __name__ == "__main__":
    main()
