"""
Synthetic sales data generator.

Creates a CSV file of online store orders and uploads it to MinIO, into
sales-data/incoming/, where the Airflow DAG picks it up.

A small share of rows is made messy on purpose (duplicates, missing values,
inconsistent text, impossible quantities), so the pipeline has real cleaning
work to do.

Run from the project root (MinIO must be running):
    python data_generator/generate_sales.py
    python data_generator/generate_sales.py --rows 500 --days 60
    python data_generator/generate_sales.py --local-only     # don't upload
"""

import argparse
import csv
import io
import os
import random
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

from dotenv import load_dotenv
from minio import Minio

PROJECT_ROOT = Path(__file__).resolve().parent.parent
OUTPUT_DIR = PROJECT_ROOT / "data_generator" / "output"

BUCKET = "sales-data"
INCOMING_PREFIX = "incoming/"

COLUMNS = ["order_id", "order_date", "customer_id", "product", "category",
           "region", "quantity", "unit_price", "payment_method"]

# product: (category, price in rand)
PRODUCTS = {
    "Wireless Mouse":       ("Electronics", 349.00),
    "Bluetooth Speaker":    ("Electronics", 899.00),
    "USB-C Charger":        ("Electronics", 299.00),
    "Noise-Cancelling Headphones": ("Electronics", 2499.00),
    "Coffee Maker":         ("Home & Kitchen", 1299.00),
    "Non-Stick Pan":        ("Home & Kitchen", 459.00),
    "Kettle":               ("Home & Kitchen", 399.00),
    "Running Shoes":        ("Sports", 1199.00),
    "Yoga Mat":             ("Sports", 349.00),
    "Water Bottle":         ("Sports", 149.00),
    "Novel":                ("Books", 249.00),
    "Cookbook":             ("Books", 389.00),
    "Hoodie":               ("Clothing", 599.00),
    "T-Shirt":              ("Clothing", 199.00),
}
REGIONS = ["Gauteng", "Western Cape", "KwaZulu-Natal", "Eastern Cape", "Free State"]
PAYMENT_METHODS = ["Card", "EFT", "Cash on Delivery"]
NUMBER_OF_CUSTOMERS = 300


# ---------------------------------------------------------------------------
# Making the data
# ---------------------------------------------------------------------------

def make_orders(rows, days, batch_id):
    """Return a list of clean orders (one dictionary per order)."""
    today = datetime.now(timezone.utc).date()  # UTC, so it's the same on any machine
    orders = []
    for i in range(1, rows + 1):
        product = random.choice(list(PRODUCTS))
        category, price = PRODUCTS[product]
        orders.append({
            # batch_id is different for every file, so IDs never repeat across files
            "order_id": f"ORD-{batch_id}-{i:04d}",
            "order_date": (today - timedelta(days=random.randint(0, days - 1))).isoformat(),
            "customer_id": f"CUST-{random.randint(1, NUMBER_OF_CUSTOMERS):04d}",
            "product": product,
            "category": category,
            "region": random.choice(REGIONS),
            "quantity": random.choices([1, 2, 3, 4, 5], weights=[50, 25, 12, 8, 5])[0],
            "unit_price": f"{price:.2f}",
            "payment_method": random.choice(PAYMENT_METHODS),
        })
    return orders


def add_mess(orders, dirty_rate):
    """
    Damage a share of the orders in the ways real exports often go wrong.
    Returns a new list; duplicates are added as extra rows.
    """
    messy = []
    for order in orders:
        order = dict(order)
        if random.random() < dirty_rate:
            problem = random.choice(["missing", "text_format", "bad_quantity", "duplicate"])
            if problem == "missing":
                order[random.choice(["customer_id", "region", "unit_price"])] = ""
            elif problem == "text_format":
                column = random.choice(["category", "region", "payment_method"])
                order[column] = random.choice([order[column].upper(),
                                               order[column].lower(),
                                               f"  {order[column]} "])
            elif problem == "bad_quantity":
                order["quantity"] = random.choice([0, -1, -2])
            elif problem == "duplicate":
                messy.append(dict(order))  # the same order exported twice
        messy.append(order)
    return messy


def to_csv_bytes(orders):
    """Write the orders as CSV text into memory and return it as bytes."""
    buffer = io.StringIO()
    writer = csv.DictWriter(buffer, fieldnames=COLUMNS)
    writer.writeheader()
    writer.writerows(orders)
    return buffer.getvalue().encode("utf-8")


# ---------------------------------------------------------------------------
# Uploading to MinIO
# ---------------------------------------------------------------------------

def minio_client():
    """Connect to MinIO with the login from .env."""
    return Minio(
        os.getenv("MINIO_ENDPOINT", "localhost:9000"),
        access_key=os.environ["MINIO_ROOT_USER"],
        secret_key=os.environ["MINIO_ROOT_PASSWORD"],
        secure=False,  # plain HTTP: fine on a local machine, not in production
    )


def upload(data, object_name):
    """Upload the CSV bytes to the bucket, creating the bucket if needed."""
    client = minio_client()
    if not client.bucket_exists(BUCKET):
        client.make_bucket(BUCKET)
        print(f"Created bucket '{BUCKET}'")
    client.put_object(BUCKET, object_name, io.BytesIO(data), length=len(data),
                      content_type="text/csv")


# ---------------------------------------------------------------------------

def main():
    parser = argparse.ArgumentParser(description="Generate synthetic sales orders.")
    parser.add_argument("--rows", type=int, default=200, help="number of orders (default 200)")
    parser.add_argument("--days", type=int, default=30,
                        help="spread order dates over the last N days (default 30)")
    parser.add_argument("--dirty-rate", type=float, default=0.08,
                        help="share of orders made messy, 0 to 1 (default 0.08)")
    parser.add_argument("--seed", type=int, help="random seed, for the same data every time")
    parser.add_argument("--local-only", action="store_true",
                        help="save the file in data_generator/output/ instead of uploading")
    args = parser.parse_args()

    if args.seed is not None:
        random.seed(args.seed)

    # A random code per file. Unlike the time alone, it stays unique even when
    # two files are made in the same second (uuid4 also ignores --seed).
    batch_id = uuid.uuid4().hex[:8]
    orders = add_mess(make_orders(args.rows, args.days, batch_id), args.dirty_rate)
    data = to_csv_bytes(orders)
    file_name = f"sales_{datetime.now(timezone.utc):%Y%m%d_%H%M%S}_{batch_id}.csv"

    if args.local_only:
        OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
        (OUTPUT_DIR / file_name).write_bytes(data)
        print(f"Saved {len(orders)} rows to data_generator/output/{file_name}")
    else:
        load_dotenv(PROJECT_ROOT / ".env")
        upload(data, INCOMING_PREFIX + file_name)
        print(f"Uploaded {len(orders)} rows to {BUCKET}/{INCOMING_PREFIX}{file_name}")


if __name__ == "__main__":
    main()
