"""
E-Commerce Data Generator
=========================
Generates realistic e-commerce datasets with intentional quality issues
for Big Data processing pipeline testing and benchmarking.

Usage:
    python scripts/generate_data.py                 # default medium scale
    python scripts/generate_data.py --scale small    # 100K transactions
    python scripts/generate_data.py --scale large    # 2M transactions
    python scripts/generate_data.py --scale xlarge   # 5M transactions
"""

import sys
import os
import csv
import json
import uuid
import random
import argparse
import time
from pathlib import Path
from datetime import datetime, timedelta

# ---------------------------------------------------------------------------
# Path setup – allow running from repo root or from scripts/
# ---------------------------------------------------------------------------
PROJECT_ROOT = Path("D:/BigData")
sys.path.insert(0, str(PROJECT_ROOT))

from src.config import (
    RAW_DIR,
    SAMPLE_DIR,
    DATA_CONFIG,
    SCALE_CONFIGS,
)

# ---------------------------------------------------------------------------
# Third-party imports
# ---------------------------------------------------------------------------
from faker import Faker
import pandas as pd

fake = Faker()
Faker.seed(42)
random.seed(42)

# ---------------------------------------------------------------------------
# Constants
# ---------------------------------------------------------------------------
PAYMENT_METHODS = ["credit_card", "debit_card", "e_wallet", "bank_transfer", "cod"]
STATUSES = ["completed", "pending", "cancelled", "refunded"]
STATUS_WEIGHTS = [0.70, 0.10, 0.12, 0.08]

CATEGORIES_CLEAN = [
    "Electronics",
    "Fashion",
    "Home & Living",
    "Books",
    "Sports",
    "Beauty",
    "Food",
    "Toys",
]
# Intentional casing / spacing variants (~15 % of products get a messy category)
CATEGORIES_DIRTY = [
    "electronics",
    "FASHION",
    " Home & Living",
    "Home &  Living",
    "books ",
    "SPORTS",
    " Beauty ",
    "food",
    "TOYS",
    "Electronics ",
]

EVENT_TYPES = ["page_view", "add_to_cart", "purchase", "search", "wishlist"]
EVENT_TYPE_WEIGHTS = [0.40, 0.25, 0.15, 0.10, 0.10]
SOURCE_CHANNELS = ["organic", "paid_search", "social", "email", "direct", "referral"]
DEVICES = ["mobile", "desktop", "tablet"]
DEVICE_WEIGHTS = [0.55, 0.30, 0.15]

CHUNK_SIZE = 100_000  # rows per CSV write chunk


# ===========================================================================
# Helpers
# ===========================================================================

def _random_datetime_2024():
    """Return a random datetime in 2024."""
    start = datetime(2024, 1, 1)
    end = datetime(2024, 12, 31, 23, 59, 59)
    delta = end - start
    return start + timedelta(seconds=random.randint(0, int(delta.total_seconds())))


def _future_datetime():
    """Return a datetime in 2025‑2026 (intentional quality issue)."""
    start = datetime(2025, 3, 1)
    end = datetime(2026, 6, 30)
    delta = end - start
    return start + timedelta(seconds=random.randint(0, int(delta.total_seconds())))


def _sizeof_fmt(num_bytes):
    """Human-readable file size."""
    for unit in ("B", "KB", "MB", "GB"):
        if abs(num_bytes) < 1024:
            return f"{num_bytes:.1f} {unit}"
        num_bytes /= 1024
    return f"{num_bytes:.1f} TB"


# ===========================================================================
# 1. Transactions  (CSV, chunked writing)
# ===========================================================================

def generate_transactions(num_rows: int, num_users: int, num_products: int,
                          out_path: Path, sample_path: Path | None = None):
    """Generate transactions.csv with intentional quality issues."""
    print(f"\n{'='*60}")
    print(f"  Generating transactions  ({num_rows:,} rows)")
    print(f"{'='*60}")

    fieldnames = [
        "transaction_id", "user_id", "product_id", "quantity",
        "unit_price", "total_amount", "payment_method",
        "transaction_date", "status", "shipping_address",
    ]

    issues = {
        "duplicate_ids": 0,
        "invalid_product_ids": 0,
        "negative_quantity": 0,
        "zero_quantity": 0,
        "negative_price": 0,
        "wrong_total": 0,
        "future_dates": 0,
    }

    # Pre-generate a pool of UUIDs for duplicates (~1 %)
    duplicate_pool_size = max(1, int(num_rows * 0.01))
    duplicate_pool = [str(uuid.uuid4()) for _ in range(duplicate_pool_size)]

    sample_rows: list[dict] = []
    total_written = 0

    with open(out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()

        while total_written < num_rows:
            chunk_end = min(total_written + CHUNK_SIZE, num_rows)
            chunk: list[dict] = []

            for _ in range(chunk_end - total_written):
                # --- transaction_id (1 % duplicates) ---
                if random.random() < 0.01:
                    tid = random.choice(duplicate_pool)
                    issues["duplicate_ids"] += 1
                else:
                    tid = str(uuid.uuid4())

                # --- user_id ---
                uid = random.randint(1, num_users)

                # --- product_id (2 % invalid, i.e. > num_products) ---
                if random.random() < 0.02:
                    pid = random.randint(num_products + 1, num_products + 5000)
                    issues["invalid_product_ids"] += 1
                else:
                    pid = random.randint(1, num_products)

                # --- quantity ---
                r = random.random()
                if r < 0.005:
                    qty = -random.randint(1, 5)
                    issues["negative_quantity"] += 1
                elif r < 0.01:
                    qty = 0
                    issues["zero_quantity"] += 1
                else:
                    qty = random.randint(1, 10)

                # --- unit_price ---
                if random.random() < 0.003:
                    unit_price = -round(random.uniform(1, 500), 2)
                    issues["negative_price"] += 1
                else:
                    unit_price = round(random.uniform(0.99, 999.99), 2)

                # --- total_amount (1 % wrong calculation) ---
                correct_total = round(qty * unit_price, 2)
                if random.random() < 0.01:
                    total_amount = round(correct_total * random.uniform(0.5, 1.5), 2)
                    issues["wrong_total"] += 1
                else:
                    total_amount = correct_total

                # --- transaction_date (0.2 % future) ---
                if random.random() < 0.002:
                    txn_date = _future_datetime().strftime("%Y-%m-%d %H:%M:%S")
                    issues["future_dates"] += 1
                else:
                    txn_date = _random_datetime_2024().strftime("%Y-%m-%d %H:%M:%S")

                row = {
                    "transaction_id": tid,
                    "user_id": uid,
                    "product_id": pid,
                    "quantity": qty,
                    "unit_price": unit_price,
                    "total_amount": total_amount,
                    "payment_method": random.choice(PAYMENT_METHODS),
                    "transaction_date": txn_date,
                    "status": random.choices(STATUSES, weights=STATUS_WEIGHTS, k=1)[0],
                    "shipping_address": fake.city(),
                }
                chunk.append(row)

            writer.writerows(chunk)
            total_written = chunk_end
            print(f"  ... wrote {total_written:,} / {num_rows:,} rows")

            # Collect sample from first chunk
            if sample_rows is not None and len(sample_rows) < 1000:
                needed = 1000 - len(sample_rows)
                sample_rows.extend(chunk[:needed])

    # Write sample file
    if sample_path:
        sample_rows = sample_rows[:1000]
        with open(sample_path, "w", newline="", encoding="utf-8") as sf:
            w = csv.DictWriter(sf, fieldnames=fieldnames)
            w.writeheader()
            w.writerows(sample_rows)
        print(f"  ✓ Sample written: {sample_path}  ({len(sample_rows):,} rows)")

    file_size = out_path.stat().st_size
    print(f"  ✓ Transactions saved: {out_path}  ({_sizeof_fmt(file_size)})")
    return {"rows": num_rows, "file_size": file_size, "issues": issues}


# ===========================================================================
# 2. Products  (JSON Lines)
# ===========================================================================

def generate_products(num_products: int, out_path: Path):
    """Generate products.json (JSON Lines) with quality issues."""
    print(f"\n{'='*60}")
    print(f"  Generating products  ({num_products:,} items)")
    print(f"{'='*60}")

    issues = {"null_brand": 0, "null_weight": 0, "dirty_category": 0}

    with open(out_path, "w", encoding="utf-8") as f:
        for pid in range(1, num_products + 1):
            # Category – ~15 % get dirty variant
            if random.random() < 0.15:
                category = random.choice(CATEGORIES_DIRTY)
                issues["dirty_category"] += 1
            else:
                category = random.choice(CATEGORIES_CLEAN)

            # Brand – ~5 % null
            if random.random() < 0.05:
                brand = None
                issues["null_brand"] += 1
            else:
                brand = fake.company()

            # Weight – ~3 % null
            if random.random() < 0.03:
                weight = None
                issues["null_weight"] += 1
            else:
                weight = round(random.uniform(0.05, 25.0), 2)

            product = {
                "product_id": pid,
                "product_name": fake.catch_phrase(),
                "category": category,
                "brand": brand,
                "price": round(random.uniform(0.99, 1999.99), 2),
                "weight_kg": weight,
                "rating": round(random.uniform(1.0, 5.0), 1),
                "stock_quantity": random.randint(0, 5000),
                "created_date": fake.date_between(
                    start_date="-3y", end_date="today"
                ).isoformat(),
            }
            f.write(json.dumps(product) + "\n")

            if pid % 2000 == 0:
                print(f"  ... {pid:,} / {num_products:,}")

    file_size = out_path.stat().st_size
    print(f"  ✓ Products saved: {out_path}  ({_sizeof_fmt(file_size)})")
    return {"rows": num_products, "file_size": file_size, "issues": issues}


# ===========================================================================
# 3. User Events  (CSV)
# ===========================================================================

def generate_user_events(num_events: int, num_users: int, num_products: int,
                         out_path: Path):
    """Generate user_events.csv."""
    print(f"\n{'='*60}")
    print(f"  Generating user events  ({num_events:,} rows)")
    print(f"{'='*60}")

    fieldnames = [
        "event_id", "user_id", "event_type", "product_id",
        "source_channel", "device", "event_timestamp", "session_id",
    ]

    total_written = 0

    with open(out_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()

        while total_written < num_events:
            chunk_end = min(total_written + CHUNK_SIZE, num_events)
            chunk: list[dict] = []

            for _ in range(chunk_end - total_written):
                row = {
                    "event_id": str(uuid.uuid4()),
                    "user_id": random.randint(1, num_users),
                    "event_type": random.choices(
                        EVENT_TYPES, weights=EVENT_TYPE_WEIGHTS, k=1
                    )[0],
                    "product_id": random.randint(1, num_products),
                    "source_channel": random.choice(SOURCE_CHANNELS),
                    "device": random.choices(
                        DEVICES, weights=DEVICE_WEIGHTS, k=1
                    )[0],
                    "event_timestamp": _random_datetime_2024().strftime(
                        "%Y-%m-%d %H:%M:%S"
                    ),
                    "session_id": str(uuid.uuid4()),
                }
                chunk.append(row)

            writer.writerows(chunk)
            total_written = chunk_end
            print(f"  ... wrote {total_written:,} / {num_events:,} rows")

    file_size = out_path.stat().st_size
    print(f"  ✓ User events saved: {out_path}  ({_sizeof_fmt(file_size)})")
    return {"rows": num_events, "file_size": file_size, "issues": {}}


# ===========================================================================
# 4. Reviews  (Parquet via pandas)
# ===========================================================================

def generate_reviews(num_reviews: int, num_users: int, num_products: int,
                     out_path: Path):
    """Generate reviews.parquet."""
    print(f"\n{'='*60}")
    print(f"  Generating reviews  ({num_reviews:,} rows)")
    print(f"{'='*60}")

    review_texts = [
        "Great product, highly recommend!",
        "Not worth the price.",
        "Average quality, nothing special.",
        "Exceeded my expectations!",
        "Terrible experience, do not buy.",
        "Good value for money.",
        "Fast shipping, product as described.",
        "Poor packaging, item arrived damaged.",
        "Love it! Will buy again.",
        "Decent product but slow delivery.",
        "Five stars, absolutely perfect!",
        "Meh, could be better.",
        "Waste of money.",
        "Surprisingly good quality!",
        "Works as expected, no complaints.",
        "The best purchase I've made this year.",
        "Returned it immediately.",
        "Solid build quality.",
        "Not as described, very disappointing.",
        "Would recommend to friends and family.",
    ]

    data = {
        "review_id": [str(uuid.uuid4()) for _ in range(num_reviews)],
        "user_id": [random.randint(1, num_users) for _ in range(num_reviews)],
        "product_id": [random.randint(1, num_products) for _ in range(num_reviews)],
        "rating": [random.randint(1, 5) for _ in range(num_reviews)],
        "review_text": [random.choice(review_texts) for _ in range(num_reviews)],
        "review_date": [
            fake.date_between(start_date="-1y", end_date="today").isoformat()
            for _ in range(num_reviews)
        ],
        "helpful_votes": [random.randint(0, 150) for _ in range(num_reviews)],
    }

    print("  ... building DataFrame")
    df = pd.DataFrame(data)

    print("  ... writing parquet")
    df.to_parquet(out_path, index=False, engine="pyarrow")

    file_size = out_path.stat().st_size
    print(f"  ✓ Reviews saved: {out_path}  ({_sizeof_fmt(file_size)})")
    return {"rows": num_reviews, "file_size": file_size, "issues": {}}


# ===========================================================================
# Main
# ===========================================================================

def main():
    parser = argparse.ArgumentParser(
        description="Generate e-commerce datasets for Big Data processing."
    )
    parser.add_argument(
        "--scale",
        choices=["small", "medium", "large", "xlarge"],
        default="medium",
        help="Data scale preset (default: medium)",
    )
    args = parser.parse_args()

    # Merge scale overrides into base config
    cfg = {**DATA_CONFIG}
    if args.scale in SCALE_CONFIGS:
        cfg.update(SCALE_CONFIGS[args.scale])

    num_transactions = cfg["num_transactions"]
    num_products = cfg["num_products"]
    num_users = cfg["num_users"]
    num_reviews = cfg["num_reviews"]
    num_events = cfg["num_events"]

    print("╔══════════════════════════════════════════════════════════╗")
    print("║        E-Commerce Data Generator                       ║")
    print("╠══════════════════════════════════════════════════════════╣")
    print(f"║  Scale       : {args.scale:<41} ║")
    print(f"║  Transactions: {num_transactions:<41,} ║")
    print(f"║  Products    : {num_products:<41,} ║")
    print(f"║  Users       : {num_users:<41,} ║")
    print(f"║  Reviews     : {num_reviews:<41,} ║")
    print(f"║  Events      : {num_events:<41,} ║")
    print(f"║  Output      : {str(RAW_DIR):<41} ║")
    print("╚══════════════════════════════════════════════════════════╝")

    start = time.time()

    # 1. Transactions
    txn_stats = generate_transactions(
        num_rows=num_transactions,
        num_users=num_users,
        num_products=num_products,
        out_path=RAW_DIR / "transactions.csv",
        sample_path=SAMPLE_DIR / "transactions_sample.csv",
    )

    # 2. Products
    prod_stats = generate_products(
        num_products=num_products,
        out_path=RAW_DIR / "products.json",
    )

    # 3. User events
    evt_stats = generate_user_events(
        num_events=num_events,
        num_users=num_users,
        num_products=num_products,
        out_path=RAW_DIR / "user_events.csv",
    )

    # 4. Reviews
    rev_stats = generate_reviews(
        num_reviews=num_reviews,
        num_users=num_users,
        num_products=num_products,
        out_path=RAW_DIR / "reviews.parquet",
    )

    elapsed = time.time() - start

    # -----------------------------------------------------------------------
    # Summary
    # -----------------------------------------------------------------------
    all_issues: dict[str, int] = {}
    for stats in (txn_stats, prod_stats, evt_stats, rev_stats):
        for k, v in stats.get("issues", {}).items():
            all_issues[k] = all_issues.get(k, 0) + v

    total_rows = sum(s["rows"] for s in (txn_stats, prod_stats, evt_stats, rev_stats))
    total_size = sum(s["file_size"] for s in (txn_stats, prod_stats, evt_stats, rev_stats))

    print(f"\n{'='*60}")
    print("  GENERATION COMPLETE")
    print(f"{'='*60}")
    print(f"  Total rows generated : {total_rows:,}")
    print(f"  Total file size      : {_sizeof_fmt(total_size)}")
    print(f"  Time elapsed         : {elapsed:.1f}s")
    print()
    print("  Intentional quality issues injected:")
    for issue, count in sorted(all_issues.items()):
        print(f"    • {issue:<25} {count:>8,}")
    print()
    print("  Files:")
    print(f"    {RAW_DIR / 'transactions.csv'}")
    print(f"    {RAW_DIR / 'products.json'}")
    print(f"    {RAW_DIR / 'user_events.csv'}")
    print(f"    {RAW_DIR / 'reviews.parquet'}")
    print(f"    {SAMPLE_DIR / 'transactions_sample.csv'}")
    print(f"{'='*60}\n")


if __name__ == "__main__":
    main()
