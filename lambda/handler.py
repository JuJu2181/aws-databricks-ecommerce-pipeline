"""
Lambda handler for generating synthetic e-commerce transaction data.

This function is exposed via API Gateway as:
    GET /transactions?count=100

It uses the Faker library to produce realistic order records with
intentional edge cases (malformed dates, missing fields, duplicate
order IDs) so the downstream Databricks pipeline has realistic
data-quality challenges to handle.
"""

import json
import random
import uuid
from datetime import datetime, timedelta

from faker import Faker

fake = Faker()

# ---------------------------------------------------------------------------
# Product catalog — each product belongs to exactly one category
# ---------------------------------------------------------------------------
PRODUCT_CATALOG = {
    "Wireless Headphones": "Electronics",
    "Laptop Stand": "Accessories",
    "Mechanical Keyboard": "Electronics",
    "USB-C Hub": "Electronics",
    "Running Shoes": "Clothing",
    "Yoga Mat": "Fitness",
    "Backpack": "Accessories",
    "Desk Lamp": "Home",
    "Water Bottle": "Fitness",
    "Sunglasses": "Clothing",
    "Phone Case": "Accessories",
    "Monitor Arm": "Home",
    "Bluetooth Speaker": "Electronics",
    "Cotton T-Shirt": "Clothing",
    "Coffee Maker": "Home",
}

PRODUCTS = list(PRODUCT_CATALOG.keys())
REGIONS = ["US-East", "US-West", "EU-West", "EU-Central", "APAC"]
STATUSES = ["completed", "returned", "pending"]

# Malformed timestamp examples — intentionally invalid for edge-case testing
MALFORMED_TIMESTAMPS = [
    "not-a-date",
    "2026/13/45",
    "00-00-0000T00:00:00",
    "yesterday",
    "null",
    "",
    "2026-02-30T12:00:00",  # Feb 30 doesn't exist
]


def _random_timestamp(days_back: int = 30) -> str:
    """Return a valid ISO-8601 timestamp within the last `days_back` days."""
    offset = timedelta(
        days=random.randint(0, days_back),
        hours=random.randint(0, 23),
        minutes=random.randint(0, 59),
        seconds=random.randint(0, 59),
    )
    dt = datetime.utcnow() - offset
    return dt.strftime("%Y-%m-%dT%H:%M:%S")


def generate_transaction(existing_order_ids: list | None = None) -> dict:
    """
    Generate a single e-commerce transaction record.

    Edge-case injection rates (approximate):
        • 5 %  — malformed timestamp
        • 3 %  — missing quantity OR price field
        • 2 %  — duplicate order_id (reuses one from `existing_order_ids`)
    """
    product = random.choice(PRODUCTS)

    record = {
        "order_id": str(uuid.uuid4()),
        "customer_id": random.randint(1000, 9999),
        "customer_name": fake.name(),          # PII — will be masked in Silver layer
        "email": fake.email(),                 # PII — will be hashed in Silver layer
        "product": product,
        "category": PRODUCT_CATALOG[product],
        "quantity": random.randint(1, 10),
        "price": round(random.uniform(5.99, 999.99), 2),
        "region": random.choice(REGIONS),
        "timestamp": _random_timestamp(),
        "status": random.choice(STATUSES),
    }

    # --- Edge Case: ~5 % malformed timestamps --------------------------------
    if random.random() < 0.05:
        record["timestamp"] = random.choice(MALFORMED_TIMESTAMPS)

    # --- Edge Case: ~3 % missing fields (quantity or price) -------------------
    if random.random() < 0.03:
        field_to_drop = random.choice(["quantity", "price"])
        del record[field_to_drop]

    # --- Edge Case: ~2 % duplicate order_id -----------------------------------
    if existing_order_ids and random.random() < 0.02:
        record["order_id"] = random.choice(existing_order_ids)

    return record


def lambda_handler(event, context):
    """
    AWS Lambda entry point.

    Query Parameters
    ----------------
    count : int, optional
        Number of transaction records to generate (default 100, max 5000).

    Returns
    -------
    dict
        API Gateway-compatible response with JSON body containing the
        list of generated transactions.
    """
    # Parse the requested record count from query string
    params = event.get("queryStringParameters") or {}
    try:
        count = int(params.get("count", 100))
    except (ValueError, TypeError):
        count = 100

    # Cap at 5 000 to stay within Lambda's 30-second timeout
    count = max(1, min(count, 5000))

    # Generate transactions, tracking order_ids for duplicate injection
    transactions = []
    order_ids = []

    for _ in range(count):
        txn = generate_transaction(existing_order_ids=order_ids)
        transactions.append(txn)
        order_ids.append(txn["order_id"])

    return {
        "statusCode": 200,
        "headers": {
            "Content-Type": "application/json",
            "Access-Control-Allow-Origin": "*",          # CORS for testing
            "Access-Control-Allow-Methods": "GET,OPTIONS",
        },
        "body": json.dumps(
            {
                "record_count": len(transactions),
                "generated_at": datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%S"),
                "transactions": transactions,
            }
        ),
    }
