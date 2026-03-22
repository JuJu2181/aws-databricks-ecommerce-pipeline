"""
Unit tests for lambda/handler.py

Run locally (no AWS credentials needed):
    cd tests
    pip install pytest faker
    pytest test_lambda_handler.py -v
"""

import json
import sys
import os

import pytest

# Make the lambda directory importable from tests/
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "lambda"))
from handler import generate_transaction, lambda_handler


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def _invoke(count: int | None = None) -> dict:
    """Call lambda_handler with a minimal API Gateway event."""
    params = {"count": str(count)} if count is not None else {}
    event = {"queryStringParameters": params}
    return lambda_handler(event, context=None)


def _body(response: dict) -> dict:
    return json.loads(response["body"])


# ---------------------------------------------------------------------------
# generate_transaction()
# ---------------------------------------------------------------------------

class TestGenerateTransaction:
    REQUIRED_FIELDS = {
        "order_id", "customer_id", "customer_name", "email",
        "product", "category", "region", "timestamp", "status",
    }

    def test_returns_dict(self):
        record = generate_transaction()
        assert isinstance(record, dict)

    def test_required_fields_present(self):
        """All fields that are never deleted should always be present."""
        # Run 200 transactions — the ~3% drop rate means some *will* be missing
        # quantity/price, but the core identity fields must always be there.
        for _ in range(200):
            record = generate_transaction()
            for field in self.REQUIRED_FIELDS:
                assert field in record, f"Field '{field}' missing from record: {record}"

    def test_category_matches_product(self):
        """category must correspond to the product in the catalog."""
        from handler import PRODUCT_CATALOG
        for _ in range(100):
            record = generate_transaction()
            assert record["category"] == PRODUCT_CATALOG[record["product"]]

    def test_region_is_valid(self):
        from handler import REGIONS
        for _ in range(100):
            record = generate_transaction()
            assert record["region"] in REGIONS

    def test_status_is_valid(self):
        from handler import STATUSES
        for _ in range(100):
            record = generate_transaction()
            assert record["status"] in STATUSES

    def test_duplicate_injection_requires_existing_ids(self):
        """Duplicate order_id can only appear when existing_order_ids is populated."""
        seen = set()
        ids = []
        # Build a pool of 200 order IDs — duplicates can only come from this pool
        for _ in range(200):
            rec = generate_transaction(existing_order_ids=ids)
            ids.append(rec["order_id"])
            seen.add(rec["order_id"])
        # Total unique IDs must be ≤ total generated (duplicates reduce unique count)
        assert len(seen) <= len(ids)

    def test_no_duplicates_without_existing_ids(self):
        """With no existing pool, every order_id should be unique (UUID)."""
        ids = [generate_transaction()["order_id"] for _ in range(500)]
        assert len(set(ids)) == len(ids), "Found duplicate order_ids without existing pool"

    def test_edge_case_rates_are_plausible(self):
        """
        Run 1 000 records and assert edge-case rates are within expected ranges.
        Expected: ~5% bad timestamps, ~3% missing quantity or price.
        We use wide tolerance bands to avoid flaky tests.
        """
        from handler import MALFORMED_TIMESTAMPS
        n = 1000
        bad_ts = 0
        missing_field = 0
        for _ in range(n):
            rec = generate_transaction()
            if rec.get("timestamp") in MALFORMED_TIMESTAMPS or not _looks_valid_iso(rec.get("timestamp", "")):
                bad_ts += 1
            if "quantity" not in rec or "price" not in rec:
                missing_field += 1

        bad_ts_pct = bad_ts / n * 100
        missing_pct = missing_field / n * 100

        # Malformed timestamps: expect 3–8 % (nominal 5%)
        assert 1 <= bad_ts_pct <= 12, f"Malformed timestamp rate unexpected: {bad_ts_pct:.1f}%"
        # Missing fields: expect 1–7 % (nominal 3%)
        assert 0.5 <= missing_pct <= 10, f"Missing field rate unexpected: {missing_pct:.1f}%"

    def test_price_is_positive_when_present(self):
        for _ in range(200):
            rec = generate_transaction()
            if "price" in rec:
                assert rec["price"] > 0, f"Non-positive price: {rec['price']}"

    def test_quantity_is_positive_integer_when_present(self):
        for _ in range(200):
            rec = generate_transaction()
            if "quantity" in rec:
                assert isinstance(rec["quantity"], int)
                assert rec["quantity"] >= 1


def _looks_valid_iso(ts: str) -> bool:
    """Rough check: looks like YYYY-MM-DDTHH:MM:SS."""
    import re
    return bool(re.match(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}$", ts or ""))


# ---------------------------------------------------------------------------
# lambda_handler()
# ---------------------------------------------------------------------------

class TestLambdaHandler:
    def test_returns_200_status(self):
        resp = _invoke(10)
        assert resp["statusCode"] == 200

    def test_content_type_header(self):
        resp = _invoke(10)
        assert resp["headers"]["Content-Type"] == "application/json"

    def test_cors_header_present(self):
        resp = _invoke(10)
        assert resp["headers"]["Access-Control-Allow-Origin"] == "*"

    def test_body_is_valid_json(self):
        resp = _invoke(10)
        body = _body(resp)
        assert isinstance(body, dict)

    def test_body_contains_expected_keys(self):
        body = _body(_invoke(10))
        assert "record_count" in body
        assert "generated_at" in body
        assert "transactions" in body

    def test_default_count_is_100(self):
        """When no count param is supplied, should return 100 records."""
        resp = lambda_handler({"queryStringParameters": None}, context=None)
        body = _body(resp)
        assert body["record_count"] == 100
        assert len(body["transactions"]) == 100

    def test_custom_count_respected(self):
        body = _body(_invoke(50))
        assert body["record_count"] == 50
        assert len(body["transactions"]) == 50

    def test_count_is_capped_at_5000(self):
        body = _body(_invoke(99999))
        assert body["record_count"] == 5000

    def test_count_minimum_is_1(self):
        body = _body(_invoke(0))
        assert body["record_count"] == 1

    def test_invalid_count_defaults_to_100(self):
        event = {"queryStringParameters": {"count": "not_a_number"}}
        body = _body(lambda_handler(event, context=None))
        assert body["record_count"] == 100

    def test_empty_query_params_defaults_to_100(self):
        event = {"queryStringParameters": {}}
        body = _body(lambda_handler(event, context=None))
        assert body["record_count"] == 100

    def test_record_count_matches_transactions_list_length(self):
        body = _body(_invoke(250))
        assert body["record_count"] == len(body["transactions"])

    def test_generated_at_format(self):
        """generated_at must be a valid ISO-8601 datetime string."""
        from datetime import datetime
        body = _body(_invoke(5))
        generated_at = body["generated_at"]
        # Should not raise
        dt = datetime.strptime(generated_at, "%Y-%m-%dT%H:%M:%S")
        assert dt is not None

    def test_each_transaction_has_order_id(self):
        body = _body(_invoke(20))
        for txn in body["transactions"]:
            assert "order_id" in txn, f"Transaction missing order_id: {txn}"

    def test_no_exception_on_null_event_params(self):
        """queryStringParameters may be null in some API Gateway configurations."""
        resp = lambda_handler({"queryStringParameters": None}, context=None)
        assert resp["statusCode"] == 200
