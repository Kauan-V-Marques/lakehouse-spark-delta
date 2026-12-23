import json
from datetime import datetime

from pyspark.sql import functions as F

from lakehouse import quality
from lakehouse.schemas import BRONZE_SCHEMA, EVENT_JSON_SCHEMA
from lakehouse.silver import is_malformed, parse_json

GOOD = {
    "event_id": "e1",
    "event_type": "purchase",
    "event_ts": "2026-11-02T10:00:00+00:00",
    "session_id": "s1",
    "customer_id": "C00001",
    "product_id": "P001",
    "category": "books",
    "unit_price": 10.5,
    "quantity": 2,
    "order_id": "O1",
    "currency": "BRL",
    "device": "mobile",
}


def _bronze(spark, payloads):
    now = datetime(2026, 11, 3, 12, 0, 0)
    rows = [(p if isinstance(p, str) else json.dumps(p), "f.jsonl", 1, now) for p in payloads]
    return spark.createDataFrame(rows, BRONZE_SCHEMA)


def _failed(spark, payloads):
    parsed = parse_json(_bronze(spark, payloads), EVENT_JSON_SCHEMA)
    _, rejected = quality.split_valid(parsed, quality.event_rules(), is_malformed())
    return {r["raw"]: sorted(r["failed_rules"]) for r in rejected.collect()}


def test_valid_event_passes_all_rules(spark):
    parsed = parse_json(_bronze(spark, [GOOD]), EVENT_JSON_SCHEMA)
    valid, rejected = quality.split_valid(parsed, quality.event_rules(), is_malformed())
    assert valid.count() == 1
    assert rejected.count() == 0


def test_each_violation_reports_its_rule(spark):
    cases = {
        "event_type_valid": dict(GOOD, event_id="a", event_type="clik"),
        "customer_id_not_null": dict(GOOD, event_id="b", customer_id=None),
        "unit_price_non_negative": dict(GOOD, event_id="c", unit_price=-1),
        "quantity_positive": dict(GOOD, event_id="d", quantity=0),
        "event_ts_in_range": dict(GOOD, event_id="e", event_ts="2099-01-01T00:00:00+00:00"),
        "order_id_on_purchase": dict(GOOD, event_id="f", order_id=None),
        "currency_is_brl": dict(GOOD, event_id="g", currency="USD"),
    }
    failed = _failed(spark, list(cases.values()))
    for rule, payload in cases.items():
        assert failed[json.dumps(payload)] == [rule]


def test_multiple_failures_are_all_listed(spark):
    bad = dict(GOOD, event_id=None, currency="USD")
    assert _failed(spark, [bad])[json.dumps(bad)] == ["currency_is_brl", "event_id_not_null"]


def test_malformed_json_short_circuits_other_rules(spark):
    broken = '{"event_id": "x", "event_ty'
    assert _failed(spark, [broken])[broken] == ["malformed_json"]


def test_quantity_not_required_for_page_view(spark):
    view = dict(GOOD, event_type="page_view", quantity=None, order_id=None)
    assert _failed(spark, [view]) == {}


def test_customer_rules(spark):
    df = spark.createDataFrame(
        [
            ("C00001", "a@example.com", "SP", "vip", datetime(2026, 1, 1)),
            ("X1", "not-an-email", "SAO", "gold", None),
        ],
        "customer_id string, email string, state string, segment string, updated_at timestamp",
    )
    valid, rejected = quality.split_valid(df, quality.customer_rules())
    assert [r.customer_id for r in valid.collect()] == ["C00001"]
    rules = rejected.select(F.sort_array("failed_rules").alias("r")).first()["r"]
    assert rules == [
        "customer_id_format",
        "email_valid",
        "segment_valid",
        "state_is_uf",
        "updated_at_not_null",
    ]
