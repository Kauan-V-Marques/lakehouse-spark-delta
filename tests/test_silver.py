import json
from datetime import datetime

from pyspark.sql import functions as F

from lakehouse import silver
from lakehouse.schemas import BRONZE_SCHEMA

T0 = datetime(2026, 11, 2, 12, 0, 0)


def _bronze(spark, payloads, batch=1, ingested=T0):
    rows = [(json.dumps(p), "f.jsonl", batch, ingested) for p in payloads]
    return spark.createDataFrame(rows, BRONZE_SCHEMA)


def _event(event_id, **kw):
    base = {
        "event_id": event_id,
        "event_type": "page_view",
        "event_ts": "2026-11-02T10:00:00",
        "session_id": "s1",
        "customer_id": "C00001",
        "product_id": "P001",
        "category": "books",
        "unit_price": 10.0,
        "quantity": None,
        "order_id": None,
        "currency": "BRL",
        "device": "mobile",
    }
    return {**base, **kw}


def _customer(cid, city="Sorocaba", segment="new", updated="2026-11-02T00:00:00"):
    return {
        "customer_id": cid,
        "full_name": "Ana Lima",
        "email": f"{cid.lower()}@example.com",
        "city": city,
        "state": "SP",
        "segment": segment,
        "updated_at": updated,
    }


def test_parse_json_keeps_corrupt_lines(spark):
    df = spark.createDataFrame([("{oops", "f", 1, T0)], BRONZE_SCHEMA)
    parsed = silver.parse_json(df, silver.EVENT_JSON_SCHEMA)
    row = parsed.first()
    assert row[silver.CORRUPT] == "{oops"
    assert row["event_id"] is None


def test_prepare_events_dedups_and_computes_revenue(spark):
    payloads = [
        _event("e1"),
        _event("e1"),
        _event("e2", event_type="purchase", quantity=3, unit_price=19.9, order_id="O1"),
    ]
    clean, rejected, dups = silver.prepare_events(_bronze(spark, payloads))
    assert dups == 1
    assert rejected.count() == 0
    rows = {r.event_id: r for r in clean.collect()}
    assert set(rows) == {"e1", "e2"}
    assert float(rows["e2"].revenue) == 59.7
    assert rows["e1"].revenue is None
    assert str(rows["e2"].event_date) == "2026-11-02"


def test_merge_events_is_idempotent_and_ignores_replays(spark, store, paths):
    clean, _, _ = silver.prepare_events(_bronze(spark, [_event("e1"), _event("e2")]))
    assert silver.merge_events(store, paths, clean).inserted == 2
    assert silver.merge_events(store, paths, clean).inserted == 0  # same batch re-run
    replay, _, _ = silver.prepare_events(_bronze(spark, [_event("e2"), _event("e3")], batch=2))
    assert silver.merge_events(store, paths, replay).inserted == 1
    ids = [r.event_id for r in store.read(paths.silver_events).collect()]
    assert sorted(ids) == ["e1", "e2", "e3"]


def _apply_customers(spark, store, paths, payloads, batch):
    updates, rejected = silver.prepare_customers(_bronze(spark, payloads, batch=batch))
    assert rejected.count() == 0
    return silver.merge_customers(store, paths, updates)


def test_scd2_first_load_opens_one_current_version_per_customer(spark, store, paths):
    res = _apply_customers(spark, store, paths, [_customer("C00001"), _customer("C00002")], 1)
    assert (res.inserted, res.updated) == (2, 0)
    dim = store.read(paths.silver_dim_customer).collect()
    assert all(r.is_current and r.valid_to is None for r in dim)
    assert all(r.valid_from == datetime(1900, 1, 1) for r in dim)


def test_scd2_change_closes_old_version_and_inserts_new(spark, store, paths):
    _apply_customers(spark, store, paths, [_customer("C00001"), _customer("C00002")], 1)
    res = _apply_customers(
        spark,
        store,
        paths,
        [
            _customer("C00001", city="Campinas", updated="2026-11-03T06:00:00"),  # changed
            _customer("C00002", updated="2026-11-03T06:00:00"),  # same attributes
            _customer("C00003", updated="2026-11-03T06:00:00"),  # new
        ],
        2,
    )
    assert (res.inserted, res.updated) == (2, 1)

    dim = store.read(paths.silver_dim_customer)
    c1 = dim.where("customer_id = 'C00001'").orderBy("valid_from").collect()
    assert [r.city for r in c1] == ["Sorocaba", "Campinas"]
    assert [r.is_current for r in c1] == [False, True]
    assert c1[0].valid_to == c1[1].valid_from == datetime(2026, 11, 3, 6, 0, 0)
    assert dim.where("customer_id = 'C00002'").count() == 1
    assert (
        dim.groupBy("customer_id")
        .agg(F.sum(F.col("is_current").cast("int")).alias("n"))
        .where("n != 1")
        .count()
        == 0
    )
    assert dim.select("customer_sk").distinct().count() == dim.count()


def test_scd2_rerun_and_out_of_order_updates_are_noops(spark, store, paths):
    _apply_customers(spark, store, paths, [_customer("C00001")], 1)
    change = [_customer("C00001", segment="vip", updated="2026-11-03T06:00:00")]
    _apply_customers(spark, store, paths, change, 2)
    again = _apply_customers(spark, store, paths, change, 2)
    assert (again.inserted, again.updated) == (0, 0)
    stale = [_customer("C00001", segment="regular", updated="2026-11-01T00:00:00")]
    assert _apply_customers(spark, store, paths, stale, 3).inserted == 0
    assert store.read(paths.silver_dim_customer).count() == 2


def test_stage_scd2_shape(spark, store, paths):
    _apply_customers(spark, store, paths, [_customer("C00001")], 1)
    updates, _ = silver.prepare_customers(
        _bronze(
            spark,
            [
                _customer("C00001", city="Recife", updated="2026-11-03T00:00:00"),
                _customer("C00009", updated="2026-11-03T00:00:00"),
            ],
            batch=2,
        )
    )
    staged = silver.stage_scd2(updates, store.read(paths.silver_dim_customer))
    keys = sorted(((r.customer_id, r.merge_key) for r in staged.collect()), key=str)
    assert keys == [("C00001", "C00001"), ("C00001", None), ("C00009", "C00009")]
