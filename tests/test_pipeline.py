"""End-to-end: generator -> bronze -> silver -> gold on whatever backend is available."""

from pyspark.sql import functions as F

from lakehouse.config import LakePaths
from lakehouse.pipeline import run, run_batch


def test_end_to_end_invariants(spark, store, tmp_path):
    data = tmp_path / "lake"
    results = run(data, batches=2, sessions=60, spark=spark, store=store)
    b1, b2, gold_counts = results
    paths = LakePaths(data)

    events = store.read(paths.silver_events)
    dim = store.read(paths.silver_dim_customer)
    quarantine = store.read(paths.silver_quarantine)

    # every landed line ends up in exactly one place
    for b in (b1, b2):
        assert b["bronze_events"] == b["landed_lines"]
    assert events.count() == b1["events_inserted"] + b2["events_inserted"]
    assert events.select("event_id").distinct().count() == events.count()

    # rejected rows are quarantined with a reason, never silently dropped
    assert quarantine.where(F.size("failed_rules") == 0).count() == 0
    assert quarantine.where(F.array_contains("failed_rules", "malformed_json")).count() == 6

    # SCD2: batch 2 changed 20 customers and added 10
    assert b2["customer_versions_closed"] == 20
    assert b2["customer_versions_inserted"] == 30
    assert dim.where("is_current").count() == 210
    assert dim.count() == 230

    # gold reconciles with silver
    silver_revenue = events.agg(F.sum("revenue")).first()[0]
    gold_revenue = store.read(paths.gold("daily_kpis")).agg(F.sum("revenue")).first()[0]
    assert gold_revenue == silver_revenue
    seg_revenue = store.read(paths.gold("revenue_by_segment")).agg(F.sum("revenue")).first()[0]
    assert seg_revenue == silver_revenue
    assert 0 < gold_counts["gold_product_performance"] <= 30  # catalog has 30 products


def test_rerunning_a_batch_changes_nothing(spark, store, tmp_path):
    data = tmp_path / "lake"
    run(data, batches=2, sessions=40, spark=spark, store=store)
    paths = LakePaths(data)
    before = {
        "events": store.read(paths.silver_events).count(),
        "dim": store.read(paths.silver_dim_customer).count(),
        "quarantine": store.read(paths.silver_quarantine).count(),
        "bronze": store.read(paths.bronze_events).count(),
    }
    again = run_batch(spark, store, paths, 2)
    assert again["events_inserted"] == 0
    assert again["customer_versions_inserted"] == 0
    assert again["customer_versions_closed"] == 0
    after = {
        "events": store.read(paths.silver_events).count(),
        "dim": store.read(paths.silver_dim_customer).count(),
        "quarantine": store.read(paths.silver_quarantine).count(),
        "bronze": store.read(paths.bronze_events).count(),
    }
    assert after == before
