"""Gold: business-level aggregates, fully recomputed from silver on every run."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.config import LakePaths
from lakehouse.storage import TableStore


def _is(event_type: str):
    return F.col("event_type") == event_type


def daily_kpis(events: DataFrame) -> DataFrame:
    purchase_sessions = F.countDistinct(F.when(_is("purchase"), F.col("session_id")))
    orders = F.countDistinct(F.when(_is("purchase"), F.col("order_id")))
    revenue = F.coalesce(F.sum("revenue"), F.lit(0)).cast("decimal(16,2)")
    return (
        events.groupBy("event_date")
        .agg(
            F.countDistinct("session_id").alias("sessions"),
            F.count(F.when(_is("page_view"), 1)).alias("page_views"),
            F.count(F.when(_is("add_to_cart"), 1)).alias("add_to_carts"),
            F.count(F.when(_is("checkout"), 1)).alias("checkouts"),
            orders.alias("orders"),
            F.coalesce(F.sum(F.when(_is("purchase"), F.col("quantity"))), F.lit(0)).alias("units"),
            revenue.alias("revenue"),
            purchase_sessions.alias("purchase_sessions"),
        )
        .withColumn(
            "aov",
            F.when(F.col("orders") > 0, (F.col("revenue") / F.col("orders")).cast("decimal(12,2)")),
        )
        .withColumn("conversion_rate", F.round(F.col("purchase_sessions") / F.col("sessions"), 4))
        .drop("purchase_sessions")
        .orderBy("event_date")
    )


def product_performance(events: DataFrame) -> DataFrame:
    return (
        events.groupBy("product_id", "category")
        .agg(
            F.count(F.when(_is("page_view"), 1)).alias("views"),
            F.count(F.when(_is("add_to_cart"), 1)).alias("add_to_carts"),
            F.count(F.when(_is("purchase"), 1)).alias("purchases"),
            F.coalesce(F.sum(F.when(_is("purchase"), F.col("quantity"))), F.lit(0)).alias("units"),
            F.coalesce(F.sum("revenue"), F.lit(0)).cast("decimal(16,2)").alias("revenue"),
        )
        .withColumn(
            "view_to_purchase_rate",
            F.when(F.col("views") > 0, F.round(F.col("purchases") / F.col("views"), 4)),
        )
        .orderBy(F.col("revenue").desc(), "product_id")
    )


def revenue_by_segment(events: DataFrame, dim_customer: DataFrame) -> DataFrame:
    """Point-in-time join: each purchase is attributed to the customer version valid at event_ts."""
    p = events.where(_is("purchase")).alias("e")
    d = dim_customer.alias("d")
    cond = (
        (F.col("e.customer_id") == F.col("d.customer_id"))
        & (F.col("e.event_ts") >= F.col("d.valid_from"))
        & (F.col("d.valid_to").isNull() | (F.col("e.event_ts") < F.col("d.valid_to")))
    )
    return (
        p.join(d, cond, "left")
        .groupBy(
            F.coalesce("d.segment", F.lit("unknown")).alias("segment"),
            F.coalesce("d.state", F.lit("??")).alias("state"),
        )
        .agg(
            F.countDistinct("e.order_id").alias("orders"),
            F.countDistinct("e.customer_id").alias("customers"),
            F.sum("e.revenue").cast("decimal(16,2)").alias("revenue"),
        )
        .orderBy(F.col("revenue").desc())
    )


def dq_summary(quarantine: DataFrame) -> DataFrame:
    return (
        quarantine.select("_batch_id", "entity", F.explode("failed_rules").alias("rule"))
        .groupBy("_batch_id", "entity", "rule")
        .count()
        .withColumnRenamed("count", "rows")
        .orderBy("_batch_id", "entity", F.col("rows").desc(), "rule")
    )


def build(store: TableStore, paths: LakePaths) -> dict[str, int]:
    events = store.read(paths.silver_events)
    dim = store.read(paths.silver_dim_customer)
    tables = {
        "daily_kpis": daily_kpis(events),
        "product_performance": product_performance(events),
        "revenue_by_segment": revenue_by_segment(events, dim),
        "dq_summary": dq_summary(store.read(paths.silver_quarantine)),
    }
    counts = {}
    for name, df in tables.items():
        store.overwrite(df, paths.gold(name))
        counts[f"gold_{name}"] = store.read(paths.gold(name)).count()
    return counts
