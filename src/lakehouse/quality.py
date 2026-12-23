"""Row-level data quality rules with a quarantine split.

A rule is ``(name, condition)`` where ``condition`` is a boolean Column that must be TRUE for a
valid row (NULL counts as a failure). Failing rows are not dropped silently: they go to the
quarantine table with the raw payload and the list of rules they failed.
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

Rule = tuple[str, Column]

VALID_EVENT_TYPES = ("page_view", "add_to_cart", "checkout", "purchase")
QTY_EVENTS = ("add_to_cart", "checkout", "purchase")
MIN_TS = "2020-01-01 00:00:00"


def event_rules() -> list[Rule]:
    c = F.col
    return [
        ("event_id_not_null", c("event_id").isNotNull()),
        ("event_type_valid", c("event_type").isin(*VALID_EVENT_TYPES)),
        ("event_ts_not_null", c("event_ts").isNotNull()),
        (
            "event_ts_in_range",
            (c("event_ts") >= F.lit(MIN_TS).cast("timestamp"))
            & (c("event_ts") <= c("_ingested_at") + F.expr("INTERVAL 1 DAY")),
        ),
        ("customer_id_not_null", c("customer_id").isNotNull()),
        ("session_id_not_null", c("session_id").isNotNull()),
        ("product_id_not_null", c("product_id").isNotNull()),
        ("unit_price_non_negative", c("unit_price") >= 0),
        ("quantity_positive", ~c("event_type").isin(*QTY_EVENTS) | (c("quantity") > 0)),
        ("order_id_on_purchase", (c("event_type") != "purchase") | c("order_id").isNotNull()),
        ("currency_is_brl", c("currency") == "BRL"),
    ]


def customer_rules() -> list[Rule]:
    c = F.col
    return [
        ("customer_id_not_null", c("customer_id").isNotNull()),
        ("customer_id_format", c("customer_id").rlike(r"^C\d{5}$")),
        ("email_valid", c("email").rlike(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")),
        ("state_is_uf", F.length(c("state")) == 2),
        ("segment_valid", c("segment").isin("new", "regular", "vip")),
        ("updated_at_not_null", c("updated_at").isNotNull()),
    ]


def failed_rules_column(rules: Sequence[Rule], malformed: Column | None = None) -> Column:
    """Array with the names of every rule the row fails (empty array = valid row)."""
    checks = F.array(
        *[F.when(~F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in rules]
    )
    failed = F.filter(checks, lambda x: x.isNotNull())
    if malformed is None:
        return failed
    return F.when(malformed, F.array(F.lit("malformed_json"))).otherwise(failed)


def split_valid(
    df: DataFrame, rules: Sequence[Rule], malformed: Column | None = None
) -> tuple[DataFrame, DataFrame]:
    """Return ``(valid, rejected)``; ``rejected`` has an extra ``failed_rules`` column."""
    tagged = df.withColumn("failed_rules", failed_rules_column(rules, malformed))
    valid = tagged.where(F.size("failed_rules") == 0).drop("failed_rules")
    rejected = tagged.where(F.size("failed_rules") > 0)
    return valid, rejected


def to_quarantine(rejected: DataFrame, entity: str) -> DataFrame:
    return rejected.select(
        F.lit(entity).alias("entity"),
        F.col("raw"),
        F.col("failed_rules"),
        F.col("_source_file"),
        F.col("_batch_id"),
        F.current_timestamp().alias("_quarantined_at"),
    )
