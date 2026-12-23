"""Silver: typed, validated, de-duplicated tables.

* ``silver.events``        insert-only MERGE on ``event_id`` (idempotent, cross-batch dedup)
* ``silver.dim_customer``  SCD Type 2 via a single MERGE (close old version + insert new one)
* ``silver.quarantine``    every rejected row with the rules it failed
"""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from lakehouse import quality
from lakehouse.config import LakePaths
from lakehouse.schemas import (
    CUSTOMER_JSON_SCHEMA,
    DIM_CUSTOMER_SCHEMA,
    EVENT_JSON_SCHEMA,
    QUARANTINE_SCHEMA,
    SILVER_EVENTS_SCHEMA,
)
from lakehouse.storage import MergeResult, MergeSpec, TableStore

CORRUPT = "_corrupt_record"
SCD2_ATTRIBUTES = ("full_name", "email", "city", "state", "segment")
FIRST_VERSION_FROM = "1900-01-01 00:00:00"


# --------------------------------------------------------------------------- parsing
def parse_json(bronze: DataFrame, schema: StructType) -> DataFrame:
    """Apply the JSON contract; invalid JSON lines keep their text in ``_corrupt_record``."""
    with_corrupt = StructType([*schema.fields, StructField(CORRUPT, StringType())])
    parsed = F.from_json(
        "raw", with_corrupt, {"mode": "PERMISSIVE", "columnNameOfCorruptRecord": CORRUPT}
    )
    return bronze.withColumn("j", parsed).select(
        "raw", "_source_file", "_batch_id", "_ingested_at", "j.*"
    )


def is_malformed():
    return F.col(CORRUPT).isNotNull()


def dedup_latest(df: DataFrame, key: str, order_col: str) -> DataFrame:
    """Keep one row per ``key`` - the latest by ``order_col`` (ties broken by raw text)."""
    w = Window.partitionBy(key).orderBy(F.col(order_col).desc(), F.col("raw").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn")


# --------------------------------------------------------------------------- events
def conform_events(valid: DataFrame) -> DataFrame:
    revenue = F.when(
        F.col("event_type") == "purchase",
        (F.col("unit_price") * F.col("quantity")).cast("decimal(14,2)"),
    )
    df = valid.select(
        "event_id",
        "event_type",
        "event_ts",
        F.to_date("event_ts").alias("event_date"),
        "session_id",
        "customer_id",
        "product_id",
        "category",
        "unit_price",
        "quantity",
        revenue.alias("revenue"),
        "order_id",
        "currency",
        "device",
        "_batch_id",
        "_ingested_at",
    )
    # enforce the silver contract (column order, types)
    return df.select(*[F.col(f.name).cast(f.dataType) for f in SILVER_EVENTS_SCHEMA.fields])


def prepare_events(bronze_batch: DataFrame) -> tuple[DataFrame, DataFrame, int]:
    """Return ``(clean_events, rejected, duplicates_removed)`` for one bronze batch."""
    parsed = parse_json(bronze_batch, EVENT_JSON_SCHEMA)
    valid, rejected = quality.split_valid(parsed, quality.event_rules(), is_malformed())
    before = valid.count()
    deduped = dedup_latest(valid, "event_id", "_ingested_at")
    clean = conform_events(deduped)
    return clean, rejected, before - clean.count()


def merge_events(store: TableStore, paths: LakePaths, clean: DataFrame) -> MergeResult:
    store.create_if_missing(paths.silver_events, SILVER_EVENTS_SCHEMA, ["event_date"])
    spec = MergeSpec(on="t.event_id = s.event_id")  # insert-only: replays are ignored
    return store.merge(clean, paths.silver_events, spec)


# --------------------------------------------------------------------------- customers (SCD2)
def row_hash(*cols: str):
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c), F.lit("~")) for c in cols]), 256)


def prepare_customers(bronze_batch: DataFrame) -> tuple[DataFrame, DataFrame]:
    parsed = parse_json(bronze_batch, CUSTOMER_JSON_SCHEMA)
    valid, rejected = quality.split_valid(parsed, quality.customer_rules(), is_malformed())
    latest = dedup_latest(valid, "customer_id", "updated_at")
    return latest.select(
        "customer_id", *SCD2_ATTRIBUTES, "updated_at", row_hash(*SCD2_ATTRIBUTES).alias("row_hash")
    ), rejected


def stage_scd2(updates: DataFrame, current: DataFrame) -> DataFrame:
    """Build the MERGE source for SCD2 (the classic Delta "staged updates" pattern).

    * every incoming row with ``merge_key = customer_id``: matches the current version and
      closes it when the hash changed, or is inserted when the customer is new;
    * changed rows once more with ``merge_key = NULL``: never match, so they are inserted as
      the new current version.

    Out-of-order updates (older than the current version) are ignored.
    """
    cur = current.where("is_current").select(
        "customer_id", F.col("row_hash").alias("cur_hash"), F.col("valid_from").alias("cur_from")
    )
    joined = updates.join(cur, "customer_id", "left")
    fresh = joined.where(F.col("cur_from").isNull() | (F.col("updated_at") > F.col("cur_from")))
    is_new = F.col("cur_hash").isNull()
    valid_from = F.when(is_new, F.lit(FIRST_VERSION_FROM).cast("timestamp")).otherwise(
        F.col("updated_at")
    )
    base = fresh.select(
        F.xxhash64("customer_id", valid_from).alias("customer_sk"),
        "customer_id",
        *SCD2_ATTRIBUTES,
        "row_hash",
        valid_from.alias("valid_from"),
        F.lit(None).cast("timestamp").alias("valid_to"),
        F.lit(True).alias("is_current"),
        F.col("cur_hash"),
    )
    keyed = base.withColumn("merge_key", F.col("customer_id"))
    changed = base.where(~is_new & (F.col("row_hash") != F.col("cur_hash"))).withColumn(
        "merge_key", F.lit(None).cast("string")
    )
    return keyed.unionByName(changed).drop("cur_hash")


SCD2_SPEC = MergeSpec(
    on="t.customer_id = s.merge_key AND t.is_current = true",
    matched_condition="t.row_hash <> s.row_hash",
    matched_update={"is_current": "false", "valid_to": "s.valid_from"},
    insert=True,
)


def merge_customers(store: TableStore, paths: LakePaths, updates: DataFrame) -> MergeResult:
    store.create_if_missing(paths.silver_dim_customer, DIM_CUSTOMER_SCHEMA)
    current = store.read(paths.silver_dim_customer)
    staged = stage_scd2(updates, current)
    return store.merge(staged, paths.silver_dim_customer, SCD2_SPEC)


# --------------------------------------------------------------------------- quarantine
def write_quarantine(
    store: TableStore,
    paths: LakePaths,
    batch_id: int,
    rejected_events: DataFrame,
    rejected_customers: DataFrame,
) -> int:
    q = quality.to_quarantine(rejected_events, "events").unionByName(
        quality.to_quarantine(rejected_customers, "customers")
    )
    q = q.select(*[F.col(f.name).cast(f.dataType) for f in QUARANTINE_SCHEMA.fields])
    store.overwrite_partition(q, paths.silver_quarantine, "_batch_id", batch_id)
    return store.read(paths.silver_quarantine).where(F.col("_batch_id") == batch_id).count()
