"""Explicit data contracts. Nothing in silver/gold relies on schema inference."""

from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# Bronze keeps the raw line untouched plus lineage columns (schema-on-read).
BRONZE_SCHEMA = StructType(
    [
        StructField("raw", StringType(), False),
        StructField("_source_file", StringType(), False),
        StructField("_batch_id", IntegerType(), False),
        StructField("_ingested_at", TimestampType(), False),
    ]
)

# Contract used to parse the raw JSON of an event.
EVENT_JSON_SCHEMA = StructType(
    [
        StructField("event_id", StringType()),
        StructField("event_type", StringType()),
        StructField("event_ts", TimestampType()),
        StructField("session_id", StringType()),
        StructField("customer_id", StringType()),
        StructField("product_id", StringType()),
        StructField("category", StringType()),
        StructField("unit_price", DecimalType(12, 2)),
        StructField("quantity", IntegerType()),
        StructField("order_id", StringType()),
        StructField("currency", StringType()),
        StructField("device", StringType()),
    ]
)

CUSTOMER_JSON_SCHEMA = StructType(
    [
        StructField("customer_id", StringType()),
        StructField("full_name", StringType()),
        StructField("email", StringType()),
        StructField("city", StringType()),
        StructField("state", StringType()),
        StructField("segment", StringType()),
        StructField("updated_at", TimestampType()),
    ]
)

SILVER_EVENTS_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_type", StringType(), False),
        StructField("event_ts", TimestampType(), False),
        StructField("event_date", DateType(), False),
        StructField("session_id", StringType(), False),
        StructField("customer_id", StringType(), False),
        StructField("product_id", StringType(), False),
        StructField("category", StringType(), True),
        StructField("unit_price", DecimalType(12, 2), False),
        StructField("quantity", IntegerType(), True),
        StructField("revenue", DecimalType(14, 2), True),
        StructField("order_id", StringType(), True),
        StructField("currency", StringType(), False),
        StructField("device", StringType(), True),
        StructField("_batch_id", IntegerType(), False),
        StructField("_ingested_at", TimestampType(), False),
    ]
)

DIM_CUSTOMER_SCHEMA = StructType(
    [
        StructField("customer_sk", LongType(), False),
        StructField("customer_id", StringType(), False),
        StructField("full_name", StringType(), True),
        StructField("email", StringType(), True),
        StructField("city", StringType(), True),
        StructField("state", StringType(), True),
        StructField("segment", StringType(), True),
        StructField("row_hash", StringType(), False),
        StructField("valid_from", TimestampType(), False),
        StructField("valid_to", TimestampType(), True),
        StructField("is_current", BooleanType(), False),
    ]
)

QUARANTINE_SCHEMA = StructType(
    [
        StructField("entity", StringType(), False),
        StructField("raw", StringType(), False),
        StructField("failed_rules", ArrayType(StringType()), False),
        StructField("_source_file", StringType(), False),
        StructField("_batch_id", IntegerType(), False),
        StructField("_quarantined_at", TimestampType(), False),
    ]
)
