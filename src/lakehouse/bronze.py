"""Bronze: raw lines exactly as received + lineage. Re-running a batch replaces its partition."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from lakehouse.config import LakePaths
from lakehouse.storage import TableStore


def read_landing(spark: SparkSession, paths: LakePaths, entity: str, batch_id: int) -> DataFrame:
    src = str(paths.landing_batch(entity, batch_id))
    return (
        spark.read.text(src)
        .where(F.length(F.trim("value")) > 0)
        .select(
            F.col("value").alias("raw"),
            F.col("_metadata.file_path").alias("_source_file"),
            F.lit(batch_id).cast("int").alias("_batch_id"),
            F.current_timestamp().alias("_ingested_at"),
        )
    )


def ingest(
    spark: SparkSession, store: TableStore, paths: LakePaths, batch_id: int
) -> dict[str, int]:
    counts = {}
    for entity, target in (("events", paths.bronze_events), ("customers", paths.bronze_customers)):
        df = read_landing(spark, paths, entity, batch_id)
        store.overwrite_partition(df, target, "_batch_id", batch_id)
        counts[f"bronze_{entity}"] = (
            store.read(target).where(F.col("_batch_id") == batch_id).count()
        )
    return counts
