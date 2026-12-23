"""Table storage behind one small interface.

:class:`DeltaStore` is the real implementation (Delta Lake ``MERGE``, ``replaceWhere``,
time travel, ``OPTIMIZE ... ZORDER BY``). :class:`ParquetStore` is an *offline fallback* that
interprets the very same :class:`MergeSpec` with DataFrame joins, so the layer logic (dedup,
SCD2 staging, quality rules) is written once and runs on both.
"""

from __future__ import annotations

import json
import shutil
from dataclasses import dataclass, field
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


@dataclass(frozen=True)
class MergeSpec:
    """Declarative MERGE: target alias ``t``, source alias ``s``.

    ``on``                 join condition (SQL)
    ``matched_condition``  optional extra condition for the UPDATE clause
    ``matched_update``     ``{target_column: sql_expression}``; empty = no UPDATE clause
    ``insert``             insert source rows that match no target row (columns = target schema)
    """

    on: str
    matched_update: dict[str, str] = field(default_factory=dict)
    matched_condition: str | None = None
    insert: bool = True


@dataclass(frozen=True)
class MergeResult:
    inserted: int
    updated: int


class TableStore:
    format: str = ""

    def __init__(self, spark: SparkSession) -> None:
        self.spark = spark

    # -- implemented by subclasses -------------------------------------------------------
    def exists(self, path: str) -> bool:
        raise NotImplementedError

    def merge(self, source: DataFrame, path: str, spec: MergeSpec) -> MergeResult:
        raise NotImplementedError

    def overwrite_partition(self, df: DataFrame, path: str, column: str, value: int) -> None:
        raise NotImplementedError

    # -- shared ----------------------------------------------------------------------------
    def read(self, path: str) -> DataFrame:
        return self.spark.read.format(self.format).load(path)

    def overwrite(self, df: DataFrame, path: str, partition_by: list[str] | None = None) -> None:
        writer = df.write.format(self.format).mode("overwrite")
        if self.format == "delta":
            writer = writer.option("overwriteSchema", "true")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.save(path)

    def create_if_missing(
        self, path: str, schema: StructType, partition_by: list[str] | None = None
    ) -> None:
        if not self.exists(path):
            empty = self.spark.createDataFrame([], schema)
            writer = empty.write.format(self.format).mode("overwrite")
            if partition_by:
                writer = writer.partitionBy(*partition_by)
            writer.save(path)

    def history(self, path: str) -> DataFrame | None:
        return None

    def optimize(self, path: str, zorder_by: list[str]) -> None:
        return None


class DeltaStore(TableStore):
    format = "delta"

    def exists(self, path: str) -> bool:
        from delta.tables import DeltaTable

        return DeltaTable.isDeltaTable(self.spark, path)

    def overwrite_partition(self, df: DataFrame, path: str, column: str, value: int) -> None:
        (
            df.write.format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"{column} = {int(value)}")
            .partitionBy(column)
            .save(path)
        )

    def merge(self, source: DataFrame, path: str, spec: MergeSpec) -> MergeResult:
        from delta.tables import DeltaTable

        target = DeltaTable.forPath(self.spark, path)
        columns = target.toDF().columns
        builder = target.alias("t").merge(source.alias("s"), spec.on)
        if spec.matched_update:
            builder = builder.whenMatchedUpdate(
                condition=spec.matched_condition, set=spec.matched_update
            )
        if spec.insert:
            builder = builder.whenNotMatchedInsert(values={c: f"s.`{c}`" for c in columns})
        version_before = target.history(1).select("version").first()[0]
        builder.execute()
        version, metrics = target.history(1).select("version", "operationMetrics").first()
        if version == version_before:
            # A MERGE that changes nothing may commit no version. The latest metrics would then
            # belong to the previous operation.
            return MergeResult(0, 0)
        return MergeResult(
            int(metrics.get("numTargetRowsInserted", 0)),
            int(metrics.get("numTargetRowsUpdated", 0)),
        )

    def read_version(self, path: str, version: int) -> DataFrame:
        return self.spark.read.format("delta").option("versionAsOf", version).load(path)

    def history(self, path: str) -> DataFrame:
        from delta.tables import DeltaTable

        return DeltaTable.forPath(self.spark, path).history()

    def optimize(self, path: str, zorder_by: list[str]) -> None:
        from delta.tables import DeltaTable

        DeltaTable.forPath(self.spark, path).optimize().executeZOrderBy(*zorder_by)


class ParquetStore(TableStore):
    """Offline fallback: same semantics as Delta MERGE, implemented as a full rewrite.

    Plain Parquet has no transaction log, so the table schema and partitioning are kept in a
    small ``_lakehouse_meta.json`` side file (empty tables can be read back with their schema).
    """

    format = "parquet"
    META = "_lakehouse_meta.json"

    # -- metadata side file ------------------------------------------------------------------
    def _meta(self, path: str) -> dict | None:
        f = Path(path) / self.META
        return json.loads(f.read_text()) if f.exists() else None

    def _save_meta(self, path: str, schema: StructType, partition_by: list[str] | None) -> None:
        meta = {"schema": schema.jsonValue(), "partition_by": list(partition_by or [])}
        (Path(path) / self.META).write_text(json.dumps(meta))

    def exists(self, path: str) -> bool:
        return (Path(path) / self.META).exists()

    def read(self, path: str) -> DataFrame:
        meta = self._meta(path)
        if meta is None:
            return self.spark.read.parquet(path)
        return self.spark.read.schema(StructType.fromJson(meta["schema"])).parquet(path)

    # -- writes ------------------------------------------------------------------------------
    def overwrite(self, df: DataFrame, path: str, partition_by: list[str] | None = None) -> None:
        super().overwrite(df, path, partition_by)
        self._save_meta(path, df.schema, partition_by)

    def create_if_missing(
        self, path: str, schema: StructType, partition_by: list[str] | None = None
    ) -> None:
        if not self.exists(path):
            super().create_if_missing(path, schema, partition_by)
            self._save_meta(path, schema, partition_by)

    def overwrite_partition(self, df: DataFrame, path: str, column: str, value: int) -> None:
        # dynamic partition overwrite -> only partition `value` is replaced
        (
            df.write.format("parquet")
            .mode("overwrite")
            .option("partitionOverwriteMode", "dynamic")
            .partitionBy(column)
            .save(path)
        )
        if not self.exists(path):
            self._save_meta(path, df.schema, [column])

    def merge(self, source: DataFrame, path: str, spec: MergeSpec) -> MergeResult:
        meta = self._meta(path) or {"partition_by": []}
        target = self.read(path)
        columns = target.columns
        schema = target.schema
        t = target.withColumn("__rid", F.monotonically_increasing_id()).alias("t")
        s = source.alias("s")

        matched = t.join(s, F.expr(spec.on), "inner")
        if spec.matched_update:
            if spec.matched_condition:
                matched = matched.where(F.expr(spec.matched_condition))
            updated = matched.select(
                F.col("t.__rid").alias("__rid"),
                *[
                    (
                        F.expr(spec.matched_update[c])
                        if c in spec.matched_update
                        else F.col(f"t.`{c}`")
                    )
                    .cast(schema[c].dataType)
                    .alias(c)
                    for c in columns
                ],
            )
        else:
            updated = t.limit(0).select("__rid", *[F.col(f"t.`{c}`").alias(c) for c in columns])
        # materialise before the target files are replaced
        updated = updated.localCheckpoint()

        untouched = t.join(updated.select("__rid"), "__rid", "left_anti").select(*columns)
        result = untouched.unionByName(updated.select(*columns))
        n_inserted = 0
        if spec.insert:
            inserted = (
                s.join(t, F.expr(spec.on), "left_anti")
                .select(*[F.col(f"s.`{c}`").cast(schema[c].dataType).alias(c) for c in columns])
                .localCheckpoint()
            )
            n_inserted = inserted.count()
            result = result.unionByName(inserted)
        n_updated = updated.count()

        tmp = path.rstrip("/") + "__merge_tmp"
        writer = result.write.format("parquet").mode("overwrite")
        if meta["partition_by"]:
            writer = writer.partitionBy(*meta["partition_by"])
        writer.save(tmp)
        shutil.rmtree(path)
        shutil.move(tmp, path)
        self._save_meta(path, schema, meta["partition_by"])
        return MergeResult(n_inserted, n_updated)


def make_store(spark: SparkSession, backend: str) -> TableStore:
    return DeltaStore(spark) if backend == "delta" else ParquetStore(spark)
