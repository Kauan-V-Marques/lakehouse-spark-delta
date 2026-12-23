"""SparkSession factory.

Backends
--------
``delta``   Delta Lake via the delta-spark JARs (default; what runs on Databricks and in CI).
            JARs come from ``DELTA_JARS`` (comma-separated local paths) or are resolved from
            Maven Central by ``configure_spark_with_delta_pip``.
``parquet`` Offline fallback for machines that cannot download the JARs. Same pipeline code,
            MERGE is emulated by :class:`lakehouse.storage.ParquetStore`.
``auto``    Try ``delta`` first, fall back to ``parquet`` with a warning.
"""

from __future__ import annotations

import logging
import os
import sys

from pyspark.sql import SparkSession

log = logging.getLogger(__name__)

DELTA_EXTENSION = "io.delta.sql.DeltaSparkSessionExtension"
DELTA_CATALOG = "org.apache.spark.sql.delta.catalog.DeltaCatalog"


def _base_builder(app_name: str) -> SparkSession.Builder:
    # Python workers must use the same interpreter as the driver
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    return (
        SparkSession.builder.appName(app_name)
        .master(os.environ.get("SPARK_MASTER", "local[2]"))
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.default.parallelism", "4")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
    )


def _delta_session(app_name: str) -> SparkSession:
    builder = (
        _base_builder(app_name)
        .config("spark.sql.extensions", DELTA_EXTENSION)
        .config("spark.sql.catalog.spark_catalog", DELTA_CATALOG)
        .config("spark.databricks.delta.schema.autoMerge.enabled", "false")
    )
    local_jars = os.environ.get("DELTA_JARS")
    if local_jars:
        builder = builder.config("spark.jars", local_jars)
        spark = builder.getOrCreate()
    else:
        from delta import configure_spark_with_delta_pip

        spark = configure_spark_with_delta_pip(builder).getOrCreate()
    # fail fast if the Delta classes are not really on the classpath
    jvm = spark.sparkContext._jvm
    loader = jvm.java.lang.Thread.currentThread().getContextClassLoader()
    try:
        jvm.java.lang.Class.forName("io.delta.tables.DeltaTable", True, loader)
    except Exception:
        spark.stop()
        raise
    return spark


def build_spark(
    app_name: str = "lakehouse", backend: str | None = None
) -> tuple[SparkSession, str]:
    """Return ``(spark, backend)`` where backend is ``"delta"`` or ``"parquet"``."""
    backend = (backend or os.environ.get("LAKEHOUSE_BACKEND", "auto")).lower()
    if backend not in {"auto", "delta", "parquet"}:
        raise ValueError(f"unknown backend {backend!r}")

    active = SparkSession.getActiveSession()
    if active is not None and _is_databricks():
        return active, "delta"

    if backend in {"auto", "delta"}:
        try:
            return _delta_session(app_name), "delta"
        except Exception as exc:  # JVM failed to start or JARs missing
            if backend == "delta":
                raise
            log.warning("Delta JARs unavailable (%s); using offline parquet backend", exc)
            active = SparkSession.getActiveSession()
            if active is not None:
                active.stop()
    return _base_builder(app_name).getOrCreate(), "parquet"


def _is_databricks() -> bool:
    return "DATABRICKS_RUNTIME_VERSION" in os.environ
