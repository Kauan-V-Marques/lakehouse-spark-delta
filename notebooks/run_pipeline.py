# Databricks notebook source
# MAGIC %md
# MAGIC # Medallion lakehouse - Databricks runner
# MAGIC
# MAGIC Runs the same `lakehouse` package used locally, on a Databricks cluster or serverless
# MAGIC compute, where Delta Lake is built in (no JAR download needed).
# MAGIC
# MAGIC * `data_dir` - a Unity Catalog **Volume** path, e.g. `/Volumes/main/lakehouse/files`
# MAGIC * `batches`  - how many synthetic micro-batches to generate and process

# COMMAND ----------

import os
import sys
from pathlib import Path

# the bundle syncs the repo to the workspace: make `src/` importable
sys.path.append(os.path.abspath("../src"))

dbutils.widgets.text("data_dir", "/Volumes/main/lakehouse/files")  # noqa: F821
dbutils.widgets.text("batches", "3")  # noqa: F821
data_dir = Path(dbutils.widgets.get("data_dir"))  # noqa: F821
batches = int(dbutils.widgets.get("batches"))  # noqa: F821

# COMMAND ----------

from lakehouse.config import LakePaths
from lakehouse.pipeline import run, show_report
from lakehouse.storage import DeltaStore

store = DeltaStore(spark)  # noqa: F821
results = run(data_dir, batches, spark=spark, store=store)  # noqa: F821
for r in results:
    print(r)

# COMMAND ----------

show_report(spark, store, LakePaths(data_dir))  # noqa: F821

# COMMAND ----------

# MAGIC %md
# MAGIC ### Explore with SQL
# MAGIC ```sql
# MAGIC SELECT * FROM delta.`/Volumes/main/lakehouse/files/gold/daily_kpis` ORDER BY event_date;
# MAGIC DESCRIBE HISTORY delta.`/Volumes/main/lakehouse/files/silver/dim_customer`;
# MAGIC ```
