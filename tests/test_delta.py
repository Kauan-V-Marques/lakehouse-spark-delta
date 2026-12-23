"""Delta-Lake-only behaviour: transaction log, time travel, schema enforcement, OPTIMIZE."""

import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import functions as F

from lakehouse.config import LakePaths
from lakehouse.pipeline import run

pytestmark = pytest.mark.delta


@pytest.fixture
def lake(spark, store, tmp_path):
    data = tmp_path / "lake"
    run(data, batches=2, sessions=40, spark=spark, store=store)
    return LakePaths(data)


def test_merge_operations_are_in_the_transaction_log(store, lake):
    ops = [r.operation for r in store.history(lake.silver_dim_customer).collect()]
    assert ops.count("MERGE") == 2
    events_ops = [r.operation for r in store.history(lake.silver_events).collect()]
    assert "OPTIMIZE" in events_ops


def test_time_travel_returns_the_first_load(store, lake):
    merges = (
        store.history(lake.silver_dim_customer)
        .where("operation = 'MERGE'")
        .orderBy("version")
        .collect()
    )
    first = store.read_version(lake.silver_dim_customer, merges[0].version)
    assert first.count() == 200
    assert first.where(~F.col("is_current")).count() == 0


def test_schema_enforcement_rejects_unexpected_columns(spark, store, lake):
    bad = store.read(lake.silver_events).limit(1).withColumn("unexpected", F.lit(1))
    with pytest.raises(AnalysisException):
        bad.write.format("delta").mode("append").save(lake.silver_events)


def test_bronze_rerun_replaces_only_its_partition(spark, store, lake):
    from lakehouse import bronze

    before = store.read(lake.bronze_events).groupBy("_batch_id").count().collect()
    bronze.ingest(spark, store, lake, 1)
    after = store.read(lake.bronze_events).groupBy("_batch_id").count().collect()
    assert sorted(before) == sorted(after)
