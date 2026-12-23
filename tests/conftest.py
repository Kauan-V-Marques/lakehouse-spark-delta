from __future__ import annotations

import os
import time

import pytest

from lakehouse.config import LakePaths
from lakehouse.spark import build_spark
from lakehouse.storage import make_store

# collect() returns naive datetimes in the *Python* local zone: pin it to match the session.
os.environ["TZ"] = "UTC"
time.tzset()


@pytest.fixture(scope="session")
def spark_backend():
    spark, backend = build_spark("lakehouse-tests")
    spark.sparkContext.setLogLevel("ERROR")
    print(f"\n[lakehouse tests] storage backend = {backend}")
    yield spark, backend
    spark.stop()


@pytest.fixture(scope="session")
def spark(spark_backend):
    return spark_backend[0]


@pytest.fixture(scope="session")
def backend(spark_backend):
    return spark_backend[1]


@pytest.fixture
def store(spark, backend):
    return make_store(spark, backend)


@pytest.fixture
def paths(tmp_path):
    return LakePaths(tmp_path / "lake")


@pytest.fixture(autouse=True)
def _skip_delta_only(request):
    """Tests marked ``delta`` need the delta-spark JARs; skip them on the parquet fallback."""
    if request.node.get_closest_marker("delta") and request.getfixturevalue("backend") != "delta":
        pytest.skip("delta-spark JARs not available (offline parquet backend in use)")
