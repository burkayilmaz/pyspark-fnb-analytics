from __future__ import annotations

import os

os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

import pytest  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402

from fnb_pipeline.spark import build_spark  # noqa: E402

try:  # optional extra: pip install -e ".[dev,delta]"
    import delta  # noqa: F401
except ImportError:  # pragma: no cover - exercised only without the delta extra
    HAS_DELTA = False
else:
    HAS_DELTA = True


@pytest.fixture(scope="session")
def spark() -> SparkSession:
    session = build_spark(
        app_name="fnb-tests",
        master="local[2]",
        shuffle_partitions=2,
        enable_delta=HAS_DELTA,
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


@pytest.fixture(scope="session")
def delta_spark(spark: SparkSession) -> SparkSession:
    if not HAS_DELTA:
        pytest.skip("delta-spark is not installed; install the 'delta' extra to run these tests")
    return spark
