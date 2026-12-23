"""SparkSession factory tuned for small local datasets and tests."""

from __future__ import annotations

import os

from pyspark.sql import SparkSession


def build_spark(
    app_name: str = "fnb-analytics",
    master: str | None = None,
    shuffle_partitions: int | None = None,
) -> SparkSession:
    """Create (or get) a local SparkSession with sane defaults."""
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    master = master or os.getenv("SPARK_MASTER", "local[*]")
    if shuffle_partitions is None:
        shuffle_partitions = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))

    builder = (
        SparkSession.builder.master(master)
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.parquet.compression.codec", "snappy")
    )
    driver_memory = os.getenv("SPARK_DRIVER_MEMORY")
    if driver_memory:
        builder = builder.config("spark.driver.memory", driver_memory)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
