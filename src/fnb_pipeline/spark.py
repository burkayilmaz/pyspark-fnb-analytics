"""SparkSession factory tuned for small local datasets and tests."""

from __future__ import annotations

import os
import sys

from pyspark.sql import SparkSession

DELTA_EXTENSION = "io.delta.sql.DeltaSparkSessionExtension"
DELTA_CATALOG = "org.apache.spark.sql.delta.catalog.DeltaCatalog"


def build_spark(
    app_name: str = "fnb-analytics",
    master: str | None = None,
    shuffle_partitions: int | None = None,
    enable_delta: bool = False,
) -> SparkSession:
    """Create (or get) a local SparkSession with sane defaults.

    When ``enable_delta`` is true the Delta Lake extensions/catalog are configured and the
    Delta Maven artifacts are resolved through ``delta-spark`` (optional ``delta`` extra).
    """
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    # Always run Python workers with the same interpreter as the driver so a system
    # ``python3`` on PATH (possibly a different minor version) cannot break Spark tasks.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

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
    if enable_delta:
        try:
            from delta import configure_spark_with_delta_pip
        except ImportError as exc:  # pragma: no cover - exercised when extra is missing
            raise RuntimeError(
                "Delta Lake support requires the optional dependency. "
                "Install it with: pip install -e '.[delta]'"
            ) from exc
        builder = (
            builder.config("spark.sql.extensions", DELTA_EXTENSION)
            .config("spark.sql.catalog.spark_catalog", DELTA_CATALOG)
        )
        builder = configure_spark_with_delta_pip(builder)

    driver_memory = os.getenv("SPARK_DRIVER_MEMORY")
    if driver_memory:
        builder = builder.config("spark.driver.memory", driver_memory)

    spark = builder.getOrCreate()
    if enable_delta:
        extensions = spark.conf.get("spark.sql.extensions", "")
        if DELTA_EXTENSION not in extensions:
            spark.stop()
            raise RuntimeError(
                "Delta Lake extensions are not enabled on the SparkSession. "
                "Stop any existing non-Delta session and retry."
            )
    spark.sparkContext.setLogLevel("WARN")
    return spark
