"""Layer orchestration shared by the CLI and integration tests."""

from __future__ import annotations

import logging
import time
from datetime import date
from typing import Any

from pyspark.sql import SparkSession

from fnb_pipeline.bronze import ingest_bronze
from fnb_pipeline.config import PipelineConfig, get_config
from fnb_pipeline.gold import build_gold
from fnb_pipeline.silver import build_silver

logger = logging.getLogger(__name__)


def run_lakehouse(
    spark: SparkSession,
    config: PipelineConfig | None = None,
    run_date: str | date | None = None,
) -> dict[str, Any]:
    """Run bronze -> silver -> gold and return counts plus per-layer timings."""
    config = config or get_config()
    steps = {
        "bronze": lambda: ingest_bronze(spark, config, run_date=run_date),
        "silver": lambda: build_silver(spark, config),
        "gold": lambda: build_gold(spark, config),
    }

    counts: dict[str, dict[str, int]] = {}
    elapsed: dict[str, float] = {}
    for layer, step in steps.items():
        started = time.perf_counter()
        counts[layer] = step()
        elapsed[layer] = round(time.perf_counter() - started, 2)
        logger.info("Layer %s finished in %.2fs", layer, elapsed[layer])

    return {
        "data_dir": str(config.data_dir),
        "storage_format": config.storage_format,
        "counts": counts,
        "elapsed_seconds": elapsed,
    }
