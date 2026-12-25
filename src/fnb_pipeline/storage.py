"""Format-aware table IO helpers (Parquet by default, Delta Lake when configured).

Layers call these helpers instead of hardcoding ``.parquet()`` so the same pipeline code
writes and reads both storage formats. In Delta mode keyed tables can be refreshed with an
idempotent MERGE instead of a full overwrite.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

from fnb_pipeline.config import PipelineConfig

logger = logging.getLogger(__name__)

DELTA_LOG_DIR = "_delta_log"


def is_delta_table(path: str | Path) -> bool:
    """Return True when ``path`` contains a Delta transaction log."""
    return (Path(path) / DELTA_LOG_DIR).is_dir()


def read_table(spark: SparkSession, path: str | Path, config: PipelineConfig) -> DataFrame:
    """Read a Parquet dataset or Delta table depending on ``config.storage_format``."""
    target = Path(path)
    if config.is_delta:
        if not is_delta_table(target):
            raise FileNotFoundError(
                f"Missing Delta table {target} (no {DELTA_LOG_DIR}). "
                "Run the pipeline with --format delta or check the data directory."
            )
        return spark.read.format("delta").load(str(target))
    if not target.exists():
        raise FileNotFoundError(f"Missing Parquet table {target}")
    return spark.read.parquet(str(target))


def write_table(
    df: DataFrame,
    path: str | Path,
    config: PipelineConfig,
    *,
    partition_by: Sequence[str] | None = None,
    mode: str = "overwrite",
) -> None:
    """Write ``df`` as Parquet or Delta, optionally partitioned."""
    target = Path(path)
    writer = df.write.format("delta" if config.is_delta else "parquet").mode(mode)
    if config.is_delta:
        writer = writer.option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(*partition_by)
    writer.save(str(target))


def merge_into_table(
    spark: SparkSession,
    df: DataFrame,
    path: str | Path,
    config: PipelineConfig,
    *,
    keys: Sequence[str],
    partition_by: Sequence[str] | None = None,
) -> None:
    """Idempotently refresh a keyed table.

    Parquet mode performs a plain overwrite (the pipeline is deterministic and full-refresh).
    Delta mode creates the table on first use and otherwise runs a single ``MERGE`` that
    updates matched keys, inserts new keys and deletes target rows missing from the source
    (upsert + delete), keeping re-runs an exact, auditable, versioned refresh.
    """
    if not keys:
        raise ValueError("merge_into_table requires at least one key column")
    target = Path(path)
    if not config.is_delta or not is_delta_table(target):
        write_table(df, target, config, partition_by=partition_by)
        return

    from delta.tables import DeltaTable

    condition = " AND ".join(f"target.`{key}` = source.`{key}`" for key in keys)
    logger.info("Merging into Delta table %s on keys %s", target, list(keys))
    (
        DeltaTable.forPath(spark, str(target))
        .alias("target")
        .merge(df.alias("source"), condition)
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .whenNotMatchedBySourceDelete()
        .execute()
    )
