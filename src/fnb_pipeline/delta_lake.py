"""Delta Lake utilities: table path resolution, version history and time travel."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from fnb_pipeline.config import PipelineConfig
from fnb_pipeline.storage import is_delta_table

LAYER_DIRS = ("bronze", "silver", "gold")


def resolve_table_path(config: PipelineConfig, qualified_name: str) -> Path:
    """Resolve ``<layer>.<table>`` (e.g. ``gold.menu_engineering``) under the data lake."""
    layer, _, table = qualified_name.partition(".")
    if layer not in LAYER_DIRS or not table:
        raise ValueError(
            "Table name must look like bronze.orders, silver.orders, "
            "silver._rejected.orders or gold.menu_engineering"
        )
    roots = {
        "bronze": config.bronze_dir,
        "silver": config.silver_dir,
        "gold": config.gold_dir,
    }
    parts = table.split(".")
    if any(
        not part or part in {".", ".."} or "/" in part or "\\" in part
        for part in parts
    ):
        raise ValueError(f"Invalid table name: {qualified_name!r}")
    root = roots[layer].resolve()
    candidate = root.joinpath(*parts).resolve()
    if candidate == root or not candidate.is_relative_to(root):
        raise ValueError(f"Table path escapes the {layer} layer: {qualified_name!r}")
    return candidate


def _require_delta_table(path: str | Path) -> Path:
    target = Path(path)
    if not is_delta_table(target):
        raise FileNotFoundError(
            f"Missing Delta table {target} (no _delta_log). "
            "Build the pipeline with --format delta first."
        )
    return target


def delta_history(
    spark: SparkSession, path: str | Path, *, limit: int = 20
) -> list[dict[str, Any]]:
    """Return Delta table history rows (newest first) as JSON-ready dictionaries."""
    target = _require_delta_table(path)
    if limit < 1:
        raise ValueError("limit must be >= 1")

    from delta.tables import DeltaTable

    history = DeltaTable.forPath(spark, str(target)).history(limit)
    rows = history.select("version", "timestamp", "operation", "operationParameters").collect()
    return [
        {
            "version": row["version"],
            "timestamp": row["timestamp"].isoformat() if row["timestamp"] is not None else None,
            "operation": row["operation"],
            "operation_parameters": dict(row["operationParameters"] or {}),
        }
        for row in rows
    ]


def read_delta_version(spark: SparkSession, path: str | Path, version: int) -> DataFrame:
    """Read a Delta table at a specific historical version (time travel)."""
    target = _require_delta_table(path)
    if version < 0:
        raise ValueError("version must be >= 0")
    return (
        spark.read.format("delta")
        .option("versionAsOf", int(version))
        .load(str(target))
    )
