from __future__ import annotations

import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from fnb_pipeline.bronze import ingest_bronze
from fnb_pipeline.config import PipelineConfig
from fnb_pipeline.generate import generate_raw_data


@pytest.fixture
def config(tmp_path: Path) -> PipelineConfig:
    return PipelineConfig(data_dir=tmp_path / "data")


def test_ingest_bronze_writes_typed_parquet_with_metadata(
    spark: SparkSession, config: PipelineConfig
) -> None:
    summary = generate_raw_data(config.raw_dir, n_orders=300, days=5, seed=11)

    counts = ingest_bronze(spark, config, run_date="2026-12-23")

    assert counts == {
        "orders": summary.orders_rows,
        "order_items": summary.order_items_rows,
        "menu_items": summary.menu_items,
        "venues": summary.venues,
    }
    orders = spark.read.parquet(str(config.bronze_dir / "orders"))
    assert orders.count() == summary.orders_rows
    assert set(orders.columns) >= {
        "order_id",
        "order_timestamp",
        "_ingest_date",
        "_ingested_at",
        "_source_file",
    }
    assert orders.select("_ingest_date").distinct().collect()[0][0].isoformat() == "2026-12-23"
    assert orders.select("_source_file").distinct().collect()[0][0] == "orders.csv"
    assert orders.filter("order_timestamp = 'not-a-timestamp'").count() > 0

    order_items = spark.read.parquet(str(config.bronze_dir / "order_items"))
    assert order_items.count() == summary.order_items_rows
    assert order_items.schema["quantity"].dataType.simpleString() == "int"

    manifest = json.loads((config.bronze_dir / "_manifest.json").read_text())
    assert manifest == {"run_date": "2026-12-23", "counts": counts}


def test_ingest_bronze_fails_clearly_when_raw_missing(
    spark: SparkSession, config: PipelineConfig
) -> None:
    with pytest.raises(FileNotFoundError, match="fnb-pipeline generate"):
        ingest_bronze(spark, config, run_date="2026-12-23")
