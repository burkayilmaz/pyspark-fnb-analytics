from __future__ import annotations

import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from fnb_pipeline.cli import build_parser, main
from fnb_pipeline.config import PipelineConfig
from fnb_pipeline.delta_lake import delta_history, read_delta_version, resolve_table_path
from fnb_pipeline.generate import generate_raw_data
from fnb_pipeline.pipeline import run_lakehouse
from fnb_pipeline.storage import is_delta_table, merge_into_table


def test_config_storage_format_validation(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    config = PipelineConfig(data_dir=tmp_path / "lake", storage_format="DELTA")
    assert config.storage_format == "delta"
    assert config.is_delta is True
    assert config.with_format("Parquet").storage_format == "parquet"
    assert config.with_format("parquet").is_delta is False

    with pytest.raises(ValueError, match="Unsupported storage_format"):
        PipelineConfig(data_dir=tmp_path / "lake", storage_format="orc")

    monkeypatch.setenv("FNB_STORAGE_FORMAT", "delta")
    monkeypatch.setenv("FNB_DATA_DIR", str(tmp_path / "env-lake"))
    env_config = PipelineConfig.from_env()
    assert env_config.storage_format == "delta"
    assert env_config.is_delta is True


def test_resolve_table_path(tmp_path: Path) -> None:
    config = PipelineConfig(data_dir=tmp_path / "lake", storage_format="delta")
    root = (tmp_path / "lake").resolve()

    assert resolve_table_path(config, "gold.menu_engineering") == (
        root / "gold" / "menu_engineering"
    )
    assert resolve_table_path(config, "bronze.orders") == root / "bronze" / "orders"
    assert resolve_table_path(config, "silver._rejected.orders") == (
        root / "silver" / "_rejected" / "orders"
    )

    for bad_name in ("gold", "warehouse.orders", "gold.", "gold.../../outside"):
        with pytest.raises(ValueError):
            resolve_table_path(config, bad_name)


def test_delta_merge_is_idempotent_and_time_travel_reads_history(
    delta_spark: SparkSession, tmp_path: Path
) -> None:
    config = PipelineConfig(data_dir=tmp_path / "lake", storage_format="delta")
    table_path = config.silver_dir / "widgets"

    with pytest.raises(FileNotFoundError, match="Missing Delta table"):
        delta_history(delta_spark, table_path)

    v1 = delta_spark.createDataFrame([(1, "a"), (2, "b"), (3, "c")], "id int, value string")
    merge_into_table(delta_spark, v1, table_path, config, keys=["id"])
    assert is_delta_table(table_path)

    history_v0 = delta_history(delta_spark, table_path)
    assert [entry["version"] for entry in history_v0] == [0]
    assert history_v0[0]["operation"] == "WRITE"

    v2 = delta_spark.createDataFrame([(1, "A"), (3, "c"), (4, "d")], "id int, value string")
    merge_into_table(delta_spark, v2, table_path, config, keys=["id"])
    current = delta_spark.read.format("delta").load(str(table_path)).orderBy("id").collect()
    assert [(row["id"], row["value"]) for row in current] == [(1, "A"), (3, "c"), (4, "d")]

    history = delta_history(delta_spark, table_path, limit=5)
    assert [entry["version"] for entry in history] == [1, 0]
    assert history[0]["operation"] == "MERGE"

    original = read_delta_version(delta_spark, table_path, 0).orderBy("id").collect()
    assert [(row["id"], row["value"]) for row in original] == [(1, "a"), (2, "b"), (3, "c")]
    assert read_delta_version(delta_spark, table_path, 1).count() == 3

    # Repeating the same merge keeps rows identical and appends one more version.
    merge_into_table(delta_spark, v2, table_path, config, keys=["id"])
    after_repeat = delta_spark.read.format("delta").load(str(table_path)).orderBy("id").collect()
    assert [(row["id"], row["value"]) for row in after_repeat] == [
        (1, "A"),
        (3, "c"),
        (4, "d"),
    ]
    assert delta_history(delta_spark, table_path, limit=1)[0]["version"] == 2

    with pytest.raises(ValueError, match="version"):
        read_delta_version(delta_spark, table_path, -1)
    with pytest.raises(ValueError, match="limit"):
        delta_history(delta_spark, table_path, limit=0)


def test_delta_pipeline_end_to_end_and_rerun(
    delta_spark: SparkSession, tmp_path: Path
) -> None:
    config = PipelineConfig(data_dir=tmp_path / "delta-lake", storage_format="delta")
    generate_raw_data(config.raw_dir, n_orders=400, days=6, seed=5)

    first = run_lakehouse(delta_spark, config, run_date="2026-12-23")

    assert first["storage_format"] == "delta"
    assert first["counts"]["bronze"]["orders"] > 400
    silver_counts = first["counts"]["silver"]
    assert silver_counts["orders_valid"] > 0
    assert silver_counts["orders_rejected"] > 0
    assert silver_counts["order_items_valid"] > 0
    assert silver_counts["order_items_rejected"] > 0
    assert silver_counts["menu_items_valid"] == 32
    assert silver_counts["venues_valid"] == 3

    gold_counts = first["counts"]["gold"]
    assert set(gold_counts) == {
        "daily_venue_revenue",
        "menu_engineering",
        "customer_rfm",
        "hourly_demand",
    }
    assert all(count > 0 for count in gold_counts.values())

    for path in (
        config.bronze_dir / "orders",
        config.bronze_dir / "order_items",
        config.bronze_dir / "menu_items",
        config.bronze_dir / "venues",
        config.silver_dir / "orders",
        config.silver_dir / "order_items",
        config.silver_dir / "menu_items",
        config.silver_dir / "venues",
        config.silver_dir / "_rejected" / "orders",
        config.silver_dir / "_rejected" / "order_items",
    ):
        assert is_delta_table(path), path
    for name in gold_counts:
        assert is_delta_table(config.gold_dir / name), name

    silver_orders = delta_spark.read.format("delta").load(str(config.silver_dir / "orders"))
    assert silver_orders.count() == silver_counts["orders_valid"]
    assert silver_orders.select("order_id").distinct().count() == silver_counts["orders_valid"]
    assert any((config.silver_dir / "orders").glob("order_year=*"))

    gold_daily = delta_spark.read.format("delta").load(
        str(config.gold_dir / "daily_venue_revenue")
    )
    assert gold_daily.count() == gold_counts["daily_venue_revenue"]
    assert gold_daily.filter("net_revenue <= 0 OR gross_profit IS NULL").count() == 0

    # Re-run: silver keyed tables are refreshed with MERGE, counts stay identical.
    second = run_lakehouse(delta_spark, config, run_date="2026-12-23")
    assert second["counts"] == first["counts"]

    orders_history = delta_history(delta_spark, config.silver_dir / "orders", limit=5)
    assert [entry["version"] for entry in orders_history] == [1, 0]
    assert orders_history[0]["operation"] == "MERGE"
    assert orders_history[1]["operation"] == "WRITE"

    items_history = delta_history(delta_spark, config.silver_dir / "order_items", limit=1)
    assert items_history[0]["operation"] == "MERGE"

    gold_history = delta_history(delta_spark, config.gold_dir / "menu_engineering", limit=5)
    assert [entry["version"] for entry in gold_history] == [1, 0]
    assert gold_history[0]["operation"] == "WRITE"

    # Time travel back to the first run still returns the deterministic data.
    menu_v0 = read_delta_version(delta_spark, config.gold_dir / "menu_engineering", 0)
    assert menu_v0.count() == gold_counts["menu_engineering"]
    orders_v0 = read_delta_version(delta_spark, config.silver_dir / "orders", 0)
    assert orders_v0.count() == silver_counts["orders_valid"]

    manifest = json.loads((config.gold_dir / "_manifest.json").read_text())
    assert manifest["counts"] == gold_counts


def test_cli_parser_accepts_delta_options_and_table_commands() -> None:
    parser = build_parser()

    run_args = parser.parse_args(
        ["run-all", "--format", "delta", "--data-dir", "/tmp/x", "--orders", "100"]
    )
    assert run_args.command == "run-all"
    assert run_args.storage_format == "delta"
    assert run_args.data_dir == "/tmp/x"
    assert run_args.orders == 100

    history_args = parser.parse_args(
        ["history", "gold.menu_engineering", "--format", "delta", "--limit", "5"]
    )
    assert history_args.command == "history"
    assert history_args.table == "gold.menu_engineering"
    assert history_args.limit == 5

    show_args = parser.parse_args(
        ["show", "gold.menu_engineering", "--version", "0", "--format", "delta", "--limit", "3"]
    )
    assert show_args.command == "show"
    assert show_args.version == 0
    assert show_args.limit == 3

    bronze_args = parser.parse_args(["bronze", "--format", "parquet"])
    assert bronze_args.storage_format == "parquet"


def test_delta_cli_commands_require_delta_format(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("FNB_STORAGE_FORMAT", raising=False)

    assert main(["history", "gold.menu_engineering", "--data-dir", str(tmp_path)]) == 1
    assert main(["show", "gold.menu_engineering", "--data-dir", str(tmp_path)]) == 1
