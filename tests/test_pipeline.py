from __future__ import annotations

import json
from pathlib import Path

from pyspark.sql import SparkSession

from fnb_pipeline.cli import main
from fnb_pipeline.config import PipelineConfig
from fnb_pipeline.generate import generate_raw_data
from fnb_pipeline.pipeline import run_lakehouse


def test_cli_generate_writes_raw_files(tmp_path: Path, capsys) -> None:
    exit_code = main(
        [
            "generate",
            "--orders",
            "150",
            "--days",
            "5",
            "--seed",
            "3",
            "--data-dir",
            str(tmp_path / "lake"),
        ]
    )

    assert exit_code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["orders_requested"] == 150
    assert payload["orders_rows"] > 150  # injected invalid/duplicate rows
    assert (tmp_path / "lake" / "raw" / "orders.csv").exists()
    assert (tmp_path / "lake" / "raw" / "_manifest.json").exists()


def test_run_lakehouse_end_to_end(spark: SparkSession, tmp_path: Path) -> None:
    config = PipelineConfig(data_dir=tmp_path / "data")
    generate_raw_data(config.raw_dir, n_orders=1500, days=15, seed=7)

    result = run_lakehouse(spark, config, run_date="2026-12-23")

    assert set(result["counts"]) == {"bronze", "silver", "gold"}
    assert result["counts"]["bronze"]["orders"] > 1500
    assert result["counts"]["silver"]["orders_valid"] > 0
    assert result["counts"]["silver"]["orders_rejected"] > 0
    assert result["counts"]["silver"]["order_items_valid"] > 0
    assert result["counts"]["silver"]["order_items_rejected"] > 0
    assert set(result["elapsed_seconds"]) == {"bronze", "silver", "gold"}

    gold_counts = result["counts"]["gold"]
    assert set(gold_counts) == {
        "daily_venue_revenue",
        "menu_engineering",
        "customer_rfm",
        "hourly_demand",
    }
    for name, count in gold_counts.items():
        assert count > 0, name
        assert (config.gold_dir / name).exists()

    # daily venue revenue: rolling window and deduped aggregates
    daily = spark.read.parquet(str(config.gold_dir / "daily_venue_revenue"))
    assert daily.count() == gold_counts["daily_venue_revenue"]
    assert daily.filter("net_revenue <= 0 OR gross_profit IS NULL").count() == 0
    assert {"revenue_7d_rolling", "dod_growth_pct", "prev_day_revenue"} <= set(daily.columns)
    venue_rows = daily.filter("venue_id = 'V01'").orderBy("order_date").collect()
    assert len(venue_rows) >= 1
    assert venue_rows[0]["prev_day_revenue"] is None
    assert venue_rows[0]["dod_growth_pct"] is None
    for index, row in enumerate(venue_rows):
        window_start = max(0, index - 6)
        expected_rolling = round(
            sum(prev["net_revenue"] for prev in venue_rows[window_start : index + 1]), 2
        )
        assert abs(row["revenue_7d_rolling"] - expected_rolling) < 0.02

    # menu engineering: classifications valid and ranks start at 1 per venue
    menu = spark.read.parquet(str(config.gold_dir / "menu_engineering"))
    assert menu.count() == gold_counts["menu_engineering"]
    classifications = {
        row["menu_classification"]
        for row in menu.select("menu_classification").distinct().collect()
    }
    assert classifications <= {"Star", "Plowhorse", "Puzzle", "Dog"}
    assert len(classifications) >= 2
    venue_count = menu.select("venue_id").distinct().count()
    assert menu.filter("revenue_rank_in_venue = 1").count() == venue_count

    # customer RFM: score ranges and segment vocabulary
    rfm = spark.read.parquet(str(config.gold_dir / "customer_rfm"))
    assert rfm.count() == gold_counts["customer_rfm"]
    invalid_scores = rfm.filter(
        "r_score NOT BETWEEN 1 AND 5 OR f_score NOT BETWEEN 1 AND 5 "
        "OR m_score NOT BETWEEN 1 AND 5"
    ).count()
    assert invalid_scores == 0
    segments = {
        row["rfm_segment"] for row in rfm.select("rfm_segment").distinct().collect()
    }
    assert segments <= {"Champions", "Loyal", "At Risk", "Lost", "Promising", "Needs Attention"}

    # hourly demand: revenue shares per venue sum to ~100%
    hourly = spark.read.parquet(str(config.gold_dir / "hourly_demand"))
    assert hourly.count() == gold_counts["hourly_demand"]
    share_check = hourly.groupBy("venue_id").agg({"venue_revenue_share_pct": "sum"}).collect()
    for row in share_check:
        assert 99.5 <= row["sum(venue_revenue_share_pct)"] <= 100.5
    venue_count = hourly.select("venue_id").distinct().count()
    assert hourly.filter("peak_slot_rank = 1").count() == venue_count

    # silver rejects still available for inspection and partitioned silver exists
    assert spark.read.parquet(str(config.silver_dir / "_rejected" / "orders")).count() > 0
    assert any((config.silver_dir / "orders").glob("order_year=*"))
    manifest = json.loads((config.gold_dir / "_manifest.json").read_text())
    assert manifest["counts"] == gold_counts
