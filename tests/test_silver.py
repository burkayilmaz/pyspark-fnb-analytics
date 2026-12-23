from __future__ import annotations

import json
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

from fnb_pipeline.bronze import ingest_bronze
from fnb_pipeline.config import PipelineConfig
from fnb_pipeline.generate import generate_raw_data
from fnb_pipeline.schemas import MENU_ITEMS_SCHEMA, ORDERS_SCHEMA, VENUES_SCHEMA
from fnb_pipeline.silver import (
    build_silver,
    clean_menu_items,
    clean_order_items,
    clean_orders,
    clean_venues,
)

VALID_ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("venue_id", StringType(), True),
        StructField("order_year", IntegerType(), True),
        StructField("order_month", IntegerType(), True),
        StructField("order_date", StringType(), True),
    ]
)


def test_clean_orders_normalizes_dedupes_and_quarantines(spark: SparkSession) -> None:
    rows = [
        ("ORD-1", "V01", "2026-09-01T12:30:00", "DINE-IN", 2, "V01-S01", "CUST-0001", "CARD"),
        ("ORD-1", "V01", "2026-09-01T12:30:00", " dine-in ", 2, "V01-S01", "CUST-0001", "Card"),
        ("ORD-2", "V02", "2026-09-02T19:15:00", " takeaway ", 1, "V02-S01", "", "cash"),
        ("", "V01", "2026-09-03T10:00:00", "Dine-in", 2, "V01-S01", "", "Card"),
        ("ORD-4", "V01", "not-a-timestamp", "Dine-in", 2, "V01-S01", "", "Card"),
        ("ORD-5", "V01", "2026-09-03T10:00:00", "Carrier Pigeon", 2, "V01-S01", "", "Card"),
        ("ORD-6", "V99", "2026-09-03T10:00:00", "Dine-in", 2, "V01-S01", "", "Card"),
        ("ORD-7", "V01", "2026-09-03T10:00:00", "Delivery", 0, "V01-S01", "", "Card"),
    ]
    df = spark.createDataFrame(rows, schema=ORDERS_SCHEMA)

    valid, rejected = clean_orders(df, ["V01", "V02"])

    valid_rows = {row["order_id"]: row for row in valid.collect()}
    assert set(valid_rows) == {"ORD-1", "ORD-2"}
    assert valid_rows["ORD-1"]["channel"] == "Dine-in"
    assert valid_rows["ORD-1"]["payment_method"] == "Card"
    assert valid_rows["ORD-1"]["order_date"] == date(2026, 9, 1)
    assert valid_rows["ORD-2"]["channel"] == "Takeaway"
    assert valid_rows["ORD-2"]["customer_id"] is None
    assert 1 <= valid_rows["ORD-2"]["day_of_week_num"] <= 7

    rejected_rows = rejected.collect()
    assert len(rejected_rows) == 5
    reason_map = {row["rejection_reason"] for row in rejected_rows}
    assert "missing_order_id" in reason_map
    assert "invalid_timestamp" in reason_map
    assert "invalid_channel" in reason_map
    assert "unknown_venue" in reason_map
    assert "invalid_table_size" in reason_map


def test_clean_order_items_quarantines_bad_rows_with_reasons(spark: SparkSession) -> None:
    valid_orders = spark.createDataFrame(
        [
            ("ORD-1", "V01", 2026, 9, "2026-09-01"),
            ("ORD-2", "V02", 2026, 9, "2026-09-02"),
        ],
        schema=VALID_ORDERS_SCHEMA,
    )
    schema = StructType(
        [
            StructField("order_id", StringType(), True),
            StructField("line_id", IntegerType(), True),
            StructField("item_id", StringType(), True),
            StructField("quantity", IntegerType(), True),
            StructField("unit_price", DoubleType(), True),
            StructField("discount_pct", DoubleType(), True),
            StructField("status", StringType(), True),
        ]
    )
    rows = [
        ("ORD-1", 1, "M01", 2, 10.0, 0.1, " completed "),
        ("ORD-1", 1, "M01", 2, 10.0, 0.1, "COMPLETED"),  # duplicate line
        ("ORD-1", 2, "M02", 1, 20.0, 0.0, "COMPLETED"),
        ("ORD-1", 3, "M01", 1, 10.0, 0.0, "VOID"),
        ("ORD-1", 4, "M01", -1, 10.0, 0.0, "REFUND"),
        ("ORD-1", 5, "M99", 1, 10.0, 0.0, "COMPLETED"),
        ("ORD-404", 1, "M01", 1, 10.0, 0.0, "COMPLETED"),
        ("ORD-2", 1, "M01", 0, 10.0, 0.0, "COMPLETED"),
        ("ORD-2", 2, "M02", 1, 10.0, 1.5, "COMPLETED"),
        ("ORD-2", 3, "M02", 1, -1.0, 0.0, "COMPLETED"),
        ("ORD-2", 4, None, 1, 10.0, 0.0, "COMPLETED"),
        ("ORD-2", 5, "", 1, 10.0, 0.0, "COMPLETED"),
        ("ORD-2", 0, "M01", 1, 10.0, 0.0, "COMPLETED"),
        (None, 7, "M01", 1, 10.0, 0.0, "COMPLETED"),
        ("", 8, "M01", 1, 10.0, 0.0, "COMPLETED"),
        ("ORD-2", 9, "M01", None, 10.0, 0.0, "COMPLETED"),
    ]
    df = spark.createDataFrame(rows, schema=schema)

    valid, rejected = clean_order_items(df, valid_orders, ["M01", "M02"])

    valid_rows = valid.orderBy("order_id", "line_id").collect()
    assert [(r["order_id"], r["line_id"], r["status"]) for r in valid_rows] == [
        ("ORD-1", 1, "COMPLETED"),
        ("ORD-1", 2, "COMPLETED"),
    ]
    assert valid_rows[0]["venue_id"] == "V01"
    assert valid_rows[0]["order_year"] == 2026
    assert valid_rows[0]["order_month"] == 9
    assert valid_rows[0]["quantity"] == 2
    assert valid_rows[0]["discount_pct"] == 0.1

    rejected_by_key = {
        (row["order_id"], row["line_id"]): row["rejection_reason"] for row in rejected.collect()
    }
    assert "non_completed_status" in rejected_by_key[("ORD-1", 3)]
    assert "non_completed_status" in rejected_by_key[("ORD-1", 4)]
    assert "invalid_quantity" in rejected_by_key[("ORD-1", 4)]
    assert rejected_by_key[("ORD-1", 5)] == "unknown_item"
    assert rejected_by_key[("ORD-404", 1)] == "order_not_valid"
    assert rejected_by_key[("ORD-2", 1)] == "invalid_quantity"
    assert rejected_by_key[("ORD-2", 2)] == "invalid_discount"
    assert rejected_by_key[("ORD-2", 3)] == "invalid_price"
    assert rejected_by_key[("ORD-2", 4)] == "missing_item_id"
    assert rejected_by_key[("ORD-2", 5)] == "missing_item_id"
    assert rejected_by_key[("ORD-2", 0)] == "invalid_line_id"
    assert rejected_by_key[(None, 7)] == "missing_order_id"
    assert rejected_by_key[("", 8)] == "missing_order_id"
    assert rejected_by_key[("ORD-2", 9)] == "invalid_quantity"
    assert len(rejected_by_key) == 13


def test_clean_menu_items_and_venues(spark: SparkSession) -> None:
    menu_rows = [
        ("M01", "Signature Negroni", " cocktails ", 14.0, 3.6, 4, True),
        ("M01", "Signature Negroni", "Cocktails", 14.0, 3.6, 4, True),
        ("M02", "Old Fashioned", "Cocktails", 15.0, 3.8, 4, True),
        ("M03", "Retired Drink", "Cocktails", 12.0, 3.0, 3, False),
        ("M04", "Bad Price", "Cocktails", -1.0, 3.0, 3, True),
    ]
    menu_df = spark.createDataFrame(menu_rows, schema=MENU_ITEMS_SCHEMA)
    valid, rejected = clean_menu_items(menu_df)

    valid_rows = valid.collect()
    assert len(valid_rows) == 2
    assert {r["item_id"] for r in valid_rows} == {"M01", "M02"}
    m01 = next(r for r in valid_rows if r["item_id"] == "M01")
    assert m01["category"] == "Cocktails"
    rejected_reasons = {r["item_id"]: r["rejection_reason"] for r in rejected.collect()}
    assert rejected_reasons["M03"] == "inactive_or_unknown"
    assert rejected_reasons["M04"] == "invalid_list_price"

    venue_rows = [
        ("V01", "Harbour Bar", "  dublin ", 80, "2019-03-15"),
        ("V01", "Harbour Bar", "Dublin", 80, "2019-03-15"),
        ("V02", "Anatolia Kitchen", "ANKARA", 120, "2021-06-01"),
    ]
    venues_df = spark.createDataFrame(venue_rows, schema=VENUES_SCHEMA)
    venue_rows_clean = clean_venues(venues_df).orderBy("venue_id").collect()
    assert [(r["venue_id"], r["city"]) for r in venue_rows_clean] == [
        ("V01", "Dublin"),
        ("V02", "Ankara"),
    ]


def test_build_silver_end_to_end(spark: SparkSession, tmp_path: Path) -> None:
    config = PipelineConfig(data_dir=tmp_path / "data")
    generate_raw_data(config.raw_dir, n_orders=600, days=6, seed=5)
    ingest_bronze(spark, config, run_date="2026-12-23")

    counts = build_silver(spark, config)

    assert counts["orders_valid"] > 0
    assert counts["orders_rejected"] > 0
    assert counts["order_items_valid"] > 0
    assert counts["order_items_rejected"] > 0
    assert counts["menu_items_valid"] == 32
    assert counts["venues_valid"] == 3

    orders = spark.read.parquet(str(config.silver_dir / "orders"))
    order_items = spark.read.parquet(str(config.silver_dir / "order_items"))

    assert orders.count() == counts["orders_valid"]
    assert orders.select("order_id").distinct().count() == counts["orders_valid"]
    assert {r["channel"] for r in orders.select("channel").distinct().collect()} <= {
        "Dine-in",
        "Takeaway",
        "Delivery",
    }
    assert orders.select("order_date").filter("order_date is null").count() == 0

    assert order_items.count() == counts["order_items_valid"]
    assert (
        order_items.select("order_id", "line_id").distinct().count() == counts["order_items_valid"]
    )
    assert {r["status"] for r in order_items.select("status").distinct().collect()} == {
        "COMPLETED"
    }
    assert order_items.filter("quantity <= 0 OR discount_pct > 1 OR unit_price < 0").count() == 0
    assert any((config.silver_dir / "orders").glob("order_year=*"))
    assert any((config.silver_dir / "order_items").glob("order_year=*"))

    rejected_orders = spark.read.parquet(str(config.silver_dir / "_rejected" / "orders"))
    rejected_items = spark.read.parquet(str(config.silver_dir / "_rejected" / "order_items"))
    assert rejected_orders.count() == counts["orders_rejected"]
    assert rejected_items.count() == counts["order_items_rejected"]
    assert "rejection_reason" in rejected_items.columns

    manifest = json.loads((config.silver_dir / "_manifest.json").read_text())
    assert manifest["counts"] == counts
