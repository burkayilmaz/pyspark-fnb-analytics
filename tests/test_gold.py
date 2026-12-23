from __future__ import annotations

from datetime import date, timedelta

from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from fnb_pipeline.gold import (
    customer_rfm,
    daily_venue_revenue,
    enrich_items,
    hourly_demand,
    menu_engineering,
)

VENUES_SCHEMA = StructType(
    [
        StructField("venue_id", StringType(), True),
        StructField("venue_name", StringType(), True),
        StructField("city", StringType(), True),
    ]
)

ORDER_ENRICHED_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("venue_id", StringType(), True),
        StructField("order_date", DateType(), True),
        StructField("order_hour", IntegerType(), True),
        StructField("day_of_week", StringType(), True),
        StructField("day_of_week_num", IntegerType(), True),
        StructField("table_size", IntegerType(), True),
        StructField("customer_id", StringType(), True),
        StructField("items_sold", IntegerType(), True),
        StructField("gross_revenue", DoubleType(), True),
        StructField("discount_amount", DoubleType(), True),
        StructField("net_revenue", DoubleType(), True),
        StructField("gross_profit", DoubleType(), True),
    ]
)

ITEM_ENRICHED_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("line_id", IntegerType(), True),
        StructField("item_id", StringType(), True),
        StructField("item_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("venue_id", StringType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("unit_price", DoubleType(), True),
        StructField("discount_pct", DoubleType(), True),
        StructField("net_revenue", DoubleType(), True),
        StructField("gross_profit", DoubleType(), True),
    ]
)


def venues_df(spark: SparkSession):
    return spark.createDataFrame(
        [("V01", "Harbour Bar", "Dublin"), ("V02", "Anatolia Kitchen", "Ankara")],
        schema=VENUES_SCHEMA,
    )


def test_enrich_items_computes_revenue_discount_and_profit(spark: SparkSession) -> None:
    orders_items = spark.createDataFrame(
        [
            ("ORD-1", 1, "M01", "V01", 2, 10.0, 0.1, "COMPLETED"),
        ],
        schema=StructType(
            [
                StructField("order_id", StringType(), True),
                StructField("line_id", IntegerType(), True),
                StructField("item_id", StringType(), True),
                StructField("venue_id", StringType(), True),
                StructField("quantity", IntegerType(), True),
                StructField("unit_price", DoubleType(), True),
                StructField("discount_pct", DoubleType(), True),
                StructField("status", StringType(), True),
            ]
        ),
    )
    menu = spark.createDataFrame(
        [("M01", "Signature Negroni", "Cocktails", 10.0, 3.0)],
        schema=StructType(
            [
                StructField("item_id", StringType(), True),
                StructField("item_name", StringType(), True),
                StructField("category", StringType(), True),
                StructField("list_price", DoubleType(), True),
                StructField("standard_cost", DoubleType(), True),
            ]
        ),
    )

    row = enrich_items(orders_items, menu).collect()[0]

    assert row["gross_revenue"] == 20.0
    assert row["net_revenue"] == 18.0
    assert row["discount_amount"] == 2.0
    assert row["cost_amount"] == 6.0
    assert row["gross_profit"] == 12.0
    assert row["category"] == "Cocktails"


def test_daily_venue_revenue_window_functions(spark: SparkSession) -> None:
    start = date(2026, 9, 1)
    rows = []
    for index in range(8):
        rows.append(
            (
                f"ORD-{index + 1}",
                "V01",
                start + timedelta(days=index),
                20,
                "Thursday",
                4,
                2,
                None,
                3,
                100.0 + 10.0 * index,
                0.0,
                100.0 + 10.0 * index,
                40.0,
            )
        )
    order_enriched = spark.createDataFrame(rows, schema=ORDER_ENRICHED_SCHEMA)

    result = daily_venue_revenue(order_enriched, venues_df(spark)).orderBy("order_date").collect()

    assert len(result) == 8
    first, seventh, eighth = result[0], result[6], result[7]
    assert first["prev_day_revenue"] is None
    assert first["dod_growth_pct"] is None
    assert first["revenue_7d_rolling"] == 100.0
    assert seventh["revenue_7d_rolling"] == 910.0
    assert eighth["net_revenue"] == 170.0
    assert eighth["prev_day_revenue"] == 160.0
    assert eighth["dod_growth_pct"] == 6.25
    assert eighth["revenue_7d_rolling"] == 980.0
    assert eighth["venue_name"] == "Harbour Bar"
    assert eighth["covers"] == 2
    assert eighth["avg_ticket"] == 170.0


def test_menu_engineering_classifies_four_quadrants(spark: SparkSession) -> None:
    rows = [
        ("O1", 1, "S", "Star Item", "Cocktails", "V01", 40, 10.0, 0.0, 400.0, 240.0),
        ("O2", 1, "P", "Plowhorse Item", "Beer", "V01", 40, 8.0, 0.0, 320.0, 80.0),
        ("O3", 1, "Z", "Puzzle Item", "Cocktails", "V01", 10, 15.0, 0.0, 150.0, 90.0),
        ("O4", 1, "D", "Dog Item", "Starters", "V01", 10, 8.0, 0.0, 80.0, 10.0),
    ]
    item_enriched = spark.createDataFrame(rows, schema=ITEM_ENRICHED_SCHEMA)

    result = menu_engineering(item_enriched, venues_df(spark))
    rows_by_item = {row["item_id"]: row for row in result.collect()}

    assert rows_by_item["S"]["menu_classification"] == "Star"
    assert rows_by_item["P"]["menu_classification"] == "Plowhorse"
    assert rows_by_item["Z"]["menu_classification"] == "Puzzle"
    assert rows_by_item["D"]["menu_classification"] == "Dog"

    assert rows_by_item["S"]["popularity_pct"] == 40.0
    assert rows_by_item["D"]["popularity_pct"] == 10.0
    assert rows_by_item["S"]["revenue_rank_in_venue"] == 1
    assert rows_by_item["D"]["revenue_rank_in_venue"] == 4
    assert rows_by_item["S"]["venue_name"] == "Harbour Bar"


def test_hourly_demand_shares_and_peak_rank(spark: SparkSession) -> None:
    rows = [
        ("O1", "V01", date(2026, 9, 4), 20, "Friday", 5, 2, None, 3, 100.0, 0.0, 100.0, 40.0),
        ("O2", "V01", date(2026, 9, 4), 20, "Friday", 5, 4, None, 2, 100.0, 0.0, 100.0, 30.0),
        ("O3", "V01", date(2026, 9, 4), 13, "Friday", 5, 2, None, 2, 150.0, 0.0, 150.0, 50.0),
    ]
    order_enriched = spark.createDataFrame(rows, schema=ORDER_ENRICHED_SCHEMA)

    result = {
        row["hour"]: row for row in hourly_demand(order_enriched, venues_df(spark)).collect()
    }

    assert result[20]["orders_count"] == 2
    assert result[20]["net_revenue"] == 200.0
    assert result[20]["avg_ticket"] == 100.0
    assert result[20]["avg_table_size"] == 3.0
    assert result[20]["venue_revenue_share_pct"] == 57.14
    assert result[20]["peak_slot_rank"] == 1
    assert result[13]["venue_revenue_share_pct"] == 42.86
    assert result[13]["peak_slot_rank"] == 2
    assert result[20]["day_of_week"] == "Friday"
    assert result[20]["venue_name"] == "Harbour Bar"


def test_customer_rfm_scores_and_segments(spark: SparkSession) -> None:
    reference_day = date(2026, 9, 30)
    profiles = [
        ("C01", 5, 1000.0, 0),
        ("C02", 5, 800.0, 1),
        ("C03", 4, 600.0, 3),
        ("C04", 4, 500.0, 6),
        ("C05", 3, 450.0, 10),
        ("C06", 3, 300.0, 15),
        ("C07", 2, 220.0, 20),
        ("C08", 2, 180.0, 27),
        ("C09", 1, 50.0, 36),
        ("C10", 1, 40.0, 60),
    ]
    rows = []
    for customer_id, frequency, monetary, recency_days in profiles:
        last_order = reference_day - timedelta(days=recency_days)
        per_order = monetary / frequency
        for order_index in range(frequency):
            rows.append(
                (
                    f"ORD-{customer_id}-{order_index}",
                    "V01",
                    last_order - timedelta(days=order_index),
                    20,
                    "Thursday",
                    5,
                    2,
                    customer_id,
                    2,
                    2 * per_order,
                    0.0,
                    per_order,
                    per_order * 0.5,
                )
            )
    order_enriched = spark.createDataFrame(rows, schema=ORDER_ENRICHED_SCHEMA)

    result = {row["customer_id"]: row for row in customer_rfm(order_enriched).collect()}

    assert len(result) == 10
    champion = result["C01"]
    assert champion["recency_days"] == 0
    assert champion["frequency"] == 5
    assert champion["monetary"] == 1000.0
    assert (champion["r_score"], champion["f_score"], champion["m_score"]) == (5, 5, 5)
    assert champion["rfm_segment"] == "Champions"

    lost = result["C10"]
    assert lost["recency_days"] == 60
    assert (lost["r_score"], lost["f_score"], lost["m_score"]) == (1, 1, 1)
    assert lost["rfm_segment"] == "Lost"

    loyal = result["C05"]
    assert (loyal["r_score"], loyal["f_score"], loyal["m_score"]) == (3, 3, 3)
    assert loyal["rfm_segment"] == "Loyal"

    assert {row["rfm_segment"] for row in result.values()} <= {
        "Champions",
        "Loyal",
        "At Risk",
        "Lost",
        "Promising",
        "Needs Attention",
    }
