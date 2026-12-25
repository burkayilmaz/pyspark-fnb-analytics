"""Gold layer: analytics marts built with joins, aggregations and window functions."""

from __future__ import annotations

import json
import logging

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from fnb_pipeline.config import PipelineConfig, get_config
from fnb_pipeline.storage import read_table, write_table

logger = logging.getLogger(__name__)


def enrich_items(order_items: DataFrame, menu_items: DataFrame) -> DataFrame:
    """Attach menu attributes and compute revenue, discount and gross profit per line."""
    menu = menu_items.select(
        "item_id", "item_name", "category", "list_price", "standard_cost"
    )
    return (
        order_items.join(menu, on="item_id", how="inner")
        .withColumn("gross_revenue", F.round(F.col("quantity") * F.col("unit_price"), 2))
        .withColumn(
            "net_revenue",
            F.round(
                F.col("quantity") * F.col("unit_price") * (1 - F.col("discount_pct")), 2
            ),
        )
        .withColumn(
            "discount_amount", F.round(F.col("gross_revenue") - F.col("net_revenue"), 2)
        )
        .withColumn(
            "cost_amount", F.round(F.col("quantity") * F.col("standard_cost"), 2)
        )
        .withColumn(
            "gross_profit", F.round(F.col("net_revenue") - F.col("cost_amount"), 2)
        )
    )


def build_order_enriched(order_items_enriched: DataFrame) -> DataFrame:
    """Aggregate line items to order grain before joining to orders (prevents fan-out)."""
    order_financials = order_items_enriched.groupBy("order_id").agg(
        F.sum("quantity").alias("items_sold"),
        F.round(F.sum("gross_revenue"), 2).alias("gross_revenue"),
        F.round(F.sum("discount_amount"), 2).alias("discount_amount"),
        F.round(F.sum("net_revenue"), 2).alias("net_revenue"),
        F.round(F.sum("gross_profit"), 2).alias("gross_profit"),
    )
    return order_financials


def attach_order_dimensions(orders: DataFrame, order_financials: DataFrame) -> DataFrame:
    """Join order-grain financials onto cleaned orders."""
    return orders.join(order_financials, on="order_id", how="inner")


def _attach_venue(df: DataFrame, venues: DataFrame) -> DataFrame:
    return df.join(venues.select("venue_id", "venue_name", "city"), on="venue_id", how="left")


def daily_venue_revenue(order_enriched: DataFrame, venues: DataFrame) -> DataFrame:
    """Daily venue KPIs with previous-day growth and 7-day rolling revenue windows."""
    daily = order_enriched.groupBy("venue_id", "order_date").agg(
        F.countDistinct("order_id").alias("orders_count"),
        F.sum("table_size").alias("covers"),
        F.sum("items_sold").alias("items_sold"),
        F.round(F.sum("gross_revenue"), 2).alias("gross_revenue"),
        F.round(F.sum("discount_amount"), 2).alias("discount_amount"),
        F.round(F.sum("net_revenue"), 2).alias("net_revenue"),
        F.round(F.sum("gross_profit"), 2).alias("gross_profit"),
        F.round(F.sum("net_revenue") / F.countDistinct("order_id"), 2).alias("avg_ticket"),
    )
    window = Window.partitionBy("venue_id").orderBy(F.unix_date("order_date"))
    result = (
        daily.withColumn("prev_day_revenue", F.round(F.lag("net_revenue").over(window), 2))
        .withColumn(
            "dod_growth_pct",
            F.round(
                (F.col("net_revenue") - F.col("prev_day_revenue"))
                / F.nullif(F.col("prev_day_revenue"), F.lit(0.0))
                * 100,
                2,
            ),
        )
        .withColumn(
            "revenue_7d_rolling",
            F.round(F.sum("net_revenue").over(window.rangeBetween(-6, 0)), 2),
        )
    )
    return _attach_venue(result, venues).select(
        "venue_id",
        "venue_name",
        "city",
        "order_date",
        "orders_count",
        "covers",
        "items_sold",
        "gross_revenue",
        "discount_amount",
        "net_revenue",
        "gross_profit",
        "avg_ticket",
        "prev_day_revenue",
        "dod_growth_pct",
        "revenue_7d_rolling",
    )


def menu_engineering(item_enriched: DataFrame, venues: DataFrame) -> DataFrame:
    """Classify menu items per venue as Star, Plowhorse, Puzzle or Dog.

    Popularity = item units share within venue; profitability = unit profit (net price minus
    standard cost). Thresholds are the venue medians (strictly greater-than = high).
    """
    per_item = item_enriched.groupBy("venue_id", "item_id", "item_name", "category").agg(
        F.sum("quantity").alias("units_sold"),
        F.round(F.sum("net_revenue"), 2).alias("net_revenue"),
        F.round(F.sum("gross_profit"), 2).alias("gross_profit"),
        F.round(F.sum("net_revenue") / F.sum("quantity"), 2).alias("avg_net_price"),
        F.round(F.sum("gross_profit") / F.sum("quantity"), 2).alias("unit_profit"),
        F.round(
            F.sum("gross_profit") / F.nullif(F.sum("net_revenue"), F.lit(0.0)), 4
        ).alias("margin_pct"),
    )
    venue_totals = per_item.groupBy("venue_id").agg(F.sum("units_sold").alias("_venue_units"))
    with_share = (
        per_item.join(venue_totals, on="venue_id", how="inner")
        .withColumn(
            "popularity_pct",
            F.round(F.col("units_sold") / F.col("_venue_units") * 100, 2),
        )
        .drop("_venue_units")
    )
    medians = with_share.groupBy("venue_id").agg(
        F.percentile_approx("popularity_pct", 0.5).alias("median_popularity_pct"),
        F.percentile_approx("unit_profit", 0.5).alias("median_unit_profit"),
    )
    scored = with_share.join(medians, on="venue_id", how="inner")
    is_high_popularity = F.col("popularity_pct") > F.col("median_popularity_pct")
    is_high_profit = F.col("unit_profit") > F.col("median_unit_profit")
    classified = scored.withColumn(
        "menu_classification",
        F.when(is_high_popularity & is_high_profit, F.lit("Star"))
        .when(is_high_popularity & ~is_high_profit, F.lit("Plowhorse"))
        .when(~is_high_popularity & is_high_profit, F.lit("Puzzle"))
        .otherwise(F.lit("Dog")),
    )
    ranked = classified.withColumn(
        "revenue_rank_in_venue",
        F.row_number().over(
            Window.partitionBy("venue_id").orderBy(F.desc("net_revenue"), F.asc("item_id"))
        ),
    )
    return _attach_venue(ranked, venues).select(
        "venue_id",
        "venue_name",
        "item_id",
        "item_name",
        "category",
        "units_sold",
        "popularity_pct",
        "net_revenue",
        "gross_profit",
        "avg_net_price",
        "unit_profit",
        "margin_pct",
        "median_popularity_pct",
        "median_unit_profit",
        "menu_classification",
        "revenue_rank_in_venue",
    )


def customer_rfm(order_enriched: DataFrame) -> DataFrame:
    """RFM segmentation with 1-5 ntile scores and business-friendly segment labels."""
    customers = order_enriched.filter(
        F.col("customer_id").isNotNull() & (F.col("customer_id") != "")
    )
    metrics = customers.groupBy("customer_id").agg(
        F.max("order_date").alias("last_order_date"),
        F.countDistinct("order_id").alias("frequency"),
        F.round(F.sum("net_revenue"), 2).alias("monetary"),
        F.round(F.sum("net_revenue") / F.countDistinct("order_id"), 2).alias("avg_ticket"),
        F.countDistinct("venue_id").alias("venues_visited"),
    )
    reference = customers.agg(F.max("order_date").alias("_reference_date"))
    with_recency = (
        metrics.crossJoin(reference)
        .withColumn("recency_days", F.datediff("_reference_date", "last_order_date"))
        .drop("_reference_date")
    )
    scored = (
        with_recency.withColumn(
            "r_score",
            F.ntile(5).over(
                Window.orderBy(F.desc("recency_days"), F.asc("customer_id"))
            ),
        )
        .withColumn(
            "f_score",
            F.ntile(5).over(
                Window.orderBy(F.asc("frequency"), F.asc("customer_id"))
            ),
        )
        .withColumn(
            "m_score",
            F.ntile(5).over(Window.orderBy(F.asc("monetary"), F.asc("customer_id"))),
        )
    )
    segment = (
        F.when(
            (F.col("r_score") >= 4) & (F.col("f_score") >= 4) & (F.col("m_score") >= 4),
            F.lit("Champions"),
        )
        .when((F.col("r_score") >= 3) & (F.col("f_score") >= 3), F.lit("Loyal"))
        .when((F.col("r_score") <= 2) & (F.col("f_score") >= 3), F.lit("At Risk"))
        .when((F.col("r_score") <= 2) & (F.col("f_score") <= 2), F.lit("Lost"))
        .when(F.col("r_score") >= 4, F.lit("Promising"))
        .otherwise(F.lit("Needs Attention"))
    )
    return scored.withColumn("rfm_segment", segment).select(
        "customer_id",
        "last_order_date",
        "recency_days",
        "frequency",
        "monetary",
        "avg_ticket",
        "venues_visited",
        "r_score",
        "f_score",
        "m_score",
        "rfm_segment",
    )


def hourly_demand(order_enriched: DataFrame, venues: DataFrame) -> DataFrame:
    """Weekday x hour demand profile per venue with revenue share and peak slot rank."""
    hourly = (
        order_enriched.groupBy("venue_id", "day_of_week_num", "day_of_week", "order_hour")
        .agg(
            F.countDistinct("order_id").alias("orders_count"),
            F.round(F.avg("table_size"), 1).alias("avg_table_size"),
            F.round(F.avg("net_revenue"), 2).alias("avg_ticket"),
            F.round(F.sum("net_revenue"), 2).alias("net_revenue"),
        )
        .withColumnRenamed("order_hour", "hour")
    )
    venue_window = Window.partitionBy("venue_id")
    venue_total = F.sum("net_revenue").over(venue_window)
    peak_window = Window.partitionBy("venue_id").orderBy(
        F.desc("net_revenue"), F.asc("day_of_week_num"), F.asc("hour")
    )
    result = hourly.withColumn(
        "venue_revenue_share_pct",
        F.round(F.try_divide(F.col("net_revenue"), venue_total) * 100, 2),
    ).withColumn("peak_slot_rank", F.row_number().over(peak_window))
    return _attach_venue(result, venues).select(
        "venue_id",
        "venue_name",
        "day_of_week_num",
        "day_of_week",
        "hour",
        "orders_count",
        "avg_table_size",
        "avg_ticket",
        "net_revenue",
        "venue_revenue_share_pct",
        "peak_slot_rank",
    )


def _read_silver(spark: SparkSession, config: PipelineConfig, table: str) -> DataFrame:
    path = config.silver_dir / table
    if not path.exists():
        raise FileNotFoundError(
            f"Missing silver table {path}. Run the silver layer before gold."
        )
    return read_table(spark, path, config)


def build_gold(
    spark: SparkSession,
    config: PipelineConfig | None = None,
) -> dict[str, int]:
    """Compute and write all gold marts in the configured format (Parquet or Delta)."""
    config = config or get_config()

    orders = _read_silver(spark, config, "orders")
    order_items = _read_silver(spark, config, "order_items")
    menu_items = _read_silver(spark, config, "menu_items")
    venues = _read_silver(spark, config, "venues")

    item_enriched = enrich_items(order_items, menu_items).cache()
    order_financials = build_order_enriched(item_enriched).cache()
    order_enriched = attach_order_dimensions(orders, order_financials).cache()

    marts = {
        "daily_venue_revenue": daily_venue_revenue(order_enriched, venues),
        "menu_engineering": menu_engineering(item_enriched, venues),
        "customer_rfm": customer_rfm(order_enriched),
        "hourly_demand": hourly_demand(order_enriched, venues),
    }

    counts: dict[str, int] = {}
    for name, df in marts.items():
        output_path = config.gold_dir / name
        write_table(df, output_path, config)
        counts[name] = read_table(spark, output_path, config).count()
        logger.info("Gold %s: %d rows -> %s", name, counts[name], output_path)

    config.gold_dir.mkdir(parents=True, exist_ok=True)
    (config.gold_dir / "_manifest.json").write_text(
        json.dumps({"counts": counts}, indent=2) + "\n", encoding="utf-8"
    )

    order_enriched.unpersist()
    order_financials.unpersist()
    item_enriched.unpersist()
    return counts
