"""Silver layer: clean, deduplicate, validate and quarantine bronze data.

Valid rows are written as Parquet (default) or Delta tables (orders/order_items partitioned
by year/month). Invalid rows are not silently dropped: they go to ``silver/_rejected/`` with
a ``rejection_reason`` column.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from fnb_pipeline.config import PipelineConfig, get_config
from fnb_pipeline.storage import merge_into_table, read_table, write_table

logger = logging.getLogger(__name__)

CHANNEL_MAP = {"dine-in": "Dine-in", "takeaway": "Takeaway", "delivery": "Delivery"}
PAYMENT_MAP = {"card": "Card", "cash": "Cash", "online": "Online"}

VALID_ORDER_COLUMNS = [
    "order_id",
    "venue_id",
    "order_ts",
    "order_date",
    "order_year",
    "order_month",
    "order_hour",
    "day_of_week",
    "day_of_week_num",
    "channel",
    "table_size",
    "server_id",
    "customer_id",
    "payment_method",
]

VALID_ITEM_COLUMNS = [
    "order_id",
    "line_id",
    "item_id",
    "venue_id",
    "order_year",
    "order_month",
    "order_date",
    "quantity",
    "unit_price",
    "discount_pct",
    "status",
]


def _lookup_map(mapping: dict[str, str]):
    entries: list[object] = []
    for key, value in mapping.items():
        entries.extend([F.lit(key), F.lit(value)])
    return F.create_map(*entries)


def _rejection_reason(reasons):
    return F.concat_ws(",", F.filter(reasons, lambda reason: reason.isNotNull()))


def clean_venues(df: DataFrame) -> DataFrame:
    """Trim, type-cast and deduplicate venue records."""
    return (
        df.select(
            F.trim("venue_id").alias("venue_id"),
            F.trim("venue_name").alias("venue_name"),
            F.initcap(F.trim("city")).alias("city"),
            F.col("seating_capacity").cast("int").alias("seating_capacity"),
            F.try_to_date("opened_date").alias("opened_date"),
        )
        .filter(
            F.col("venue_id").isNotNull()
            & (F.col("venue_id") != "")
            & F.col("venue_name").isNotNull()
            & (F.col("venue_name") != "")
        )
        .dropDuplicates(["venue_id"])
    )


def clean_menu_items(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return (valid, rejected) menu item DataFrames."""
    cleaned = df.select(
        F.trim("item_id").alias("item_id"),
        F.trim("item_name").alias("item_name"),
        F.initcap(F.trim("category")).alias("category"),
        F.col("list_price").cast("double").alias("list_price"),
        F.col("standard_cost").cast("double").alias("standard_cost"),
        F.col("prep_minutes").cast("int").alias("prep_minutes"),
        F.col("is_active").cast("boolean").alias("is_active"),
    )

    reasons = F.array(
        F.when(F.col("item_id").isNull() | (F.col("item_id") == ""), F.lit("missing_item_id")),
        F.when(
            F.col("item_name").isNull() | (F.col("item_name") == ""),
            F.lit("missing_item_name"),
        ),
        F.when(
            F.col("list_price").isNull() | (F.col("list_price") <= 0),
            F.lit("invalid_list_price"),
        ),
        F.when(
            F.col("standard_cost").isNull() | (F.col("standard_cost") < 0),
            F.lit("invalid_standard_cost"),
        ),
        F.when(
            F.col("is_active").isNull() | (F.col("is_active") == F.lit(False)),
            F.lit("inactive_or_unknown"),
        ),
    )
    flagged = cleaned.withColumn("rejection_reason", _rejection_reason(reasons))

    valid = (
        flagged.filter(F.col("rejection_reason") == "")
        .drop("rejection_reason")
        .dropDuplicates(["item_id"])
    )
    rejected = flagged.filter(F.col("rejection_reason") != "").select(
        "item_id",
        "item_name",
        "category",
        "list_price",
        "standard_cost",
        "is_active",
        "rejection_reason",
    )
    return valid, rejected


def clean_orders(
    df: DataFrame, valid_venue_ids: Sequence[str]
) -> tuple[DataFrame, DataFrame]:
    """Return (valid, rejected) orders with normalized channels/payment methods."""
    channel_map = _lookup_map(CHANNEL_MAP)
    payment_map = _lookup_map(PAYMENT_MAP)
    venue_ids = list(valid_venue_ids)

    base = (
        df.select(
            F.trim("order_id").alias("order_id"),
            F.trim("venue_id").alias("venue_id"),
            F.col("order_timestamp").cast("string").alias("order_timestamp_raw"),
            F.lower(F.trim("channel")).alias("channel_raw"),
            F.col("table_size").cast("int").alias("table_size"),
            F.trim("server_id").alias("server_id"),
            F.nullif(F.trim("customer_id"), F.lit("")).alias("customer_id"),
            F.lower(F.trim("payment_method")).alias("payment_method_raw"),
        )
        .withColumn(
            "order_ts",
            F.try_to_timestamp(
                F.col("order_timestamp_raw"), F.lit("yyyy-MM-dd'T'HH:mm:ss")
            ),
        )
        .withColumn("channel", channel_map[F.col("channel_raw")])
        .withColumn(
            "payment_method",
            F.coalesce(payment_map[F.col("payment_method_raw")], F.lit("Unknown")),
        )
    )

    reasons = F.array(
        F.when(F.col("order_id").isNull() | (F.col("order_id") == ""), F.lit("missing_order_id")),
        F.when(F.col("order_ts").isNull(), F.lit("invalid_timestamp")),
        F.when(F.col("channel").isNull(), F.lit("invalid_channel")),
        F.when(
            F.col("venue_id").isNull()
            | (F.col("venue_id") == "")
            | ~F.col("venue_id").isin(venue_ids),
            F.lit("unknown_venue"),
        ),
        F.when(
            F.col("table_size").isNull() | (F.col("table_size") <= 0),
            F.lit("invalid_table_size"),
        ),
    )
    flagged = base.withColumn("rejection_reason", _rejection_reason(reasons))

    valid = (
        flagged.filter(F.col("rejection_reason") == "")
        .dropDuplicates(["order_id"])
        .withColumn("order_date", F.to_date("order_ts"))
        .withColumn("order_year", F.year("order_ts"))
        .withColumn("order_month", F.month("order_ts"))
        .withColumn("order_hour", F.hour("order_ts"))
        .withColumn("day_of_week", F.date_format("order_ts", "EEEE"))
        .withColumn("day_of_week_num", F.pmod(F.dayofweek("order_ts") + 5, 7) + 1)
        .select(*VALID_ORDER_COLUMNS)
    )
    rejected = flagged.filter(F.col("rejection_reason") != "").select(
        "order_id",
        "venue_id",
        "order_timestamp_raw",
        "channel_raw",
        "table_size",
        "server_id",
        "customer_id",
        "payment_method_raw",
        "rejection_reason",
    )
    return valid, rejected


def clean_order_items(
    df: DataFrame,
    valid_orders: DataFrame,
    valid_item_ids: Sequence[str],
) -> tuple[DataFrame, DataFrame]:
    """Return (valid, rejected) order items after referential-integrity checks."""
    item_ids = list(valid_item_ids)

    base = df.select(
        F.trim("order_id").alias("order_id"),
        F.col("line_id").cast("int").alias("line_id"),
        F.trim("item_id").alias("item_id"),
        F.col("quantity").cast("int").alias("quantity"),
        F.col("unit_price").cast("double").alias("unit_price"),
        F.col("discount_pct").cast("double").alias("discount_pct"),
        F.upper(F.trim("status")).alias("status"),
    )
    orders_lookup = valid_orders.select(
        "order_id",
        "venue_id",
        "order_year",
        "order_month",
        "order_date",
    ).withColumn("_order_found", F.lit(True))

    joined = base.join(orders_lookup, on="order_id", how="left")

    reasons = F.array(
        F.when(F.col("order_id").isNull() | (F.col("order_id") == ""), F.lit("missing_order_id")),
        F.when(F.col("line_id").isNull() | (F.col("line_id") <= 0), F.lit("invalid_line_id")),
        F.when(F.col("item_id").isNull() | (F.col("item_id") == ""), F.lit("missing_item_id")),
        F.when(
            F.col("order_id").isNotNull()
            & (F.col("order_id") != "")
            & F.col("_order_found").isNull(),
            F.lit("order_not_valid"),
        ),
        F.when(
            F.col("item_id").isNotNull()
            & (F.col("item_id") != "")
            & ~F.col("item_id").isin(item_ids),
            F.lit("unknown_item"),
        ),
        F.when(
            F.coalesce(F.col("status"), F.lit("")) != F.lit("COMPLETED"),
            F.lit("non_completed_status"),
        ),
        F.when(
            F.col("quantity").isNull() | (F.col("quantity") <= 0),
            F.lit("invalid_quantity"),
        ),
        F.when(
            F.col("unit_price").isNull() | (F.col("unit_price") < 0),
            F.lit("invalid_price"),
        ),
        F.when(
            F.col("discount_pct").isNull()
            | (F.col("discount_pct") < 0)
            | (F.col("discount_pct") > 1),
            F.lit("invalid_discount"),
        ),
    )
    flagged = joined.withColumn("rejection_reason", _rejection_reason(reasons))

    valid = (
        flagged.filter(F.col("rejection_reason") == "")
        .dropDuplicates(["order_id", "line_id"])
        .select(*VALID_ITEM_COLUMNS)
    )
    rejected = flagged.filter(F.col("rejection_reason") != "").select(
        "order_id",
        "line_id",
        "item_id",
        "quantity",
        "unit_price",
        "discount_pct",
        "status",
        "rejection_reason",
    )
    return valid, rejected


def _read_bronze(spark: SparkSession, config: PipelineConfig, table: str) -> DataFrame:
    path = config.bronze_dir / table
    if not path.exists():
        raise FileNotFoundError(
            f"Missing bronze table {path}. Run the bronze layer before silver."
        )
    return read_table(spark, path, config)


def build_silver(
    spark: SparkSession,
    config: PipelineConfig | None = None,
) -> dict[str, int]:
    """Clean bronze tables and write silver + rejected datasets in the configured format."""
    config = config or get_config()

    venues = clean_venues(_read_bronze(spark, config, "venues")).cache()
    menu_valid, menu_rejected = clean_menu_items(_read_bronze(spark, config, "menu_items"))
    menu_valid = menu_valid.cache()

    valid_venue_ids = [row["venue_id"] for row in venues.select("venue_id").collect()]
    valid_item_ids = [row["item_id"] for row in menu_valid.select("item_id").collect()]

    orders_valid, orders_rejected = clean_orders(
        _read_bronze(spark, config, "orders"), valid_venue_ids
    )
    orders_valid = orders_valid.cache()
    order_items_valid, order_items_rejected = clean_order_items(
        _read_bronze(spark, config, "order_items"), orders_valid, valid_item_ids
    )

    counts = {
        "orders_valid": orders_valid.count(),
        "orders_rejected": orders_rejected.count(),
        "order_items_valid": order_items_valid.count(),
        "order_items_rejected": order_items_rejected.count(),
        "menu_items_valid": menu_valid.count(),
        "menu_items_rejected": menu_rejected.count(),
        "venues_valid": venues.count(),
    }

    merge_into_table(
        spark,
        orders_valid,
        config.silver_dir / "orders",
        config,
        keys=["order_id"],
        partition_by=["order_year", "order_month"],
    )
    merge_into_table(
        spark,
        order_items_valid,
        config.silver_dir / "order_items",
        config,
        keys=["order_id", "line_id"],
        partition_by=["order_year", "order_month"],
    )
    merge_into_table(
        spark, menu_valid, config.silver_dir / "menu_items", config, keys=["item_id"]
    )
    merge_into_table(spark, venues, config.silver_dir / "venues", config, keys=["venue_id"])

    write_table(orders_rejected, config.silver_dir / "_rejected" / "orders", config)
    write_table(order_items_rejected, config.silver_dir / "_rejected" / "order_items", config)

    config.silver_dir.mkdir(parents=True, exist_ok=True)
    (config.silver_dir / "_manifest.json").write_text(
        json.dumps({"counts": counts}, indent=2) + "\n", encoding="utf-8"
    )
    logger.info("Silver counts: %s", counts)

    orders_valid.unpersist()
    menu_valid.unpersist()
    venues.unpersist()
    return counts
