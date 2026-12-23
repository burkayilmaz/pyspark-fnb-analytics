"""Explicit schemas for raw POS CSV files.

Timestamps stay as strings in bronze so malformed values are not silently coerced; the silver
layer parses them and quarantines invalid rows.
"""

from __future__ import annotations

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), True),
        StructField("venue_id", StringType(), True),
        StructField("order_timestamp", StringType(), True),
        StructField("channel", StringType(), True),
        StructField("table_size", IntegerType(), True),
        StructField("server_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("payment_method", StringType(), True),
    ]
)

ORDER_ITEMS_SCHEMA = StructType(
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

MENU_ITEMS_SCHEMA = StructType(
    [
        StructField("item_id", StringType(), True),
        StructField("item_name", StringType(), True),
        StructField("category", StringType(), True),
        StructField("list_price", DoubleType(), True),
        StructField("standard_cost", DoubleType(), True),
        StructField("prep_minutes", IntegerType(), True),
        StructField("is_active", BooleanType(), True),
    ]
)

VENUES_SCHEMA = StructType(
    [
        StructField("venue_id", StringType(), True),
        StructField("venue_name", StringType(), True),
        StructField("city", StringType(), True),
        StructField("seating_capacity", IntegerType(), True),
        StructField("opened_date", StringType(), True),
    ]
)

# table name -> (schema, source CSV file)
RAW_TABLES: dict[str, tuple[StructType, str]] = {
    "orders": (ORDERS_SCHEMA, "orders.csv"),
    "order_items": (ORDER_ITEMS_SCHEMA, "order_items.csv"),
    "menu_items": (MENU_ITEMS_SCHEMA, "menu_items.csv"),
    "venues": (VENUES_SCHEMA, "venues.csv"),
}
