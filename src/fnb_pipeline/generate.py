"""Deterministic synthetic POS data generator for a multi-venue F&B group.

Generates ``venues.csv``, ``menu_items.csv``, ``orders.csv`` and ``order_items.csv`` under
``data/raw``. The data intentionally contains realistic quality issues (duplicate rows,
voided/refunded lines, malformed timestamps, unknown keys, messy casing/whitespace) so the
silver layer has meaningful cleaning, deduplication and quarantine work to do.
"""

from __future__ import annotations

import csv
import json
import random
from dataclasses import asdict, dataclass
from datetime import date, datetime, time, timedelta
from pathlib import Path

VENUES: list[dict[str, object]] = [
    {
        "venue_id": "V01",
        "venue_name": "Harbour Bar",
        "city": "Dublin",
        "seating_capacity": 80,
        "opened_date": "2019-03-15",
    },
    {
        "venue_id": "V02",
        "venue_name": "Anatolia Kitchen",
        "city": "Ankara",
        "seating_capacity": 120,
        "opened_date": "2021-06-01",
    },
    {
        "venue_id": "V03",
        "venue_name": "Rooftop 33",
        "city": "Istanbul",
        "seating_capacity": 60,
        "opened_date": "2022-09-10",
    },
]

VENUE_IDS = [str(v["venue_id"]) for v in VENUES]
VENUE_ORDER_WEIGHTS = [0.38, 0.40, 0.22]

# Multipliers applied to menu item base weights so each venue has its own personality.
VENUE_CATEGORY_MULTIPLIERS: dict[str, dict[str, float]] = {
    "V01": {
        "Cocktails": 1.4,
        "Beer": 1.7,
        "Wine": 0.9,
        "Spirits": 1.2,
        "Soft Drinks": 0.8,
        "Starters": 0.8,
        "Mains": 0.6,
        "Desserts": 0.5,
    },
    "V02": {
        "Cocktails": 0.8,
        "Beer": 0.8,
        "Wine": 1.0,
        "Spirits": 0.8,
        "Soft Drinks": 1.0,
        "Starters": 1.4,
        "Mains": 1.8,
        "Desserts": 1.3,
    },
    "V03": {
        "Cocktails": 1.5,
        "Beer": 0.8,
        "Wine": 1.4,
        "Spirits": 1.0,
        "Soft Drinks": 0.9,
        "Starters": 1.2,
        "Mains": 1.0,
        "Desserts": 0.9,
    },
}

SERVERS_BY_VENUE: dict[str, list[str]] = {
    "V01": [f"V01-S{i:02d}" for i in range(1, 7)],
    "V02": [f"V02-S{i:02d}" for i in range(1, 9)],
    "V03": [f"V03-S{i:02d}" for i in range(1, 6)],
}

BEVERAGE_CATEGORIES = {"Cocktails", "Beer", "Wine", "Spirits", "Soft Drinks"}

# Weights encode the classic menu-engineering archetypes:
# high popularity/high margin (Star), high popularity/low margin (Plowhorse),
# low popularity/high margin (Puzzle), low popularity/low margin (Dog).
MENU_ITEMS: list[dict[str, object]] = [
    ("M01", "Signature Negroni", "Cocktails", 14.0, 3.6, 4, 2.2),
    ("M02", "Espresso Martini", "Cocktails", 13.0, 3.2, 5, 1.9),
    ("M03", "Passionfruit Spritz", "Cocktails", 12.0, 3.0, 3, 1.5),
    ("M04", "Old Fashioned", "Cocktails", 15.0, 3.8, 4, 1.0),
    ("M05", "Truffle Honey Sour", "Cocktails", 17.0, 4.5, 6, 0.18),
    ("M06", "Draft Lager", "Beer", 6.5, 3.8, 1, 3.2),
    ("M07", "IPA Pint", "Beer", 8.0, 3.2, 1, 1.4),
    ("M08", "Stout Pint", "Beer", 7.5, 3.1, 1, 1.5),
    ("M09", "Craft Pilsner", "Beer", 7.8, 3.0, 1, 1.0),
    ("M10", "House Red Glass", "Wine", 8.5, 2.8, 1, 1.4),
    ("M11", "House White Glass", "Wine", 8.5, 2.7, 1, 1.3),
    ("M12", "Prosecco Glass", "Wine", 9.5, 3.3, 2, 0.9),
    ("M13", "Reserve Malbec", "Wine", 14.0, 5.6, 2, 0.5),
    ("M14", "Single Malt", "Spirits", 13.0, 4.2, 1, 0.8),
    ("M15", "Premium Gin Tonic", "Spirits", 12.0, 3.4, 3, 1.0),
    ("M16", "Aged Rum", "Spirits", 12.5, 4.0, 1, 0.6),
    ("M17", "Sparkling Water", "Soft Drinks", 4.0, 0.8, 1, 1.1),
    ("M18", "Homemade Lemonade", "Soft Drinks", 5.5, 1.2, 2, 1.3),
    ("M19", "Turkish Tea", "Soft Drinks", 3.0, 0.4, 2, 1.2),
    ("M20", "Filter Coffee", "Soft Drinks", 4.5, 0.9, 3, 1.1),
    ("M21", "Crispy Calamari", "Starters", 11.0, 4.0, 9, 1.0),
    ("M22", "Hummus & Flatbread", "Starters", 9.0, 2.3, 5, 1.1),
    ("M23", "Truffle Fries", "Starters", 8.5, 2.6, 6, 1.2),
    ("M24", "House Nachos", "Starters", 10.0, 6.5, 7, 0.12),
    ("M25", "Smash Burger", "Mains", 16.0, 5.6, 12, 1.5),
    ("M26", "Grilled Sea Bass", "Mains", 24.0, 8.2, 16, 0.9),
    ("M27", "Lamb Shank", "Mains", 27.0, 9.5, 22, 0.8),
    ("M28", "Mushroom Risotto", "Mains", 18.0, 4.2, 14, 1.0),
    ("M29", "Ribeye Steak", "Mains", 34.0, 15.5, 20, 0.55),
    ("M30", "Chicken Schnitzel", "Mains", 19.0, 5.8, 15, 0.7),
    ("M31", "Chocolate Fondant", "Desserts", 9.5, 2.8, 8, 0.8),
    ("M32", "Cheesecake", "Desserts", 8.5, 2.5, 4, 0.7),
]

HOURS = [11, 12, 13, 14, 15, 16, 17, 18, 19, 20, 21, 22, 23]
HOUR_WEIGHTS = [0.2, 0.7, 0.85, 0.55, 0.25, 0.25, 0.45, 0.8, 1.15, 1.25, 1.1, 0.9, 0.55]
DAY_WEIGHTS = [0.85, 0.85, 0.9, 1.0, 1.35, 1.5, 1.05]  # Monday .. Sunday

CHANNELS = ["Dine-in", "Takeaway", "Delivery"]
CHANNEL_WEIGHTS = [0.78, 0.13, 0.09]
PAYMENT_METHODS = ["Card", "Cash", "Online"]
PAYMENT_WEIGHTS = [0.55, 0.25, 0.20]
TABLE_SIZES = [1, 2, 3, 4, 5, 6]
TABLE_SIZE_WEIGHTS = [0.12, 0.38, 0.22, 0.16, 0.07, 0.05]
LINE_COUNTS = [1, 2, 3, 4, 5, 6]
LINE_COUNT_WEIGHTS = [0.25, 0.30, 0.22, 0.13, 0.06, 0.04]
QUANTITIES = [1, 2, 3]
QUANTITY_WEIGHTS = [0.72, 0.22, 0.06]
DISCOUNT_OPTIONS = [0.0, 0.05, 0.10, 0.15]
DISCOUNT_WEIGHTS = [0.88, 0.06, 0.04, 0.02]
LOYALTY_RATE = 0.35
CUSTOMER_COUNT = 2000


@dataclass(frozen=True)
class GenerationSummary:
    """Counts and parameters from a generator run."""

    seed: int
    start_date: str
    days: int
    orders_requested: int
    orders_rows: int
    order_items_rows: int
    venues: int
    menu_items: int
    injected: dict[str, int]

    def to_dict(self) -> dict[str, object]:
        return asdict(self)


@dataclass(frozen=True)
class _Item:
    item_id: str
    item_name: str
    category: str
    list_price: float
    standard_cost: float
    prep_minutes: int
    base_weight: float


ITEMS = [
    _Item(item_id, name, category, price, cost, prep, weight)
    for item_id, name, category, price, cost, prep, weight in MENU_ITEMS
]

ORDERS_HEADER = [
    "order_id",
    "venue_id",
    "order_timestamp",
    "channel",
    "table_size",
    "server_id",
    "customer_id",
    "payment_method",
]
ORDER_ITEMS_HEADER = [
    "order_id",
    "line_id",
    "item_id",
    "quantity",
    "unit_price",
    "discount_pct",
    "status",
]
MENU_HEADER = [
    "item_id",
    "item_name",
    "category",
    "list_price",
    "standard_cost",
    "prep_minutes",
    "is_active",
]
VENUES_HEADER = ["venue_id", "venue_name", "city", "seating_capacity", "opened_date"]


def _write_csv(path: Path, header: list[str], rows: list[list[object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.writer(handle)
        writer.writerow(header)
        writer.writerows(rows)


def _venue_menus(rng: random.Random) -> dict[str, tuple[list[_Item], list[float]]]:
    """Return per-venue item lists with deterministic cumulative selection weights."""
    menus: dict[str, tuple[list[_Item], list[float]]] = {}
    for venue_id in VENUE_IDS:
        multipliers = VENUE_CATEGORY_MULTIPLIERS[venue_id]
        items: list[_Item] = []
        weights: list[float] = []
        for item in ITEMS:
            # Small deterministic per-venue jitter keeps venue menus from being identical.
            jitter = 0.9 + rng.random() * 0.2
            weight = item.base_weight * multipliers.get(item.category, 1.0) * jitter
            items.append(item)
            weights.append(max(weight, 0.001))
        total = sum(weights)
        cumulative = []
        running = 0.0
        for weight in weights:
            running += weight / total
            cumulative.append(running)
        cumulative[-1] = 1.0
        menus[venue_id] = (items, cumulative)
    return menus


def generate_raw_data(
    raw_dir: str | Path,
    *,
    n_orders: int = 50_000,
    days: int = 90,
    seed: int = 42,
    start_date: str | date = "2026-09-01",
) -> GenerationSummary:
    """Generate synthetic POS CSV files plus a manifest under ``raw_dir``."""
    if n_orders < 1:
        raise ValueError("n_orders must be at least 1")
    if days < 1:
        raise ValueError("days must be at least 1")
    if isinstance(start_date, str):
        start = date.fromisoformat(start_date)
    else:
        start = start_date

    raw_dir = Path(raw_dir)
    raw_dir.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    menus = _venue_menus(rng)

    jitter_rng = random.Random(seed + 101)
    venue_weights = [w * jitter_rng.uniform(0.94, 1.06) for w in VENUE_ORDER_WEIGHTS]
    customer_ids = [f"CUST-{i:04d}" for i in range(1, CUSTOMER_COUNT + 1)]
    customers = [
        rng.choice(customer_ids) if rng.random() < LOYALTY_RATE else ""
        for _ in range(n_orders)
    ]

    trend = [1.0 + 0.25 * (index / max(days - 1, 1)) for index in range(days)]
    day_weights = []
    for index in range(days):
        weekday = (start + timedelta(days=index)).weekday()
        day_weights.append(DAY_WEIGHTS[weekday] * trend[index])
    day_picks = rng.choices(range(days), weights=day_weights, k=n_orders)

    venue_picks = rng.choices(VENUE_IDS, weights=venue_weights, k=n_orders)
    hour_picks = rng.choices(HOURS, weights=HOUR_WEIGHTS, k=n_orders)
    minute_picks = [rng.randrange(60) for _ in range(n_orders)]
    second_picks = [rng.randrange(60) for _ in range(n_orders)]
    channel_picks = rng.choices(CHANNELS, weights=CHANNEL_WEIGHTS, k=n_orders)
    payment_picks = rng.choices(PAYMENT_METHODS, weights=PAYMENT_WEIGHTS, k=n_orders)
    table_picks = rng.choices(TABLE_SIZES, weights=TABLE_SIZE_WEIGHTS, k=n_orders)
    line_count_picks = rng.choices(LINE_COUNTS, weights=LINE_COUNT_WEIGHTS, k=n_orders)
    quantity_picks = rng.choices(QUANTITIES, weights=QUANTITY_WEIGHTS, k=n_orders)

    orders: list[list[object]] = []
    order_items: list[list[object]] = []

    for index in range(n_orders):
        order_id = f"ORD-{index + 1:07d}"
        venue_id = venue_picks[index]
        order_day = start + timedelta(days=day_picks[index])
        hour = hour_picks[index]
        timestamp = datetime.combine(
            order_day, time(hour, minute_picks[index], second_picks[index])
        )
        channel = channel_picks[index]
        table_size = table_picks[index] if channel == "Dine-in" else 1
        server_id = rng.choice(SERVERS_BY_VENUE[venue_id])

        orders.append(
            [
                order_id,
                venue_id,
                timestamp.strftime("%Y-%m-%dT%H:%M:%S"),
                channel,
                table_size,
                server_id,
                customers[index],
                payment_picks[index],
            ]
        )

        items, cumulative_weights = menus[venue_id]
        line_count = line_count_picks[index]
        chosen = rng.choices(items, cum_weights=cumulative_weights, k=line_count)
        happy_hour = timestamp.weekday() < 5 and 17 <= hour <= 19

        for line_number, item in enumerate(chosen, start=1):
            quantity = quantity_picks[rng.randrange(n_orders)]
            if happy_hour and item.category in BEVERAGE_CATEGORIES:
                discount_pct = 0.20
            else:
                discount_pct = rng.choices(
                    DISCOUNT_OPTIONS, weights=DISCOUNT_WEIGHTS, k=1
                )[0]
            order_items.append(
                [
                    order_id,
                    line_number,
                    item.item_id,
                    quantity,
                    round(item.list_price, 2),
                    discount_pct,
                    "COMPLETED",
                ]
            )

    injected: dict[str, int] = {}

    # --- 1) Messy but recoverable values: casing/whitespace variants -------------------
    n_messy_orders = max(1, round(n_orders * 0.01))
    for idx in rng.sample(range(len(orders)), k=min(n_messy_orders, len(orders))):
        raw_channel = str(orders[idx][3])
        variant = raw_channel.upper() if idx % 2 == 0 else f" {raw_channel.lower()} "
        orders[idx][3] = variant
    n_messy_items = max(1, round(len(order_items) * 0.01))
    for idx in rng.sample(range(len(order_items)), k=min(n_messy_items, len(order_items))):
        variant = " completed " if idx % 2 == 0 else "Completed"
        order_items[idx][6] = variant

    # --- 2) Non-completed lines: VOID and REFUND (negative quantity) -------------------
    n_void = max(1, round(len(order_items) * 0.004))
    n_refund = max(1, round(len(order_items) * 0.002))
    for idx in rng.sample(range(len(order_items)), k=min(n_void + n_refund, len(order_items))):
        if idx % 3 == 0:
            order_items[idx][6] = "REFUND"
            order_items[idx][3] = -abs(int(order_items[idx][3]))
        else:
            order_items[idx][6] = "VOID"
    injected["non_completed_items"] = n_void + n_refund

    # --- 3) Malformed order rows: bad timestamp, unknown venue, unknown channel -------
    n_bad_orders = max(1, round(n_orders * 0.0004))
    invalid_orders = 0
    for issue_index in range(n_bad_orders):
        for issue in ("timestamp", "venue", "channel"):
            base = list(rng.choice(orders))
            base[0] = f"BAD-{issue_index + 1:04d}-{issue}"
            if issue == "timestamp":
                base[2] = "not-a-timestamp"
            elif issue == "venue":
                base[1] = "V99"
            else:
                base[3] = "Carrier Pigeon"
            orders.append(base)
            invalid_orders += 1
    injected["invalid_orders"] = invalid_orders

    # --- 4) Malformed order item rows --------------------------------------------------
    n_bad_items = max(1, round(len(order_items) * 0.0005))
    invalid_items = 0
    for _ in range(n_bad_items):
        for issue in ("unknown_item", "zero_quantity", "missing_order", "bad_discount"):
            base = list(rng.choice(order_items))
            if issue == "unknown_item":
                base[2] = "ITEM-999"
            elif issue == "zero_quantity":
                base[3] = 0
                base[6] = "COMPLETED"
            elif issue == "missing_order":
                base[0] = ""
                base[6] = "COMPLETED"
            else:
                base[5] = 1.5
                base[6] = "COMPLETED"
            order_items.append(base)
            invalid_items += 1
    injected["malformed_order_items"] = invalid_items

    # --- 5) Exact duplicate rows (physical duplicates from POS exports) ----------------
    n_dup_orders = max(1, round(n_orders * 0.005))
    for row in rng.sample(orders, k=min(n_dup_orders, len(orders))):
        orders.append(list(row))
    injected["duplicate_orders"] = n_dup_orders

    n_dup_items = max(1, round(len(order_items) * 0.01))
    for row in rng.sample(order_items, k=min(n_dup_items, len(order_items))):
        order_items.append(list(row))
    injected["duplicate_order_items"] = n_dup_items

    menu_rows = [
        [item.item_id, item.item_name, item.category, item.list_price, item.standard_cost,
         item.prep_minutes, True]
        for item in ITEMS
    ]
    venue_rows = [
        [v["venue_id"], v["venue_name"], v["city"], v["seating_capacity"], v["opened_date"]]
        for v in VENUES
    ]

    _write_csv(raw_dir / "venues.csv", VENUES_HEADER, venue_rows)
    _write_csv(raw_dir / "menu_items.csv", MENU_HEADER, menu_rows)
    _write_csv(raw_dir / "orders.csv", ORDERS_HEADER, orders)
    _write_csv(raw_dir / "order_items.csv", ORDER_ITEMS_HEADER, order_items)

    summary = GenerationSummary(
        seed=seed,
        start_date=start.isoformat(),
        days=days,
        orders_requested=n_orders,
        orders_rows=len(orders),
        order_items_rows=len(order_items),
        venues=len(VENUES),
        menu_items=len(ITEMS),
        injected=injected,
    )
    (raw_dir / "_manifest.json").write_text(
        json.dumps(summary.to_dict(), indent=2) + "\n", encoding="utf-8"
    )
    return summary
