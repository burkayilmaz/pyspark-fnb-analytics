from __future__ import annotations

import csv
import json
from pathlib import Path

import pytest

from fnb_pipeline.generate import ITEMS, MENU_HEADER, VENUES, generate_raw_data


def read_csv(path: Path) -> list[dict[str, str]]:
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def test_generate_writes_expected_files_and_manifest(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    summary = generate_raw_data(raw_dir, n_orders=800, days=10, seed=7)

    for name in ("venues.csv", "menu_items.csv", "orders.csv", "order_items.csv", "_manifest.json"):
        assert (raw_dir / name).exists(), name

    assert summary.venues == len(VENUES) == 3
    assert summary.menu_items == len(ITEMS) == 32
    assert summary.start_date == "2026-09-01"
    assert summary.orders_rows == len(read_csv(raw_dir / "orders.csv"))
    assert summary.order_items_rows == len(read_csv(raw_dir / "order_items.csv"))
    assert len(read_csv(raw_dir / "menu_items.csv")) == 32
    assert len(read_csv(raw_dir / "venues.csv")) == 3

    manifest = json.loads((raw_dir / "_manifest.json").read_text())
    assert manifest == summary.to_dict()

    with (raw_dir / "menu_items.csv").open(newline="", encoding="utf-8") as handle:
        assert next(csv.reader(handle)) == MENU_HEADER


def test_generate_is_deterministic_for_same_seed(tmp_path: Path) -> None:
    first = tmp_path / "first"
    second = tmp_path / "second"
    third = tmp_path / "third"

    generate_raw_data(first, n_orders=500, days=7, seed=42)
    generate_raw_data(second, n_orders=500, days=7, seed=42)
    generate_raw_data(third, n_orders=500, days=7, seed=43)

    for name in (
        "venues.csv",
        "menu_items.csv",
        "orders.csv",
        "order_items.csv",
        "_manifest.json",
    ):
        assert (first / name).read_bytes() == (second / name).read_bytes(), name

    assert (first / "orders.csv").read_bytes() != (third / "orders.csv").read_bytes()
    assert (first / "order_items.csv").read_bytes() != (third / "order_items.csv").read_bytes()


def test_generate_injects_realistic_quality_issues(tmp_path: Path) -> None:
    raw_dir = tmp_path / "raw"
    generate_raw_data(raw_dir, n_orders=1000, days=14, seed=7)
    orders = read_csv(raw_dir / "orders.csv")
    items = read_csv(raw_dir / "order_items.csv")

    order_ids = [row["order_id"] for row in orders]
    assert len(order_ids) > len(set(order_ids))  # exact duplicate orders
    assert any(row["order_timestamp"] == "not-a-timestamp" for row in orders)
    assert any(row["venue_id"] == "V99" for row in orders)
    assert any(row["channel"] == "Carrier Pigeon" for row in orders)
    assert any(
        row["channel"] != row["channel"].strip() or row["channel"].isupper() for row in orders
    )

    statuses = {row["status"].strip().upper() for row in items}
    assert "VOID" in statuses
    assert "REFUND" in statuses
    assert any(int(row["quantity"]) < 0 for row in items)
    assert any(row["item_id"] == "ITEM-999" for row in items)
    assert any(row["order_id"] == "" for row in items)
    assert any(float(row["discount_pct"]) > 1 for row in items)
    assert any(int(row["quantity"]) == 0 for row in items)

    raw_signatures = [tuple(row.values()) for row in items]
    assert len(raw_signatures) > len(set(raw_signatures))  # exact duplicate item rows


def test_generate_validates_inputs(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="n_orders"):
        generate_raw_data(tmp_path / "a", n_orders=0)
    with pytest.raises(ValueError, match="days"):
        generate_raw_data(tmp_path / "b", days=0)
