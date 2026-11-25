"""Each Shopify source publishes how far its raw data is complete."""

from __future__ import annotations

from datetime import timedelta
from pathlib import Path

from analytics_ingestion.shopify.pipeline import LAG_SECONDS
from tests import (
    test_inventory_source,
    test_shopify_source,
)
from tests.duckdb_reads import coverage
from tests.shopify_fakes import FakeShop, at, money, order

END = at("2026-10-01T01:00:00Z")
LATER = at("2026-10-01T02:00:00Z")
LAG = timedelta(seconds=LAG_SECONDS)


def test_an_orders_refresh_publishes_its_end_less_the_lag(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, created="2026-10-01T00:10:00Z"))

    _ = test_shopify_source.run(tmp_path, shop, kind="refresh")
    assert coverage(tmp_path / "shopify_orders.duckdb") == {"shopify.orders": END - LAG}

    _ = test_shopify_source.run(tmp_path, shop, kind="refresh", end=LATER)
    assert coverage(tmp_path / "shopify_orders.duckdb") == {
        "shopify.orders": LATER - LAG
    }


def test_an_orders_lookback_publishes_nothing(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, created="2026-10-01T00:10:00Z"))

    _ = test_shopify_source.run(tmp_path, shop, kind="lookback")

    assert coverage(tmp_path / "shopify_orders.duckdb") == {}


def test_a_rejected_order_does_not_hold_orders_back(tmp_path: Path) -> None:
    shop = FakeShop()
    bad = order(1, created="2026-10-01T00:10:00Z", updated="2026-10-01T00:20:00Z")
    bad["totalPriceSet"] = money("not-a-number")
    shop.add(bad)
    shop.add(order(2, created="2026-10-01T00:30:00Z"))

    report = test_shopify_source.run(tmp_path, shop, kind="refresh")

    assert report.open_rejects == 1
    assert coverage(tmp_path / "shopify_orders.duckdb") == {"shopify.orders": END - LAG}


def test_an_inventory_sweep_publishes(tmp_path: Path) -> None:
    _ = test_inventory_source.run(tmp_path, test_inventory_source.shop())

    assert coverage(tmp_path / "shopify_inventory.duckdb") == {
        "shopify.inventory": test_inventory_source.END - LAG
    }
