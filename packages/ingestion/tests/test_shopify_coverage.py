"""Each Shopify source publishes how far its raw data is complete."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from analytics_ingestion.shopify.pipeline import LAG_SECONDS
from analytics_ingestion.shopify.report_source import ReportRun, load_report
from analytics_ingestion.shopify.reports import ReportKind
from tests import (
    test_customer_source,
    test_discount_source,
    test_inventory_source,
    test_product_source,
    test_report_source,
    test_shopify_source,
)
from tests.customer_fakes import FakeCustomerShop, customer
from tests.discount_fakes import FakeDiscountShop, basic_code, code
from tests.duckdb_reads import coverage
from tests.product_fakes import FakeCatalogShop, collection, product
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


def test_a_customers_refresh_publishes(tmp_path: Path) -> None:
    shop = FakeCustomerShop()
    shop.add(customer(1, updated="2026-10-01T00:10:00Z"))

    _ = test_customer_source.run(tmp_path, shop, "refresh", "run-1")

    assert coverage(tmp_path / "shopify_customers.duckdb") == {
        "shopify.customers": END - LAG
    }


def test_products_publish_once_for_products_and_collections(tmp_path: Path) -> None:
    shop = FakeCatalogShop()
    shop.add(product(1))
    shop.add(collection(7, products=[1]))

    _ = test_product_source.run(tmp_path, shop, kind="reextract")
    assert coverage(tmp_path / "shopify_products.duckdb") == {}

    _ = test_product_source.run(tmp_path, shop, kind="refresh", run_id="run-2")
    assert coverage(tmp_path / "shopify_products.duckdb") == {
        "shopify.products": END - LAG
    }


def test_an_inventory_sweep_publishes(tmp_path: Path) -> None:
    _ = test_inventory_source.run(tmp_path, test_inventory_source.shop())

    assert coverage(tmp_path / "shopify_inventory.duckdb") == {
        "shopify.inventory": test_inventory_source.END - LAG
    }


def test_a_discounts_refresh_publishes_for_discounts_and_codes(tmp_path: Path) -> None:
    shop = FakeDiscountShop()
    shop.add(basic_code(1, codes=[code(1)]))

    _ = test_discount_source.run(tmp_path, shop, kind="refresh")

    assert coverage(tmp_path / "shopify_discounts.duckdb") == {
        "shopify.discounts": END - LAG
    }


def sessions(root: Path, kind: ReportKind = "sessions") -> dict[str, datetime]:
    return coverage(root / f"shopify_{kind}" / f"shopify_{kind}.duckdb")


def test_a_report_is_complete_only_up_to_its_oldest_missing_day(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A refresh loads yesterday, today and one missing day; the days it has
    not reached may hold anything."""
    test_report_source.Reports().install(monkeypatch)
    end = test_report_source.END
    run = ReportRun("refresh", end, start=datetime(2026, 10, 10, 7, tzinfo=UTC))
    settings = test_report_source.settings(tmp_path)

    # Loads October 10, 13 and 14; the 11th and 12th are still missing.
    _ = load_report(settings, "sessions", run)
    assert sessions(tmp_path) == {"shopify.sessions": at("2026-10-11T07:00:00Z")}

    _ = load_report(settings, "sessions", run)
    assert sessions(tmp_path) == {"shopify.sessions": at("2026-10-12T07:00:00Z")}

    # With every closed day loaded, the report is complete until the run's end.
    _ = load_report(settings, "sessions", run)
    assert sessions(tmp_path) == {"shopify.sessions": end}


def test_a_single_report_day_publishes_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_report_source.Reports().install(monkeypatch)

    test_report_source.load(tmp_path)

    assert sessions(tmp_path) == {}


def test_landing_pages_publish_under_their_own_name(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_report_source.Reports("landing_pages").install(monkeypatch)
    end = test_report_source.END
    run = ReportRun("refresh", end, start=end - timedelta(hours=1))

    _ = load_report(
        test_report_source.settings(tmp_path, "landing_pages"), "landing_pages", run
    )

    assert sessions(tmp_path, "landing_pages") == {"shopify.landing_pages": end}


def test_costs_publish_as_shopify_costs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    test_report_source.Reports("costs").install(monkeypatch)
    end = test_report_source.END
    run = ReportRun("refresh", end, start=end - timedelta(hours=1))

    _ = load_report(test_report_source.settings(tmp_path, "costs"), "costs", run)

    assert sessions(tmp_path, "costs") == {"shopify.costs": end}


def test_inventory_history_publishes_as_shopify_inventory_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    kind = "inventory_history"
    test_report_source.Reports(kind).install(monkeypatch)
    end = test_report_source.END
    run = ReportRun("refresh", end, start=end - timedelta(hours=1))

    _ = load_report(test_report_source.settings(tmp_path, kind), kind, run)

    assert sessions(tmp_path, kind) == {"shopify.inventory_history": end}
