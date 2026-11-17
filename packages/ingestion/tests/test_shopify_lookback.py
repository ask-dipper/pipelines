"""A lookback that compares first: it lists each order's ID and change time,
and reads in full only the orders raw lacks or holds at an older one."""

from __future__ import annotations

from datetime import datetime
from pathlib import Path

from analytics_client_config import Lookback

from analytics_ingestion.shopify.source import OrdersRun, RunReport, load_orders
from tests.duckdb_reads import coverage
from tests.no_sleep import no_sleep
from tests.shopify_fakes import FakeShop, at, order
from tests.test_shopify_source import END, START, isolated, rows, run

LATER = at("2026-10-01T02:00:00Z")


def lookback(
    root: Path,
    shop: FakeShop,
    mode: Lookback = "compare",
    start: datetime = START,
    end: datetime = LATER,
) -> RunReport:
    shop.calls.clear()
    return load_orders(
        isolated(root),
        OrdersRun(f"lookback-{end:%H%M}", "lookback", start, end, 1),
        transport=shop,
        sleeper=no_sleep,
        lookback=mode,
    )


def loaded(root: Path) -> list[tuple[object, ...]]:
    return rows(root, "select order_id, name from {s}.orders order by order_id")


def seeded(root: Path) -> FakeShop:
    """Three orders loaded by a refresh that read up to 01:00."""
    shop = FakeShop()
    for number in (1, 2, 3):
        shop.add(order(number, updated=f"2026-10-01T00:{number}0:00Z"))
    _ = run(root, shop, kind="refresh")
    return shop


def test_only_orders_raw_lacks_or_holds_older_are_read(tmp_path: Path) -> None:
    """Both changes reached Shopify's search after the refresh read past them."""
    shop = seeded(tmp_path)
    edited = order(2, updated="2026-10-01T00:45:00Z")
    edited["name"] = "#2-edited"
    shop.add(edited)
    shop.add(order(4, updated="2026-10-01T00:50:00Z"))

    report = lookback(tmp_path, shop)

    assert (report.listed, report.records) == (4, 2)
    assert shop.calls.count("versions_page") == 1
    assert shop.calls.count("orders_page") == 1
    assert loaded(tmp_path) == [
        ("gid://shopify/Order/1", "#1"),
        ("gid://shopify/Order/2", "#2-edited"),
        ("gid://shopify/Order/3", "#3"),
        ("gid://shopify/Order/4", "#4"),
    ]
    assert rows(
        tmp_path,
        "select order_id from {s}.orders where _extraction_kind = 'lookback' "
        "order by order_id",
    ) == [("gid://shopify/Order/2",), ("gid://shopify/Order/4",)]


def test_nothing_missing_reads_no_order_but_records_the_window(
    tmp_path: Path,
) -> None:
    shop = seeded(tmp_path)

    report = lookback(tmp_path, shop)

    assert (report.listed, report.records) == (3, 0)
    assert "orders_page" not in shop.calls
    assert rows(
        tmp_path,
        "select kind, window_field, orders_observed from {s}.ingestion_batches "
        "where kind = 'lookback'",
    ) == [("lookback", "updated_at", 0)]


def test_an_order_raw_holds_at_a_newer_time_is_left_alone(tmp_path: Path) -> None:
    """The listing can be older than raw; an older version never replaces it."""
    shop = seeded(tmp_path)
    shop.add(order(3, updated="2026-10-01T00:25:00Z"))

    report = lookback(tmp_path, shop)

    assert (report.listed, report.records) == (3, 0)


def test_the_refresh_cursor_stays_where_the_refresh_left_it(tmp_path: Path) -> None:
    shop = seeded(tmp_path)
    shop.add(order(4, updated="2026-10-01T00:50:00Z"))
    _ = lookback(tmp_path, shop)

    report = run(tmp_path, shop, kind="refresh", end=LATER)

    # Two minutes before the last order the refresh itself loaded, not order 4.
    assert report.window_start == at("2026-10-01T00:28:00Z")


def test_a_lookback_that_rereads_lists_nothing(tmp_path: Path) -> None:
    """The default: every order changed in the window is read in full."""
    shop = seeded(tmp_path)

    report = lookback(tmp_path, shop, mode="reread")

    assert "versions_page" not in shop.calls
    assert (report.listed, report.records) == (None, 3)


def test_the_listing_reads_every_page_and_only_the_window(tmp_path: Path) -> None:
    shop = FakeShop()
    for number in range(1, 252):
        shop.add(order(number, updated="2026-10-01T00:30:00Z"))
    shop.add(order(999, updated="2026-10-01T03:00:00Z"))

    report = lookback(tmp_path, shop)

    assert shop.calls.count("versions_page") == 2
    assert (report.listed, report.records) == (251, 251)


def test_an_order_deleted_after_the_listing_is_absent(tmp_path: Path) -> None:
    shop = seeded(tmp_path)
    shop.add(order(4, updated="2026-10-01T00:50:00Z"))

    def delete(found: FakeShop) -> None:
        del found.orders["gid://shopify/Order/4"]

    shop.on_versions_page = delete

    report = lookback(tmp_path, shop)

    assert (report.listed, report.records) == (4, 0)
    assert len(loaded(tmp_path)) == 3


def test_a_comparing_lookback_publishes_no_coverage(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, updated="2026-10-01T00:10:00Z"))

    _ = lookback(tmp_path, shop, end=END)

    assert coverage(tmp_path / "shopify_orders.duckdb") == {}
