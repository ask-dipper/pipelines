"""Offline tests for the dlt-native orders source (ADR 0024, stage 1)."""

from __future__ import annotations

import dataclasses
from collections.abc import Iterator
from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path

import pytest

from analytics_ingestion.shopify import source
from analytics_ingestion.shopify.client import Budget, ExecutionLimits, ShopifyClient
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.jsonvalue import JsonObject, objects
from analytics_ingestion.shopify.load_cycle import Window, connect
from analytics_ingestion.shopify.model import NESTED_TABLES
from analytics_ingestion.shopify.queries import PAGE_SIZE, WindowField
from analytics_ingestion.shopify.settings import Settings
from analytics_ingestion.shopify.source import (
    PIECE_ORDERS,
    READER_LIMITS,
    REJECTS_TABLE,
    OrdersReader,
    OrdersRun,
    PageReader,
    RunReport,
    balanced,
    build_pipeline,
    load_orders,
    slices,
)
from tests.duckdb_reads import raw_rows
from tests.no_sleep import no_sleep
from tests.shopify_fakes import (
    SHOP,
    FakeShop,
    at,
    line,
    money,
    order,
    refund,
    settings,
)
from tests.test_shopify_economics import rich_shop, shipping

START = at("2026-10-01T00:00:00Z")
END = at("2026-10-01T01:00:00Z")
SCHEMA = "shopify_orders_dlt_raw"


def isolated(root: Path) -> Settings:
    return dataclasses.replace(settings(root), dataset=SCHEMA.upper())


def run(
    root: Path,
    shop: FakeShop,
    kind: str = "lookback",
    start: datetime = START,
    end: datetime = END,
    workers: int = 1,
) -> RunReport:
    return load_orders(
        isolated(root),
        OrdersRun(f"run-{kind}-{end:%H%M}", kind, start, end, workers),  # pyright: ignore[reportArgumentType]  # The test passes a plain str where a Literal kind is expected.
        transport=shop,
        sleeper=no_sleep,
    )


def reader(root: Path, shop: FakeShop, workers: int = 1) -> OrdersReader:
    connection = connect(
        isolated(root), limits=READER_LIMITS, transport=shop, sleeper=no_sleep
    )
    return OrdersReader(connection, workers, RunReport("reader", "lookback"))


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return raw_rows(root / "shopify_orders.duckdb", sql.replace("{s}", SCHEMA))


def minute(n: int) -> str:
    return f"2026-10-01T00:{n:02d}:00Z"


def test_loads_the_environment_dataset(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, created="2026-10-01T00:10:00Z"))
    report = load_orders(
        settings(tmp_path),
        OrdersRun("run", "lookback", START, END),
        transport=shop,
        sleeper=no_sleep,
    )
    assert report.records == 1
    metadata: JsonObject = dict(report.metadata())
    assert metadata["orders"] == 1
    assert metadata["requests"] == 3  # identity, one page and its extras
    assert "extract_seconds" in metadata


def test_pages_and_follow_ups_load_complete_orders_with_exact_money(
    tmp_path: Path,
) -> None:
    shop = FakeShop()
    for number in range(1, PAGE_SIZE + 6):
        shop.add(order(number, updated=minute(number % 60)), [line(number)])
    big = [line(1000 + n, 1, "0.333333333") for n in range(7)]
    shop.add(order(900, updated=minute(30), refunds=[refund(7)]), big)
    shop.orders["gid://shopify/Order/900"]["shippingLines"] = [
        shipping(n) for n in range(1, 7)
    ]
    shop.refund_children["gid://shopify/Refund/7"] = {
        "refundLineItems": [
            {
                "id": f"gid://shopify/RefundLineItem/{n}",
                "quantity": 1,
                "lineItem": {"id": "gid://shopify/LineItem/1000"},
                "subtotalSet": money("0.10"),
                "totalTaxSet": money("0.00"),
            }
            for n in range(30)
        ]
    }

    report = run(tmp_path, shop)

    assert report.records == PAGE_SIZE + 6
    assert report.pages == 2
    assert "lines_page" in shop.calls
    assert "order_page:shippingLines" in shop.calls
    assert rows(
        tmp_path,
        "select count(*), sum(original_unit_price_shop_amount) from {s}.orders__lines"
        " where order_id = 'gid://shopify/Order/900'",
    ) == [(7, Decimal("2.333333331"))]
    assert rows(tmp_path, "select count(*) from {s}.orders__refunds__lines") == [(30,)]
    assert rows(
        tmp_path,
        "select shop_id, _extraction_revision, _extraction_kind"
        " from {s}.orders where order_id = 'gid://shopify/Order/900'",
    ) == [(SHOP, 5, "lookback")]


def test_end_bound_is_exclusive_and_start_inclusive(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, updated="2026-10-01T00:00:00Z"))
    shop.add(order(2, updated="2026-10-01T01:00:00Z"))
    # Shopify's `<` matches the whole end second; the source drops it.
    shop.page_info = None
    original = shop._matching  # pyright: ignore[reportPrivateUsage]  # The test replaces the fake's private matcher.
    shop._matching = lambda search: [  # pyright: ignore[reportPrivateUsage]  # The test replaces the fake's private matcher.
        *original(search),
        ("gid://shopify/Order/2", shop.orders["gid://shopify/Order/2"]),
    ]
    reading = reader(tmp_path, shop)
    found = [
        row
        for page in reading.read(Window("updated_at", START, END))
        for row, _ in page
    ]
    assert reading.tally().records == 1
    assert reading.tally().outside_window == 1
    assert [row["order_id"] for row in found] == ["gid://shopify/Order/1"]


def test_incomplete_order_fails_the_run_and_loads_nothing(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, updated=minute(1)))
    bad = order(2, updated=minute(2))
    bad["transactionsCount"] = {"count": 3, "precision": "EXACT"}
    shop.add(bad)
    with pytest.raises(SourceError, match="transactions_unverified"):
        run(tmp_path, shop)
    assert not (tmp_path / "shopify_orders.duckdb").exists() or rows(
        tmp_path,
        "select count(*) from information_schema.tables where table_schema = '{s}'"
        " and table_name = 'orders'",
    ) == [(0,)]


def test_contract_failure_is_rejected_while_the_rest_loads(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, updated=minute(1)))
    bad = order(2, updated=minute(2))
    bad["totalPriceSet"] = money("not-a-number")
    shop.add(bad)
    report = run(tmp_path, shop)
    assert (report.records, report.rejects) == (1, 1)
    assert rows(
        tmp_path,
        f"select order_id, run_id, error like 'contract:%' from {{s}}.{REJECTS_TABLE}",
    ) == [("gid://shopify/Order/2", "run-lookback-0100", True)]
    assert rows(tmp_path, EVIDENCE) == [
        (
            "run-lookback-0100",
            "lookback",
            "updated_at",
            START,
            END,
            "complete",
            "complete",
            1,
            1,
            5,
            True,
            True,
        )
    ]


def test_nonadvancing_cursor_fails(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, updated=minute(1)))
    shop.page_info = {"hasNextPage": True, "endCursor": "0"}
    with pytest.raises(SourceError, match="Nonadvancing"):
        list(reader(tmp_path, shop).read(Window("updated_at", START, END)))


def test_merge_replaces_children_and_keeps_newest_version(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, updated=minute(10), refunds=[refund(7)]), [line(1), line(2)])
    run(tmp_path, shop)
    shop.add(order(1, updated=minute(50), refunds=[]), [line(1)])
    run(tmp_path, shop)
    assert rows(tmp_path, "select line_item_id from {s}.orders__lines") == [
        ("gid://shopify/LineItem/1",)
    ]
    assert rows(tmp_path, "select count(*) from {s}.orders__refunds") == [(0,)]


def test_child_tables_exist_for_orders_without_children(tmp_path: Path) -> None:
    """A short window may have no refund duties; the table exists, empty, with
    the declared columns and dlt's own, so consumers read no rows."""
    shop = FakeShop()
    shop.add(order(1, updated=minute(10)), [line(1)])
    run(tmp_path, shop)

    for path, columns in NESTED_TABLES.items():
        table = "orders__" + "__".join(path)
        names = {
            str(name)
            for (name,) in rows(
                tmp_path,
                "select column_name from information_schema.columns where "
                f"table_schema = '{{s}}' and table_name = '{table}'",
            )
        }
        assert {c.name for c in columns} | {"_dlt_root_id", "_dlt_id"} <= names, table
    assert rows(tmp_path, "select count(*) from {s}.orders__refunds__duties") == [(0,)]


def test_order_updated_during_paging_keeps_the_newer_observation(
    tmp_path: Path,
) -> None:
    shop = FakeShop()
    for number in range(1, PAGE_SIZE + 2):
        shop.add(order(number, updated=minute(1), created=minute(1)))

    def touch(fake: FakeShop) -> None:
        fake.orders["gid://shopify/Order/1"]["updatedAt"] = minute(59)
        fake.orders["gid://shopify/Order/1"]["name"] = "#1-edited"

    shop.on_orders_page = touch
    report = run(tmp_path, shop, kind="reextract")
    assert report.records == PAGE_SIZE + 1
    assert rows(
        tmp_path, "select name from {s}.orders where order_id = 'gid://shopify/Order/1'"
    ) == [("#1-edited",)]


def test_refresh_advances_the_cursor_with_lag(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, updated=minute(30)))
    first = run(tmp_path, shop, kind="refresh")
    assert first.window_start == START
    shop.add(order(2, updated="2026-10-01T01:30:00Z"))
    second = run(tmp_path, shop, kind="refresh", end=at("2026-10-01T02:00:00Z"))
    assert second.window_start == at("2026-10-01T00:28:00Z")
    assert rows(tmp_path, "select count(*) from {s}.orders") == [(2,)]
    assert rows(
        tmp_path,
        "select window_start, window_end from {s}.ingestion_batches order by 2",
    ) == [
        (START, END),
        (at("2026-10-01T00:28:00Z"), at("2026-10-01T02:00:00Z")),
    ]


def test_reader_hands_on_each_page_before_reading_the_next() -> None:
    shop = FakeShop()
    for number in range(1, PAGE_SIZE + 2):
        shop.add(order(number, updated=minute(1)))
    client = ShopifyClient(
        "fixture.myshopify.com", "fixture", Budget(ExecutionLimits()), shop
    )
    pages = PageReader(client, SHOP).read("updated_at", START, END)
    assert len(next(pages)) == PAGE_SIZE
    assert shop.calls.count("orders_page") == 1
    assert len(next(pages)) == 1


def capped_reader(shop: FakeShop, cap: int) -> PageReader:
    client = ShopifyClient(
        "fixture.myshopify.com", "fixture", Budget(ExecutionLimits()), shop
    )
    return PageReader(client, SHOP, cap=cap)


def read_ids(pages: Iterator[source.OrderPage]) -> list[str]:
    return [order.order_id for page in pages for order, _ in page]


@pytest.mark.parametrize("field", ["updated_at", "created_at"])
def test_a_search_past_the_node_cap_continues_from_its_last_second(
    field: WindowField,
) -> None:
    shop = FakeShop(cap=3)
    for number in range(1, 8):
        # Two orders share each second, so a capped read ends inside one.
        shop.add(
            order(number, updated=minute(1 + number // 2), created=minute(10 - number))
        )

    found = read_ids(capped_reader(shop, cap=3).read(field, START, END))

    assert sorted(set(found)) == [f"gid://shopify/Order/{n}" for n in range(1, 8)]


def test_a_cap_of_orders_in_one_second_fails_instead_of_truncating() -> None:
    shop = FakeShop(cap=3)
    for number in range(1, 5):
        shop.add(order(number, updated=minute(1)))

    with pytest.raises(SourceError, match="one updated_at second"):
        _ = read_ids(capped_reader(shop, cap=3).read("updated_at", START, END))


def test_reader_limits_fit_a_month_at_eight_readers() -> None:
    # 2026-10-15: July (67,020 orders) at eight readers read about 16 KiB of
    # source per order and about 9.5 orders a second per reader.
    per_reader = 67_020 / 8
    assert READER_LIMITS.max_source_bytes >= 2 * per_reader * 16 * 1024
    assert READER_LIMITS.max_active_seconds >= 2 * per_reader / 9.5
    assert READER_LIMITS.max_requests == ExecutionLimits().max_requests


def test_failure_after_streamed_pages_loads_nothing_and_keeps_the_cursor(
    tmp_path: Path,
) -> None:
    shop = FakeShop()
    shop.add(order(1, updated=minute(30)))
    run(tmp_path, shop, kind="refresh")
    later = at("2026-10-01T02:00:00Z")
    for number in range(2, PAGE_SIZE + 3):
        shop.add(order(number, updated=f"2026-10-01T01:00:{number:02d}Z"))
    bad = shop.orders[f"gid://shopify/Order/{PAGE_SIZE + 2}"]
    good = bad["transactionsCount"]
    bad["transactionsCount"] = {"count": 3, "precision": "EXACT"}
    with pytest.raises(SourceError, match="transactions_unverified"):
        run(tmp_path, shop, kind="refresh", end=later)
    assert rows(tmp_path, "select count(*) from {s}.orders") == [(1,)]
    assert rows(tmp_path, "select count(*) from {s}.ingestion_batches") == [(1,)]
    bad["transactionsCount"] = good
    report = run(tmp_path, shop, kind="refresh", end=later)
    assert report.window_start == at("2026-10-01T00:28:00Z")
    assert rows(tmp_path, "select count(*) from {s}.orders") == [(PAGE_SIZE + 2,)]


def test_concurrent_slices_load_the_same_rows(tmp_path: Path) -> None:
    def shop() -> FakeShop:
        fake = FakeShop()
        for number in range(1, 40):
            fake.add(order(number, updated=minute(number)), [line(number)])
        return fake

    report = run(tmp_path, shop(), workers=4)
    assert report.records == 39
    assert rows(
        tmp_path, "select order_id, updated_at from {s}.orders order by 1"
    ) == sorted(
        (f"gid://shopify/Order/{number}", at(minute(number))) for number in range(1, 40)
    )


def counter(instants: list[datetime], calls: list[int] | None = None) -> source.Counter:
    def count(start: datetime, end: datetime) -> tuple[int, bool]:
        if calls is not None:
            calls.append(1)
        return sum(start <= instant < end for instant in instants), True

    return count


def test_one_reader_never_counts() -> None:
    calls: list[int] = []
    assert balanced(counter([], calls), START, END, 1) == [(START, END)]
    assert not calls


def test_a_small_window_keeps_one_even_slice_per_reader() -> None:
    calls: list[int] = []
    orders = [START] * (4 * PIECE_ORDERS)
    assert balanced(counter(orders, calls), START, END, 4) == slices(START, END, 4)
    assert len(calls) == 1


def test_a_dense_burst_is_split_so_no_piece_holds_too_many_orders() -> None:
    # A sale: 30,000 orders in ten minutes of a week, 700 spread elsewhere.
    week = START + timedelta(days=7)
    sale = START + timedelta(days=6)
    orders = [sale + timedelta(seconds=i % 600) for i in range(30_000)]
    orders += [START + timedelta(minutes=14 * i) for i in range(700)]
    pieces = balanced(counter(orders), START, week, 8)
    assert pieces[0][0] == START and pieces[-1][1] == week
    assert all(a[1] == b[0] for a, b in zip(pieces, pieces[1:], strict=False))
    target = max(len(orders) // 16, PIECE_ORDERS)
    held = [sum(a <= o < b for o in orders) for a, b in pieces]
    assert max(held) <= target
    assert sum(held) == len(orders)


def test_balanced_pieces_read_the_same_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(source, "PIECE_ORDERS", 2)

    def shop() -> FakeShop:
        fake = FakeShop()
        # Most orders in one minute, so even slices would leave one reader
        # nearly all of them.
        for number in range(1, 40):
            fake.add(order(number, updated=minute(50 + number % 3)), [line(number)])
        fake.add(order(40, updated=minute(5)), [line(40)])
        return fake

    dense = shop()
    reading = reader(tmp_path, dense, workers=4)
    found = [
        row
        for page in reading.read(Window("updated_at", START, END))
        for row, _ in page
    ]
    assert reading.tally().records == 40
    assert reading.report.workers == 4
    assert dense.calls.count("count") > 1
    assert sorted((row["order_id"], row["updated_at"]) for row in found) == sorted(
        [
            (f"gid://shopify/Order/{number}", at(minute(50 + number % 3)))
            for number in range(1, 40)
        ]
        + [("gid://shopify/Order/40", at(minute(5)))]
    )


EVIDENCE = (
    "select batch_id, kind, window_field, window_start, window_end, status,"
    " completeness, orders_observed, exceptions, extraction_revision,"
    " observed_started_at <= observed_finished_at, load_ids is not null"
    " from {s}.ingestion_batches order by window_end, completed_at"
)


def test_package_left_by_a_crash_is_loaded_before_the_run(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, updated=minute(30)))
    run(tmp_path, shop, kind="refresh")
    # A run killed during load leaves a normalized package behind.
    pending = build_pipeline(isolated(tmp_path))
    pending.extract([{"probe": 1}], table_name="pending_probe")
    pending.normalize()
    shop.add(order(2, updated="2026-10-01T01:30:00Z"))

    report = run(tmp_path, shop, kind="refresh", end=at("2026-10-01T02:00:00Z"))

    assert report.records == 2
    assert rows(tmp_path, "select count(*) from {s}.pending_probe") == [(1,)]
    assert rows(tmp_path, "select max(window_end) from {s}.ingestion_batches") == [
        (at("2026-10-01T02:00:00Z"),)
    ]


def test_refresh_cursor_is_kept_per_dataset(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, updated=minute(30)))
    run(tmp_path, shop, kind="refresh")
    other = dataclasses.replace(isolated(tmp_path), dataset="OTHER_RAW")
    report = load_orders(
        other,
        OrdersRun("other", "refresh", START, END),
        transport=shop,
        sleeper=no_sleep,
    )
    assert report.window_start == START


def bad_order(number: int, updated: str) -> JsonObject:
    data = order(number, updated=updated)
    data["totalPriceSet"] = money("not-a-number")
    return data


LATER = at("2026-10-01T00:30:00Z")


def test_refresh_rereads_open_rejects_by_id(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(bad_order(2, minute(2)))
    run(tmp_path, shop)
    # The contract is fixed without a new version, so no window sees it again.
    shop.add(order(2, updated=minute(2)))

    report = run(tmp_path, shop, kind="refresh", start=LATER)

    assert (report.records, report.rereads, report.open_rejects) == (0, 1, 0)
    assert report.oldest_open_reject is None
    assert rows(tmp_path, "select order_id from {s}.orders") == [
        ("gid://shopify/Order/2",)
    ]


def test_reject_that_fails_again_stays_open_without_a_new_row(
    tmp_path: Path,
) -> None:
    shop = FakeShop()
    shop.add(bad_order(2, minute(2)))
    run(tmp_path, shop)

    report = run(tmp_path, shop, kind="refresh", start=LATER)

    assert (report.rereads, report.rejects, report.open_rejects) == (1, 0, 1)
    assert report.oldest_open_reject is not None
    assert rows(tmp_path, f"select count(*) from {{s}}.{REJECTS_TABLE}") == [(1,)]


def test_a_newer_bad_version_is_recorded_again(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(bad_order(2, minute(2)))
    run(tmp_path, shop)
    shop.add(bad_order(2, minute(40)))

    report = run(tmp_path, shop, kind="refresh", start=LATER)

    assert (report.rejects, report.open_rejects) == (1, 1)
    assert rows(tmp_path, f"select count(*) from {{s}}.{REJECTS_TABLE}") == [(2,)]


@pytest.mark.parametrize(
    "connection", ["agreements", "shippingLines", "discountApplications"]
)
def test_duplicate_commercial_children_are_rejected(
    tmp_path: Path, connection: str
) -> None:
    shop = rich_shop()
    values = objects(shop.orders["gid://shopify/Order/1"][connection], connection)
    shop.orders["gid://shopify/Order/1"][connection] = [*values, values[0]]
    with pytest.raises(SourceError, match="duplicate"):
        list(reader(tmp_path, shop).read(Window("updated_at", START, END)))


def test_repeated_sales_identity_across_pages_is_rejected(tmp_path: Path) -> None:
    shop = rich_shop()
    source = shop.orders["gid://shopify/Order/1"]
    agreements = objects(source["agreements"], "agreements")
    sales = objects(agreements[0]["sales"], "sales")
    agreements[0]["sales"] = [*sales, sales[0]]
    source["agreements"] = agreements
    with pytest.raises(SourceError, match="duplicate sales"):
        list(reader(tmp_path, shop).read(Window("updated_at", START, END)))


def test_unsafe_loader_configuration_is_refused_before_loading(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Recovery shares the kit guard: a failed job must never count as loaded."""
    monkeypatch.setenv("LOAD__RAISE_ON_FAILED_JOBS", "false")
    shop = FakeShop()
    shop.add(order(1, created="2026-10-01T00:10:00Z"))

    with pytest.raises(ValueError, match="raise_on_failed_jobs"):
        _ = run(tmp_path, shop)
    assert not (tmp_path / "shopify_orders.duckdb").exists()
