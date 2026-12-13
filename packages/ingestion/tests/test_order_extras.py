"""An order's fulfillment and attribution data, read with each order page."""

from __future__ import annotations

from pathlib import Path

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.shopify.jsonvalue import objects
from analytics_ingestion.shopify.order_queries import (
    EXTRA_FULFILLMENT_PAGE,
    EXTRA_LINE_PAGE,
    EXTRA_METAFIELD_PAGE,
    EXTRAS_PER_REQUEST,
    FULFILLMENT_LIMIT,
)
from tests.extras_fakes import fulfillment, fulfillment_order, rich_extras
from tests.shopify_fakes import FakeShop, order
from tests.test_order_source import NARROW, minute, rows, run

ORDER = "gid://shopify/Order/1"


def rich_shop() -> FakeShop:
    shop = FakeShop()
    shop.add(order(1, updated=minute(1)))
    shop.extras[ORDER] = rich_extras()
    return shop


def test_every_list_is_followed_to_its_end(tmp_path: Path) -> None:
    shop = rich_shop()
    report = run(tmp_path, shop)
    assert report["orders_rows"] == 1
    counts = {
        table: rows(tmp_path, f"select count(*) from {{s}}.orders__{table}")[0][0]
        for table in (
            "custom_attributes",
            "metafields",
            "fulfillment_orders",
            "fulfillment_orders__lines",
            "fulfillment_orders__holds",
            "fulfillments",
            "fulfillments__lines",
            "fulfillments__tracking",
        )
    }
    # Every list is longer than its first page; the secret metafield is dropped.
    total_fulfillments = EXTRA_FULFILLMENT_PAGE + 1
    assert counts == {
        "custom_attributes": 1,
        "metafields": EXTRA_METAFIELD_PAGE + 3,
        "fulfillment_orders": 4,
        "fulfillment_orders__lines": EXTRA_LINE_PAGE + 2 + 3,
        "fulfillment_orders__holds": 1,
        "fulfillments": total_fulfillments,
        "fulfillments__lines": EXTRA_LINE_PAGE + 1 + (total_fulfillments - 1),
        "fulfillments__tracking": total_fulfillments,
    }
    fulfillments = objects(shop.extras[ORDER]["fulfillments"], "fulfillments")
    assert len(fulfillments) > EXTRA_FULFILLMENT_PAGE


def test_attribution_lands_on_the_order(tmp_path: Path) -> None:
    run(tmp_path, rich_shop())
    assert rows(
        tmp_path,
        "select note, app_name, channel_app_title, journey_ready,"
        " journey_days_to_conversion, first_visit_source, first_visit_utm_campaign,"
        " first_visit_utm_medium, last_visit_source, last_visit_utm_source"
        " from {s}.orders",
    ) == [
        (
            "Gift wrap, please",
            "Online Store",
            "Online Store",
            True,
            2,
            "google",
            "fall_sale",
            "cpc",
            "email",
            None,
        )
    ]


def test_lines_link_back_to_their_order_line(tmp_path: Path) -> None:
    run(tmp_path, rich_shop())
    assert rows(
        tmp_path,
        "select fulfillment_id, line_item_id, quantity"
        " from {s}.orders__fulfillments__lines"
        " where fulfillment_id = 'gid://shopify/Fulfillment/2'",
    ) == [("gid://shopify/Fulfillment/2", "gid://shopify/LineItem/1", 1)]


def test_an_order_without_extras_loads_empty_lists(tmp_path: Path) -> None:
    shop = FakeShop()
    for number in range(1, EXTRAS_PER_REQUEST + 3):
        shop.add(order(number, updated=minute(number % 10)))
    assert run(tmp_path, shop, window=NARROW)["orders_rows"] == EXTRAS_PER_REQUEST + 2
    assert shop.calls.count("extras") == 2
    assert rows(tmp_path, "select count(note) from {s}.orders") == [(0,)]


def test_an_order_that_changes_before_its_extras_waits(tmp_path: Path) -> None:
    shop = rich_shop()
    shop.add(order(2, updated=minute(2)))
    shop.extras[ORDER]["updatedAt"] = minute(59)
    report = run(tmp_path, shop)
    assert report["orders_rows"] == 1
    assert rows(tmp_path, "select order_id from {s}.orders") == [
        ("gid://shopify/Order/2",)
    ]


def test_many_fulfillments_paginate_through_fulfillment_orders(tmp_path: Path) -> None:
    shop = rich_shop()
    total = FULFILLMENT_LIMIT + 15
    items = [
        fulfillment(n, lines=EXTRA_LINE_PAGE + 1 if n == total else 1)
        for n in range(1, total + 1)
    ]
    shared = items[0]
    first_fo = fulfillment_order(1)
    first_fo["fulfillments"] = items[:30]
    second_fo = fulfillment_order(2)
    second_fo["fulfillments"] = [shared, *items[30:]]
    shop.extras[ORDER]["fulfillmentOrders"] = [first_fo, second_fo]
    shop.extras[ORDER]["fulfillments"] = items
    report = run(tmp_path, shop)
    assert report["orders_rows"] == 1
    assert rows(tmp_path, "select count(*) from {s}.orders__fulfillments") == [(total,)]
    assert rows(tmp_path, "select count(*) from {s}.orders__fulfillments__lines") == [
        (total + EXTRA_LINE_PAGE,)
    ]


def test_exactly_fulfillment_limit_fulfillments_use_exact_count(tmp_path: Path) -> None:
    shop = rich_shop()
    shop.extras[ORDER]["fulfillments"] = [
        fulfillment(n) for n in range(1, FULFILLMENT_LIMIT + 1)
    ]
    report = run(tmp_path, shop)
    assert report["orders_rows"] == 1
    assert rows(tmp_path, "select count(*) from {s}.orders__fulfillments") == [
        (FULFILLMENT_LIMIT,)
    ]


def test_unverified_fulfillments_fail_the_run(tmp_path: Path) -> None:
    shop = rich_shop()
    shop.extras[ORDER]["fulfillments"] = [
        fulfillment(n) for n in range(1, FULFILLMENT_LIMIT + 5)
    ]
    with pytest.raises(PipelineStepFailed, match="fulfillments"):
        run(tmp_path, shop)


def test_inexact_fulfillment_count_fails_the_run(tmp_path: Path) -> None:
    shop = rich_shop()
    items = [fulfillment(n) for n in range(1, FULFILLMENT_LIMIT + 5)]
    fo = fulfillment_order(1)
    fo["fulfillments"] = items
    shop.extras[ORDER]["fulfillmentOrders"] = [fo]
    shop.extras[ORDER]["fulfillments"] = items
    shop.extras[ORDER]["fulfillmentsCount"] = {
        "count": len(items),
        "precision": "AT_LEAST",
    }
    with pytest.raises(PipelineStepFailed, match="fulfillments"):
        run(tmp_path, shop)


def test_a_missing_fulfillment_order_scope_fails_the_run(tmp_path: Path) -> None:
    shop = rich_shop()
    shop.scopes = ["read_orders", "read_all_orders"]
    with pytest.raises(PipelineStepFailed, match="fulfillment_orders"):
        run(tmp_path, shop)


def test_split_shipments_verify_inline_without_extra_fulfillment_read(
    tmp_path: Path,
) -> None:
    shop = FakeShop()
    shop.add(order(1, updated=minute(1)))
    shop.extras[ORDER] = {
        "fulfillments": [fulfillment(n) for n in range(1, 6)],
        "fulfillmentOrders": [fulfillment_order(1)],
    }
    report = run(tmp_path, shop, ["orders"])
    assert report["orders_rows"] == 1
    assert rows(tmp_path, "select count(*) from {s}.orders__fulfillments") == [(5,)]
    # Only the single batched order_extras read; no order_fulfillments follow-up.
    assert shop.calls.count("extras") == 1
