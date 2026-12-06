"""Discounts read by update window, with every code of each, merged on keys."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.windowed import Metadata, load
from analytics_ingestion.shopify import extract
from analytics_ingestion.shopify.discount_source import TABLES, windowed
from analytics_ingestion.shopify.jsonvalue import as_object
from tests.customer_fakes import metafield
from tests.discount_fakes import (
    FakeDiscountShop,
    app_automatic,
    basic_code,
    bxgy_automatic,
    code,
    free_shipping_code,
)
from tests.duckdb_reads import raw_count, raw_rows
from tests.no_sleep import no_sleep
from tests.shopify_fakes import at
from tests.source_environment import write_settings

START = at("2026-10-01T00:00:00Z")
END = at("2026-10-01T01:00:00Z")
DATABASE = "state/shopify_discounts/local/shopify_discounts.duckdb"
BASIC = "gid://shopify/DiscountCodeNode/1"


def run(
    root: Path,
    shop: FakeDiscountShop,
    tables: list[str] | None = None,
    window: tuple[datetime, datetime] = (START, END),
) -> Metadata:
    source = windowed(transport=shop, sleeper=no_sleep)
    return load(source, write_settings(root), window, tables)


def query(root: Path, sql: str, *args: object) -> list[tuple[object, ...]]:
    return raw_rows(root / DATABASE, sql, *args)


def count(root: Path, table: str) -> int:
    return raw_count(root / DATABASE, f"raw_shopify_discounts.{table}")


def codes(root: Path) -> list[object]:
    return [
        text
        for (text,) in query(
            root, "select code from raw_shopify_discounts.discount_codes order by 1"
        )
    ]


def test_a_load_keeps_each_discount_type_with_every_child(tmp_path: Path) -> None:
    shop = FakeDiscountShop(page_size=2, child_size=2, code_size=2)
    shop.add(
        basic_code(
            1,
            products=[1, 2, 3],
            codes=[code(n) for n in range(10, 15)],
            metafields=[
                *[metafield(n, key=f"k{n}") for n in range(1, 6)],
                metafield(6, namespace="secret_keys", key="api"),
            ],
        )
    )
    shop.add(free_shipping_code(2))
    shop.add(bxgy_automatic(3, buys=[1, 2, 3, 4, 5], gets=[6, 7, 8]))
    shop.add(app_automatic(4))
    # Updated after the window.
    shop.add(app_automatic(5, updated="2026-10-01T01:00:00Z"))

    report = run(tmp_path, shop)

    assert (
        report["discounts_rows"],
        report["discount_codes_rows"],
        report["discount_ids_rows"],
    ) == (4, 6, 5)
    assert query(
        tmp_path,
        "select method, discount_type, title, updated_at, gets_value_type,"
        " gets_percentage, minimum_type, minimum_subtotal_amount, usage_limit,"
        " buyer_selection from raw_shopify_discounts.discounts where discount_id = ?",
        BASIC,
    ) == [
        (
            "code",
            "DiscountCodeBasic",
            "WELCOME",
            at("2026-10-01T00:30:00Z"),
            "DiscountPercentage",
            Decimal("0.35"),
            "DiscountMinimumSubtotal",
            Decimal("50.0"),
            1,
            "DiscountCustomers",
        )
    ]
    assert query(
        tmp_path,
        "select method, gets_value_type, gets_effect_type, gets_quantity,"
        " gets_percentage, buys_value_type, buys_quantity, uses_per_order_limit"
        " from raw_shopify_discounts.discounts where discount_type = ?",
        "DiscountAutomaticBxgy",
    ) == [
        (
            "automatic",
            "DiscountOnQuantity",
            "DiscountPercentage",
            1,
            Decimal("1.0"),
            "DiscountQuantity",
            2,
            1,
        )
    ]
    assert query(
        tmp_path,
        "select minimum_quantity, max_shipping_price_amount, destination_type,"
        " recurring_cycle_limit from raw_shopify_discounts.discounts"
        " where discount_type = 'DiscountCodeFreeShipping'",
    ) == [(2, Decimal("20.0"), "DiscountCountries", 1)]
    assert query(
        tmp_path,
        "select app_id, app_key, app_discount_title"
        " from raw_shopify_discounts.discounts"
        " where discount_type = 'DiscountAutomaticApp'",
    ) == [("gid://shopify/App/7", "bundler-key", "Bundle discount")]
    children = {
        "discounts__items": 11,
        "discounts__metafields": 5,
        "discounts__buyers": 1,
        "discounts__countries": 2,
        "discounts__classes": 4,
        "discounts__tags": 0,
    }
    assert {table: count(tmp_path, table) for table in children} == children
    assert query(
        tmp_path,
        "select side, count(*) from raw_shopify_discounts.discounts__items"
        " group by 1 order by 1",
    ) == [("customer_buys", 5), ("customer_gets", 6)]
    # Secret-capable metafields never reach the destination.
    assert query(
        tmp_path,
        "select distinct namespace from raw_shopify_discounts.discounts__metafields",
    ) == [("custom",)]
    assert query(
        tmp_path,
        "select code, discount_id, created_by_app_id"
        " from raw_shopify_discounts.discount_codes where code = 'CODE10'",
    ) == [("CODE10", BASIC, "gid://shopify/App/9")]
    assert codes(tmp_path) == [
        *[f"CODE{n}" for n in range(10, 15)],
        "SHIPFREE",
    ]


def test_a_later_load_replaces_a_changed_discount_and_its_children(
    tmp_path: Path,
) -> None:
    shop = FakeDiscountShop()
    shop.add(basic_code(1, products=[1, 2], codes=[code(1)]))
    _ = run(tmp_path, shop)

    shop.add(
        basic_code(
            1,
            updated="2026-10-01T01:30:00Z",
            percentage=0.4,
            products=[3],
            codes=[code(1), code(2)],
        )
    )
    _ = run(tmp_path, shop, window=(END, at("2026-10-01T02:00:00Z")))

    assert query(
        tmp_path,
        "select gets_percentage, updated_at from raw_shopify_discounts.discounts",
    ) == [(Decimal("0.4"), at("2026-10-01T01:30:00Z"))]
    assert query(
        tmp_path, "select item_id from raw_shopify_discounts.discounts__items"
    ) == [("gid://shopify/Product/3",)]
    assert codes(tmp_path) == ["CODE1", "CODE2"]


def test_a_window_with_no_discounts_still_has_every_table(tmp_path: Path) -> None:
    shop = FakeDiscountShop()
    shop.add(app_automatic(1, updated="2026-09-01T00:00:00Z"))

    report = run(tmp_path, shop, ["discounts", "discount_codes"])

    assert (report["discounts_rows"], report["discount_codes_rows"]) == (0, 0)
    for table in TABLES[:2]:
        assert count(tmp_path, table.name) == 0
        for nested in table.nested:
            assert count(tmp_path, nested) == 0


def test_a_deleted_discount_leaves_raw_with_its_children(tmp_path: Path) -> None:
    shop = FakeDiscountShop(page_size=1)
    shop.add(basic_code(1, products=[1]))
    shop.add(app_automatic(2))
    _ = run(tmp_path, shop)

    del shop.discounts[BASIC]
    _ = run(tmp_path, shop, ["discount_ids"])

    assert query(
        tmp_path, "select discount_id from raw_shopify_discounts.discounts"
    ) == [("gid://shopify/DiscountAutomaticNode/2",)]
    assert count(tmp_path, "discounts__items") == 0
    assert query(
        tmp_path, "select discount_id from raw_shopify_discounts.discount_ids"
    ) == [("gid://shopify/DiscountAutomaticNode/2",)]
    # Codes are no child of the discount; staging leaves out those whose
    # discount raw no longer holds.
    assert codes(tmp_path) == ["CODE1000"]


def test_a_discount_the_snapshot_has_not_listed_yet_stays(tmp_path: Path) -> None:
    """A load of discounts alone keeps a new discount the older snapshot
    lacks; only a load of the snapshot prunes."""
    shop = FakeDiscountShop()
    shop.add(app_automatic(2))
    _ = run(tmp_path, shop, ["discount_ids"])
    shop.add(basic_code(1))

    _ = run(tmp_path, shop, ["discounts"])

    assert count(tmp_path, "discounts") == 2


def test_codes_an_app_adds_without_an_update_load_by_their_creation(
    tmp_path: Path,
) -> None:
    old, new = "2026-09-01T00:00:00Z", "2026-10-01T00:20:00Z"
    shop = FakeDiscountShop(code_size=2)
    # Usable discounts last updated long before the window.
    shop.add(
        basic_code(
            1,
            updated=old,
            codes=[*[code(n, created=old) for n in range(1, 6)], code(6, created=new)],
        )
    )
    shop.add(
        basic_code(
            2,
            updated=old,
            codes=[*[code(n, created=new) for n in range(20, 25)]],
        )
    )
    # An ended discount cannot be used, so its new codes do not matter.
    shop.add(basic_code(3, updated=old, ends=old, codes=[code(30, created=new)]))

    _ = run(tmp_path, shop, ["discount_codes"])

    assert codes(tmp_path) == [
        "CODE20",
        "CODE21",
        "CODE22",
        "CODE23",
        "CODE24",
        "CODE6",
    ]
    # Discount 1's listing reaches an older code; discount 2's needs two more
    # pages, read newest first.
    assert shop.calls.count("codes") == 2


def test_a_bulk_discount_reads_its_codes_page_after_page(tmp_path: Path) -> None:
    shop = FakeDiscountShop(code_size=2)
    shop.add(basic_code(1, codes=[code(n) for n in range(1, 6)]))

    _ = run(tmp_path, shop, ["discount_codes"])

    assert codes(tmp_path) == [f"CODE{n}" for n in range(1, 6)]
    assert shop.calls.count("codes") == 3


def test_discounts_whose_ids_do_not_follow_creation_are_each_read_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Each search reads three discounts; the next restarts at second 2.
    monkeypatch.setattr(extract, "RESTART_AFTER", 3)
    shop = FakeDiscountShop(page_size=1)
    for number, second in [(5, 1), (2, 2), (4, 2), (1, 3), (3, 4)]:
        data = basic_code(number)
        data["discount"] = {
            **as_object(data["discount"], "discount"),
            "createdAt": f"2026-09-01T00:00:0{second}Z",
        }
        shop.add(data)

    report = run(tmp_path, shop, ["discounts", "discount_ids"])

    assert (report["discounts_rows"], report["discount_ids_rows"]) == (5, 5)


def test_a_discount_deleted_during_the_read_is_left_out(tmp_path: Path) -> None:
    shop = FakeDiscountShop(child_size=1)
    shop.add(basic_code(1, products=[1, 2]))
    shop.add(app_automatic(2))

    def delete(fake: FakeDiscountShop) -> None:
        _ = fake.discounts.pop(BASIC, None)

    shop.on_follow = delete

    _ = run(tmp_path, shop)

    assert query(
        tmp_path, "select discount_id from raw_shopify_discounts.discounts"
    ) == [("gid://shopify/DiscountAutomaticNode/2",)]


def test_a_discount_that_breaks_the_field_contract_fails_the_load(
    tmp_path: Path,
) -> None:
    shop = FakeDiscountShop()
    broken = basic_code(1)
    discount = broken["discount"]
    assert isinstance(discount, dict)
    del discount["title"]
    shop.add(broken)

    with pytest.raises(PipelineStepFailed, match="title"):
        _ = run(tmp_path, shop)


def test_a_code_that_breaks_the_field_contract_fails_the_load(
    tmp_path: Path,
) -> None:
    shop = FakeDiscountShop()
    broken = code(1)
    del broken["code"]
    shop.add(basic_code(1, codes=[broken]))

    with pytest.raises(PipelineStepFailed, match="code"):
        _ = run(tmp_path, shop)


def test_a_missing_scope_fails_the_load(tmp_path: Path) -> None:
    shop = FakeDiscountShop(scopes=[])

    with pytest.raises(PipelineStepFailed, match="read_discounts"):
        _ = run(tmp_path, shop)
