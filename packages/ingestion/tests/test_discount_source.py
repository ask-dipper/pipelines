"""Discount source behavior against the offline fake and DuckDB."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from pathlib import Path

import pytest

from analytics_ingestion.shopify import discount_source
from analytics_ingestion.shopify.discount_source import (
    DiscountsRun,
    RunReport,
    build_pipeline,
    load_discounts,
)
from analytics_ingestion.shopify.errors import ShopifyIngestionError, SourceError
from analytics_ingestion.shopify.pipeline import Row
from tests.customer_fakes import metafield
from tests.discount_fakes import (
    FakeDiscountShop,
    app_automatic,
    basic_code,
    bxgy_automatic,
    code,
    discount_settings,
    free_shipping_code,
)
from tests.shopify_fakes import at

START = at("2026-10-01T00:00:00Z")
END = at("2026-10-01T01:00:00Z")
BASIC = "gid://shopify/DiscountCodeNode/1"


def run(
    root: Path,
    shop: FakeDiscountShop,
    kind: str = "reextract",
    run_id: str = "run-1",
    start: datetime = START,
    end: datetime = END,
) -> RunReport:
    return load_discounts(
        discount_settings(root),
        DiscountsRun(run_id, kind, start, end),  # pyright: ignore[reportArgumentType]
        transport=shop,
        sleeper=lambda _: None,
    )


def query(root: Path, sql: str, *args: object) -> list[tuple[object, ...]]:
    pipeline = build_pipeline(discount_settings(root))
    with pipeline.sql_client() as client:
        rows = client.execute_sql(sql, *args) or []
    return [tuple(r) for r in rows]


def count(root: Path, table: str) -> int:
    [(found,)] = query(root, f"select count(*) from shopify_discounts_raw.{table}")
    assert isinstance(found, int)
    return found


def codes(root: Path) -> list[object]:
    return [
        text
        for (text,) in query(
            root, "select code from shopify_discounts_raw.discount_codes order by 1"
        )
    ]


def test_load_keeps_each_discount_type_with_every_child(tmp_path: Path) -> None:
    shop = FakeDiscountShop(child_size=2, code_size=2)
    shop.add(
        basic_code(
            1,
            products=[1, 2, 3],
            codes=[code(n) for n in range(10, 15)],
            metafields=[metafield(n, key=f"k{n}") for n in range(1, 6)],
        )
    )
    shop.add(free_shipping_code(2))
    shop.add(bxgy_automatic(3, buys=[1, 2, 3, 4, 5], gets=[6, 7, 8]))
    shop.add(app_automatic(4))

    report = run(tmp_path, shop)

    assert (report.discounts.records, report.codes.records) == (4, 6)
    assert query(
        tmp_path,
        "select method, discount_type, title, gets_value_type, gets_percentage,"
        " minimum_type, minimum_subtotal_amount, usage_limit, buyer_selection"
        " from shopify_discounts_raw.discounts where discount_id = ?",
        BASIC,
    ) == [
        (
            "code",
            "DiscountCodeBasic",
            "WELCOME",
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
        " from shopify_discounts_raw.discounts where discount_type = ?",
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
        " recurring_cycle_limit from shopify_discounts_raw.discounts"
        " where discount_type = 'DiscountCodeFreeShipping'",
    ) == [(2, Decimal("20.0"), "DiscountCountries", 1)]
    assert query(
        tmp_path,
        "select app_id, app_key, app_discount_title"
        " from shopify_discounts_raw.discounts"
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
        "select side, count(*) from shopify_discounts_raw.discounts__items"
        " group by 1 order by 1",
    ) == [("customer_buys", 5), ("customer_gets", 6)]
    assert query(
        tmp_path,
        "select code, discount_id, created_by_app_id"
        " from shopify_discounts_raw.discount_codes where code = 'CODE10'",
    ) == [("CODE10", BASIC, "gid://shopify/App/9")]
    assert query(
        tmp_path,
        "select entity, kind, completeness, is_full_sweep, records_observed"
        " from shopify_discounts_raw.discount_batch_evidence order by entity",
    ) == [
        ("discount_codes", "reextract", "complete", False, 6),
        ("discounts", "reextract", "complete", False, 4),
    ]


def test_a_new_version_is_kept_and_a_change_of_time_alone_adds_none(
    tmp_path: Path,
) -> None:
    shop = FakeDiscountShop()
    shop.add(basic_code(1))
    _ = run(tmp_path, shop)

    shop.add(basic_code(1, updated="2026-10-01T00:40:00Z"))
    same = run(tmp_path, shop, run_id="run-2")
    shop.add(basic_code(1, updated="2026-10-01T00:50:00Z", percentage=0.4))
    changed = run(tmp_path, shop, run_id="run-3")

    assert (same.discounts.versions, changed.discounts.versions) == (0, 1)
    assert query(
        tmp_path,
        "select gets_percentage, _batch_id from shopify_discounts_raw.discounts"
        " order by updated_at",
    ) == [(Decimal("0.35"), "run-1"), (Decimal("0.4"), "run-3")]
    assert count(tmp_path, "discount_codes") == 1


def test_a_discount_that_gains_codes_adds_only_the_new_ones(tmp_path: Path) -> None:
    shop = FakeDiscountShop(code_size=2)
    shop.add(basic_code(1, codes=[code(1)]))
    _ = run(tmp_path, shop, kind="refresh")

    # Shopify does not always advance updatedAt when an app adds codes.
    shop.add(basic_code(1, codes=[code(n) for n in range(1, 6)]))
    shop.calls.clear()
    report = run(
        tmp_path, shop, kind="refresh", run_id="run-2", end=at("2026-10-01T02:00:00Z")
    )

    assert codes(tmp_path) == ["CODE1", "CODE2", "CODE3", "CODE4", "CODE5"]
    # The listing serves codes 1 and 2; reads after code 2 fetch the rest.
    assert (report.codes.records, shop.calls.count("codes")) == (4, 2)

    shop.calls.clear()
    again = run(
        tmp_path, shop, kind="refresh", run_id="run-3", end=at("2026-10-01T03:00:00Z")
    )

    # Every code is stored, so the read starts after the newest one.
    assert (again.codes.records, shop.calls.count("codes")) == (0, 1)
    assert query(
        tmp_path,
        "select _batch_id, count(*) from shopify_discounts_raw.discount_codes"
        " group by 1 order by 1",
    ) == [("run-1", 1), ("run-2", 4)]


def test_refresh_reads_codes_of_active_discounts_and_of_changed_ones(
    tmp_path: Path,
) -> None:
    shop = FakeDiscountShop()
    shop.add(basic_code(1, codes=[code(1)]))
    shop.add(basic_code(2, codes=[code(2)], ends="2026-10-01T00:45:00Z", active=False))
    _ = run(tmp_path, shop, kind="refresh")

    assert codes(tmp_path) == ["CODE1", "CODE2"]

    # A later change moves the refresh cursor past both discounts.
    shop.add(app_automatic(3, updated="2026-10-01T01:30:00Z"))
    _ = run(
        tmp_path, shop, kind="refresh", run_id="run-2", end=at("2026-10-01T02:00:00Z")
    )
    shop.add(basic_code(1, codes=[code(1), code(11)]))
    shop.add(
        basic_code(
            2,
            codes=[code(2), code(12)],
            ends="2026-10-01T00:45:00Z",
            active=False,
        )
    )
    _ = run(
        tmp_path, shop, kind="refresh", run_id="run-3", end=at("2026-10-01T03:00:00Z")
    )

    # An ended discount that did not change is left to a sweep.
    assert codes(tmp_path) == ["CODE1", "CODE11", "CODE2"]

    swept = run(tmp_path, shop, kind="sweep", run_id="run-4")

    assert swept.codes.records == 1
    assert codes(tmp_path) == ["CODE1", "CODE11", "CODE12", "CODE2"]


def test_refresh_resumes_from_its_cursor(tmp_path: Path) -> None:
    shop = FakeDiscountShop()
    shop.add(basic_code(1))
    _ = run(tmp_path, shop, kind="refresh")

    shop.add(app_automatic(2, updated="2026-10-01T01:30:00Z"))
    report = run(
        tmp_path, shop, kind="refresh", run_id="run-2", end=at("2026-10-01T02:00:00Z")
    )

    assert report.discounts.window_start == at("2026-10-01T00:28:00Z")
    assert count(tmp_path, "discounts") == 2


def test_sweep_reads_everything_and_shows_deletions(tmp_path: Path) -> None:
    shop = FakeDiscountShop()
    shop.add(basic_code(1, updated="2026-01-01T00:00:00Z"))
    shop.add(app_automatic(2))
    _ = run(tmp_path, shop, kind="sweep")

    del shop.discounts[BASIC]
    report = run(tmp_path, shop, kind="sweep", run_id="run-2")

    assert report.discounts.records == 1
    # The rule in discount_model: not seen by the latest complete sweep.
    assert query(
        tmp_path,
        "select d.discount_id from shopify_discounts_raw.discount_observations d"
        " where d._observed_at < (select max(e.observed_started_at)"
        " from shopify_discounts_raw.discount_batch_evidence e where e.is_full_sweep"
        " and e.entity = 'discounts' and e.completeness = 'complete')",
    ) == [(BASIC,)]
    # Codes stay, so orders that used them still join.
    assert codes(tmp_path) == ["CODE1000"]


def test_a_broken_discount_is_rejected_until_a_refresh_reads_it_whole(
    tmp_path: Path,
) -> None:
    shop = FakeDiscountShop()
    broken = basic_code(1)
    del broken["discount"]["title"]  # pyright: ignore[reportIndexIssue]
    shop.add(broken)
    shop.add(app_automatic(2))

    report = run(tmp_path, shop, kind="refresh")

    assert (report.discounts.records, report.discounts.open_rejects) == (1, 1)
    assert query(
        tmp_path,
        "select discount_id, error from shopify_discounts_raw.shopify_discount_rejects",
    ) == [(BASIC, "contract: Expected nonempty string: title")]

    shop.add(basic_code(1))
    fixed = run(
        tmp_path, shop, kind="refresh", run_id="run-2", end=at("2026-10-01T02:00:00Z")
    )

    assert (fixed.discounts.rereads, fixed.discounts.open_rejects) == (1, 0)
    assert count(tmp_path, "discounts") == 2


def test_a_broken_code_fails_the_run(tmp_path: Path) -> None:
    shop = FakeDiscountShop()
    broken = code(1)
    del broken["code"]
    shop.add(basic_code(1, codes=[broken]))

    with pytest.raises(ShopifyIngestionError, match="DiscountRedeemCode/1"):
        _ = run(tmp_path, shop)


def test_codes_a_failed_refresh_missed_are_read_by_the_next(tmp_path: Path) -> None:
    shop = FakeDiscountShop()
    shop.add(basic_code(1))
    _ = run(tmp_path, shop, kind="refresh")
    broken = code(3)
    del broken["code"]
    # An ended discount: only the refresh window reads its codes.
    ended = "2026-10-01T01:00:00Z"
    shop.add(basic_code(2, updated=ended, active=False, codes=[code(2), broken]))
    shop.add(basic_code(4, updated="2026-10-01T01:30:00Z"))
    later = at("2026-10-01T02:00:00Z")

    with pytest.raises(ShopifyIngestionError):
        _ = run(tmp_path, shop, kind="refresh", run_id="run-2", end=later)
    shop.add(basic_code(2, updated=ended, active=False, codes=[code(2), code(3)]))
    _ = run(tmp_path, shop, kind="refresh", run_id="run-3", end=later)

    assert count(tmp_path, "discounts") == 3
    assert codes(tmp_path) == ["CODE1000", "CODE2", "CODE3", "CODE4000"]


def test_codes_are_read_after_a_crash_before_discount_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shop = FakeDiscountShop()
    shop.add(basic_code(1))
    _ = run(tmp_path, shop, kind="refresh")
    ended = "2026-10-01T01:10:00Z"
    shop.add(basic_code(2, updated=ended, active=False, codes=[code(2), code(3)]))
    shop.add(basic_code(4, updated="2026-10-01T01:30:00Z"))
    later = at("2026-10-01T02:00:00Z")
    real = discount_source._evidence  # pyright: ignore[reportPrivateUsage]

    def crash(run: DiscountsRun, shop_id: str, entity: str, report: object) -> Row:
        raise RuntimeError("killed after the discounts loaded")

    with monkeypatch.context() as patch:
        patch.setattr(discount_source, "_evidence", crash)
        with pytest.raises(RuntimeError):
            _ = run(tmp_path, shop, kind="refresh", run_id="run-2", end=later)
    assert discount_source._evidence is real  # pyright: ignore[reportPrivateUsage]
    _ = run(tmp_path, shop, kind="refresh", run_id="run-3", end=later)

    assert count(tmp_path, "discounts") == 3
    assert codes(tmp_path) == ["CODE1000", "CODE2", "CODE3", "CODE4000"]


def test_a_first_refresh_with_an_empty_window_loads_nothing(tmp_path: Path) -> None:
    shop = FakeDiscountShop()
    shop.add(basic_code(1))

    _ = run(tmp_path, shop, kind="refresh", start=END, end=END)
    _ = run(tmp_path, shop, kind="refresh", run_id="run-2")

    assert codes(tmp_path) == ["CODE1000"]


def test_a_discount_deleted_during_the_read_is_skipped(tmp_path: Path) -> None:
    shop = FakeDiscountShop(child_size=1)
    shop.add(basic_code(1, products=[1, 2]))
    shop.add(app_automatic(2))

    def delete(fake: FakeDiscountShop) -> None:
        _ = fake.discounts.pop(BASIC, None)

    shop.on_follow = delete

    report = run(tmp_path, shop)

    assert (report.discounts.records, report.discounts.moved) == (1, 1)
    assert query(
        tmp_path,
        "select completeness from shopify_discounts_raw.discount_batch_evidence"
        " where entity = 'discounts'",
    ) == [("partial",)]


def test_a_discount_changed_during_the_read_loads_as_its_new_version(
    tmp_path: Path,
) -> None:
    shop = FakeDiscountShop(child_size=1)
    shop.add(basic_code(1, products=[1, 2]))

    def change(fake: FakeDiscountShop) -> None:
        fake.on_follow = None
        fake.add(basic_code(1, updated="2026-10-01T00:50:00Z", products=[3, 4, 5]))

    shop.on_follow = change

    report = run(tmp_path, shop)

    assert (report.discounts.records, report.discounts.moved) == (1, 0)
    assert query(
        tmp_path,
        "select discount_updated_at, item_id"
        " from shopify_discounts_raw.discounts__items order by item_id",
    ) == [(at("2026-10-01T00:50:00Z"), f"gid://shopify/Product/{n}") for n in (3, 4, 5)]


def test_metafields_that_can_hold_secrets_are_left_out(tmp_path: Path) -> None:
    shop = FakeDiscountShop()
    shop.add(
        basic_code(
            1,
            metafields=[
                metafield(1, namespace="custom", key="campaign"),
                metafield(2, namespace="secret_keys", key="api"),
            ],
        )
    )

    _ = run(tmp_path, shop)

    assert query(
        tmp_path, "select namespace from shopify_discounts_raw.discounts__metafields"
    ) == [("custom",)]


def test_a_missing_scope_stops_the_run(tmp_path: Path) -> None:
    shop = FakeDiscountShop(scopes=["read_products"])

    with pytest.raises(SourceError, match="read_discounts"):
        _ = run(tmp_path, shop)
