"""Offline tests for weekly count reconciliation (ADR 0024)."""

from __future__ import annotations

import shutil
from pathlib import Path

import duckdb
import pytest

from analytics_ingestion.shopify import reconcile as reconcile_module
from analytics_ingestion.shopify.errors import ConfigurationError, SourceError
from analytics_ingestion.shopify.reconcile import ReconcileReport, reconcile
from analytics_ingestion.shopify.source import build_pipeline
from tests.no_sleep import no_sleep
from tests.shopify_fakes import FakeShop, order
from tests.test_shopify_source import isolated, rows, run

DELETED = "gid://shopify/Order/2"


def order_shop() -> FakeShop:
    shop = FakeShop()
    for number in range(1, 4):
        shop.add(order(number, created=f"2026-09-{number:02d}T00:00:00Z"))
    return shop


@pytest.fixture(scope="module")
def loaded_snapshot(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("order-reconcile-snapshot")
    run(root, order_shop(), kind="refresh")
    assert not build_pipeline(isolated(root)).has_pending_data
    # Only completed state is portable. Each test supplies its own absolute
    # destination path; checkpoint and close the database before copying it.
    with duckdb.connect(str(root / "shopify_orders.duckdb")) as db:
        _ = db.execute("CHECKPOINT")
    return root


@pytest.fixture
def seeded_shop(tmp_path: Path, loaded_snapshot: Path) -> FakeShop:
    _ = shutil.copytree(loaded_snapshot, tmp_path, dirs_exist_ok=True)
    return order_shop()


def check(root: Path, shop: FakeShop) -> ReconcileReport:
    return reconcile(isolated(root), "reconcile-1", shop, sleeper=no_sleep)


def statuses(root: Path) -> list[tuple[object, ...]]:
    return rows(
        root, "select order_id, status from {s}.order_source_status order by order_id"
    )


def test_equal_months_skip_the_direct_reads(
    tmp_path: Path, seeded_shop: FakeShop
) -> None:
    shop = seeded_shop
    shop.calls.clear()

    report = check(tmp_path, shop)

    assert (report.months, report.differing_months, report.unexplained) == (2, 0, 0)
    assert "versions" not in shop.calls


def test_a_deleted_order_is_marked_once_and_kept_in_raw(
    tmp_path: Path, seeded_shop: FakeShop
) -> None:
    shop = seeded_shop
    del shop.orders[DELETED]

    first = check(tmp_path, shop)
    shop.calls.clear()
    second = check(tmp_path, shop)

    assert (first.differing_months, first.confirmed, first.unexplained) == (1, 1, 0)
    assert statuses(tmp_path) == [(DELETED, "unavailable")]
    assert rows(tmp_path, "select count(*) from {s}.orders") == [(3,)]
    assert (second.differing_months, "versions" in shop.calls) == (0, False)


def test_a_reappeared_order_is_marked_available(
    tmp_path: Path, seeded_shop: FakeShop
) -> None:
    shop = seeded_shop
    kept = shop.orders.pop(DELETED)
    check(tmp_path, shop)
    shop.orders[DELETED] = kept

    report = check(tmp_path, shop)

    assert (report.reappeared, report.unexplained) == (1, 0)
    assert statuses(tmp_path) == [(DELETED, "available")]


def test_an_order_missing_from_raw_is_an_unexplained_gap(
    tmp_path: Path, seeded_shop: FakeShop
) -> None:
    shop = seeded_shop
    shop.add(order(9, created="2026-09-20T00:00:00Z", updated="2026-09-20T00:00:00Z"))
    shop.calls.clear()

    report = check(tmp_path, shop)

    assert (report.source_only, report.unexplained) == (1, 1)
    assert "enumerate" not in shop.calls


def test_a_month_with_no_raw_orders_costs_no_reads(
    tmp_path: Path, seeded_shop: FakeShop
) -> None:
    shop = seeded_shop
    shop.add(order(9, created="2026-07-02T00:00:00Z", updated="2026-07-02T00:00:00Z"))
    shop.calls.clear()

    report = check(tmp_path, shop)

    assert (report.months, report.source_only) == (4, 1)
    assert not {"enumerate", "versions"} & set(shop.calls)


def test_too_many_candidates_marks_nothing(
    tmp_path: Path, seeded_shop: FakeShop, monkeypatch: pytest.MonkeyPatch
) -> None:
    shop = seeded_shop
    shop.orders.clear()
    monkeypatch.setattr(reconcile_module, "MAX_CANDIDATES", 2)

    with pytest.raises(SourceError, match="candidates"):
        check(tmp_path, shop)

    monkeypatch.setattr(reconcile_module, "MAX_CANDIDATES", 3)
    assert check(tmp_path, shop).confirmed == 3


def test_reconcile_needs_a_complete_refresh(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1))
    run(tmp_path, shop)

    with pytest.raises(ConfigurationError, match="refresh"):
        check(tmp_path, shop)


def test_reconcile_refuses_a_pending_order_package(
    tmp_path: Path, seeded_shop: FakeShop
) -> None:
    """dlt's run would load the leftover package and drop this run's marks."""
    import dlt

    shop = seeded_shop
    del shop.orders[DELETED]
    pipeline = build_pipeline(isolated(tmp_path))
    pipeline.extract(dlt.resource([{"note": "left over"}], name="left_over"))

    with pytest.raises(ValueError, match="pending"):
        check(tmp_path, shop)

    assert pipeline.has_pending_data
    assert rows(
        tmp_path,
        "select count(*) from information_schema.tables"
        " where table_name = 'order_source_status'",
    ) == [(0,)]
