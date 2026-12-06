"""Trim a loaded source without dropping its dataset or resetting its loader."""

from datetime import UTC, date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import dlt
import pytest
from dlt.destinations.exceptions import DatabaseException

from analytics_ingestion.kit.coverage import publish
from analytics_ingestion.kit.history_trim import (
    ConfirmedTrim,
    Trim,
    apply_trim,
    committed_trim,
    preview_trim,
)
from analytics_ingestion.kit.windowed import pipeline as windowed_pipeline
from analytics_ingestion.shopify.history_trim import ORDERS, report
from tests.shopify_fakes import SHOP, FakeShop, order, refund
from tests.source_environment import write_settings
from tests.test_kit_coverage import NOON, coverage, ducklake
from tests.test_order_source import rows, run

FLOOR = Trim("shopify_orders", date(2026, 1, 1), ZoneInfo("America/Los_Angeles"))
SESSIONS = report("sessions")


def test_trim_keeps_retained_orders_and_records_exact_counts(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, created="2026-01-01T07:30:00Z", refunds=[refund(7)]))
    shop.add(order(2, created="2026-01-01T08:00:00Z"))
    # This older order only exists in the unwindowed order-ID snapshot.
    shop.add(order(3, updated="2025-12-31T13:00:00Z", created="2025-12-31T12:00:00Z"))
    _ = run(tmp_path, shop)
    pipeline = windowed_pipeline("shopify_orders", write_settings(tmp_path))

    counts = preview_trim(pipeline, FLOOR, ORDERS)
    # Order 3 never loaded into orders, so its ID waits for the next load.
    assert counts["order_ids"] == 1
    assert counts["orders"] == 1
    assert counts["orders__lines"] == 1
    assert counts["orders__refunds"] == 1
    assert rows(tmp_path, "select count(*) from {s}.orders") == [(2,)]

    receipt = apply_trim(pipeline, FLOOR, ORDERS, ConfirmedTrim(counts, "original-run"))

    assert receipt.run_id == "original-run"
    assert receipt.counts == counts
    for table in ("orders", "orders__lines"):
        assert rows(tmp_path, f"select shop_id, order_id from {{s}}.{table}") == [
            (SHOP, "gid://shopify/Order/2")
        ]
    assert rows(
        tmp_path, "select shop_id, order_id from {s}.order_ids order by order_id"
    ) == [(SHOP, "gid://shopify/Order/2"), (SHOP, "gid://shopify/Order/3")]
    assert rows(tmp_path, "select count(*) from {s}.orders__refunds") == [(0,)]
    assert (
        apply_trim(pipeline, FLOOR, ORDERS, ConfirmedTrim(counts, "retry-run"))
        == receipt
    )


def test_order_ids_without_orders_have_nothing_to_trim(tmp_path: Path) -> None:
    pipeline = ducklake(tmp_path)
    _ = pipeline.run(
        dlt.resource([{"shop_id": SHOP, "order_id": "1"}], name="order_ids")
    )
    assert preview_trim(pipeline, FLOOR, ORDERS) == {}


def test_a_legacy_order_without_a_processed_date_uses_creation(tmp_path: Path) -> None:
    pipeline = ducklake(tmp_path)
    _ = pipeline.run(
        dlt.resource(
            [
                {
                    "id": 1,
                    "created_at": datetime(2025, 12, 31, 20, tzinfo=UTC),
                    "processed_at": None,
                },
                {"id": 2, "created_at": FLOOR.instant, "processed_at": FLOOR.instant},
            ],
            name="orders",
        )
    )
    counts = preview_trim(pipeline, FLOOR, ORDERS)
    assert counts == {"orders": 1}
    _ = apply_trim(pipeline, FLOOR, ORDERS, ConfirmedTrim(counts, "legacy-date"))
    with pipeline.sql_client() as sql:
        found: object = sql.execute_sql("select id from raw.orders")
    assert found == [(2,)]


def test_trim_refuses_a_preview_that_no_longer_matches(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, created="2025-12-31T12:00:00Z"))
    _ = run(tmp_path, shop)
    pipeline = windowed_pipeline("shopify_orders", write_settings(tmp_path))
    counts = preview_trim(pipeline, FLOOR, ORDERS)
    shop.add(order(2, created="2025-12-31T13:00:00Z"))
    _ = run(tmp_path, shop)

    with pytest.raises(ValueError, match="counts changed"):
        _ = apply_trim(pipeline, FLOOR, ORDERS, ConfirmedTrim(counts, "stale-run"))

    assert rows(tmp_path, "select count(*) from {s}.orders") == [(2,)]
    assert committed_trim(pipeline, FLOOR) is None


def test_trim_leaves_an_unfinished_dlt_package_and_raw_rows_alone(
    tmp_path: Path,
) -> None:
    shop = FakeShop()
    shop.add(order(1, created="2025-12-31T12:00:00Z"))
    _ = run(tmp_path, shop)
    pipeline = windowed_pipeline("shopify_orders", write_settings(tmp_path))
    counts = preview_trim(pipeline, FLOOR, ORDERS)
    _ = pipeline.extract(dlt.resource([{"pending": True}], name="unfinished"))

    with pytest.raises(ValueError, match="A pending dlt package"):
        _ = apply_trim(pipeline, FLOOR, ORDERS, ConfirmedTrim(counts, "busy-run"))

    assert pipeline.has_pending_data
    assert rows(tmp_path, "select count(*) from {s}.orders") == [(1,)]
    assert committed_trim(pipeline, FLOOR) is None


def test_a_failed_receipt_write_rolls_back_the_deletion(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, created="2025-12-31T12:00:00Z"))
    _ = run(tmp_path, shop)
    pipeline = windowed_pipeline("shopify_orders", write_settings(tmp_path))
    counts = preview_trim(pipeline, FLOOR, ORDERS)
    with pipeline.sql_client() as sql:
        _ = sql.execute_sql("create schema pipelines")
        _ = sql.execute_sql(
            "create table pipelines.source_history_trims (source varchar, "
            "retain_from date, reporting_time_zone varchar, run_id varchar, "
            "raw_table varchar, rows_removed bigint check (rows_removed = 0), "
            "revision varchar, recorded_at timestamptz)"
        )

    with pytest.raises(DatabaseException, match="CHECK constraint failed"):
        _ = apply_trim(pipeline, FLOOR, ORDERS, ConfirmedTrim(counts, "failed-run"))

    for table in ("orders", "orders__lines", "order_ids"):
        assert rows(tmp_path, f"select count(*) from {{s}}.{table}") == [(1,)]
    assert committed_trim(pipeline, FLOOR) is None


def test_a_report_loaded_from_july_has_nothing_before_a_january_cutoff(
    tmp_path: Path,
) -> None:
    pipeline = ducklake(tmp_path)
    trim = Trim("shopify_sessions", FLOOR.cutoff, FLOOR.zone)
    july = date(2026, 7, 1)
    _ = pipeline.run(
        dlt.resource(
            [
                {"day": july, "shop_time_zone": trim.zone.key},
            ],
            name="sessions",
        )
    )
    assert preview_trim(pipeline, trim, SESSIONS) == {"sessions": 0}
    assert committed_trim(pipeline, trim) is None
    with pipeline.sql_client() as sql:
        dates: object = sql.execute_sql("select day from raw.sessions")
    assert dates == [(july,)]


def test_ducklake_report_trim_keeps_coverage_and_unrelated_rows(tmp_path: Path) -> None:
    pipeline = ducklake(tmp_path)
    trim = Trim("shopify_sessions", FLOOR.cutoff, FLOOR.zone)
    _ = pipeline.run(
        [
            dlt.resource(
                [
                    {"day": date(2025, 12, 31), "shop_time_zone": trim.zone.key},
                    {"day": trim.cutoff, "shop_time_zone": trim.zone.key},
                ],
                name="sessions",
            ),
            dlt.resource([{"keeper": True}], name="products"),
        ]
    )
    publish(pipeline, trim.source, NOON)
    wrong_zone = Trim(trim.source, trim.cutoff, ZoneInfo("America/New_York"))

    with pytest.raises(ValueError, match="shop time zone does not match"):
        _ = preview_trim(pipeline, wrong_zone, SESSIONS)

    counts = preview_trim(pipeline, trim, SESSIONS)
    assert counts == {"sessions": 1}
    receipt = apply_trim(pipeline, trim, SESSIONS, ConfirmedTrim(counts, "report-run"))

    assert committed_trim(pipeline, trim) == receipt
    assert coverage(pipeline) == {trim.source: NOON}
    with pipeline.sql_client() as sql:
        sessions: object = sql.execute_sql("select day from raw.sessions")
        products: object = sql.execute_sql("select keeper from raw.products")
    assert sessions == [(trim.cutoff,)]
    assert products == [(True,)]
