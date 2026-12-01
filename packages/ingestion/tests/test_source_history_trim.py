"""Trim a loaded source without dropping its dataset or resetting its loader."""

from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import dlt
import pytest
from dlt.destinations.exceptions import DatabaseException

from analytics_ingestion.kit.coverage import publish
from analytics_ingestion.shopify.client import HttpResponse
from analytics_ingestion.shopify.history_trim import (
    ConfirmedTrim,
    Trim,
    apply_trim,
    committed_trim,
    preview_trim,
)
from analytics_ingestion.shopify.jsonvalue import as_object, load_json
from analytics_ingestion.shopify.order_source import retained_ids, windowed
from tests.no_sleep import no_sleep
from tests.shopify_fakes import SHOP, FakeShop, order, refund
from tests.source_environment import write_settings
from tests.test_kit_coverage import NOON, coverage, ducklake
from tests.test_order_source import rows, run

FLOOR = Trim("shopify_orders", date(2026, 1, 1), ZoneInfo("America/Los_Angeles"))


class Searches:
    """The shop, recording the search of each order-ID listing request."""

    def __init__(self, shop: FakeShop) -> None:
        self.shop = shop
        self.seen: list[str] = []

    def post(
        self, url: str, body: bytes, headers: Mapping[str, str], timeout: float
    ) -> HttpResponse:
        sent = as_object(load_json(body, "request"), "request")
        variables = as_object(sent.get("variables") or {}, "variables")
        if "id createdAt processedAt" in str(sent.get("query")):
            self.seen.append(str(variables.get("search")))
        return self.shop.post(url, body, headers, timeout)


def test_trim_keeps_retained_orders_and_records_exact_counts(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, created="2026-01-01T07:30:00Z", refunds=[refund(7)]))
    shop.add(order(2, created="2026-01-01T08:00:00Z"))
    # This older order only exists in the unwindowed order-ID snapshot.
    shop.add(order(3, updated="2025-12-31T13:00:00Z", created="2025-12-31T12:00:00Z"))
    _ = run(tmp_path, shop)
    env = write_settings(tmp_path)
    pipeline = windowed().pipeline(env)

    searches = Searches(shop)

    def ids() -> Iterator[tuple[str, str]]:
        return retained_ids(env, FLOOR.instant, transport=searches, sleeper=no_sleep)

    counts = preview_trim(pipeline, FLOOR, ids())
    # Shopify lists only orders from the cutoff on, not the shop's whole history.
    floor = '"2026-01-01T08:00:00Z"'
    assert searches.seen == [f"(processed_at:>={floor} OR created_at:>={floor})"]
    assert counts["order_ids"] == 2
    assert counts["orders"] == 1
    assert counts["orders__lines"] == 1
    assert counts["orders__refunds"] == 1
    assert rows(tmp_path, "select count(*) from {s}.orders") == [(2,)]

    receipt = apply_trim(pipeline, FLOOR, ConfirmedTrim(counts, "original-run"), ids())

    assert receipt.run_id == "original-run"
    assert receipt.counts == counts
    for table in ("orders", "orders__lines", "order_ids"):
        assert rows(tmp_path, f"select shop_id, order_id from {{s}}.{table}") == [
            (SHOP, "gid://shopify/Order/2")
        ]
    assert rows(tmp_path, "select count(*) from {s}.orders__refunds") == [(0,)]
    assert apply_trim(pipeline, FLOOR, ConfirmedTrim(counts, "retry-run")) == receipt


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
    counts = preview_trim(pipeline, FLOOR, ())
    assert counts == {"orders": 1}
    _ = apply_trim(pipeline, FLOOR, ConfirmedTrim(counts, "legacy-date"), ())
    with pipeline.sql_client() as sql:
        found: object = sql.execute_sql("select id from raw.orders")
    assert found == [(2,)]


def test_trim_refuses_a_preview_that_no_longer_matches(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, created="2025-12-31T12:00:00Z"))
    _ = run(tmp_path, shop)
    pipeline = windowed().pipeline(write_settings(tmp_path))
    counts = preview_trim(pipeline, FLOOR, iter(()))
    shop.add(order(2, created="2025-12-31T13:00:00Z"))
    _ = run(tmp_path, shop)

    with pytest.raises(ValueError, match="counts changed"):
        _ = apply_trim(pipeline, FLOOR, ConfirmedTrim(counts, "stale-run"), iter(()))

    assert rows(tmp_path, "select count(*) from {s}.orders") == [(2,)]
    assert committed_trim(pipeline, FLOOR) is None


def test_trim_leaves_an_unfinished_dlt_package_and_raw_rows_alone(
    tmp_path: Path,
) -> None:
    shop = FakeShop()
    shop.add(order(1, created="2025-12-31T12:00:00Z"))
    _ = run(tmp_path, shop)
    pipeline = windowed().pipeline(write_settings(tmp_path))
    counts = preview_trim(pipeline, FLOOR, ())
    _ = pipeline.extract(dlt.resource([{"pending": True}], name="unfinished"))

    with pytest.raises(ValueError, match="A pending dlt package"):
        _ = apply_trim(pipeline, FLOOR, ConfirmedTrim(counts, "busy-run"), ())

    assert pipeline.has_pending_data
    assert rows(tmp_path, "select count(*) from {s}.orders") == [(1,)]
    assert committed_trim(pipeline, FLOOR) is None


def test_a_failed_receipt_write_rolls_back_the_deletion(tmp_path: Path) -> None:
    shop = FakeShop()
    shop.add(order(1, created="2025-12-31T12:00:00Z"))
    _ = run(tmp_path, shop)
    pipeline = windowed().pipeline(write_settings(tmp_path))
    counts = preview_trim(pipeline, FLOOR, iter(()))
    with pipeline.sql_client() as sql:
        _ = sql.execute_sql("create schema pipelines")
        _ = sql.execute_sql(
            "create table pipelines.source_history_trims (source varchar, "
            "retain_from date, reporting_time_zone varchar, run_id varchar, "
            "raw_table varchar, rows_removed bigint check (rows_removed = 0), "
            "revision varchar, recorded_at timestamptz)"
        )

    with pytest.raises(DatabaseException, match="CHECK constraint failed"):
        _ = apply_trim(pipeline, FLOOR, ConfirmedTrim(counts, "failed-run"), iter(()))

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
    assert preview_trim(pipeline, trim) == {"sessions": 0}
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
        _ = preview_trim(pipeline, wrong_zone)

    counts = preview_trim(pipeline, trim)
    assert counts == {"sessions": 1}
    receipt = apply_trim(pipeline, trim, ConfirmedTrim(counts, "report-run"))

    assert committed_trim(pipeline, trim) == receipt
    assert coverage(pipeline) == {trim.source: NOON}
    with pipeline.sql_client() as sql:
        sessions: object = sql.execute_sql("select day from raw.sessions")
        products: object = sql.execute_sql("select keeper from raw.products")
    assert sessions == [(trim.cutoff,)]
    assert products == [(True,)]
