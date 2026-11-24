"""Daily report replacement, evidence and recovery in a real offline DuckDB."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.runtime import Target
from analytics_ingestion.kit.writes import Writes
from analytics_ingestion.shopify import report_source
from analytics_ingestion.shopify.client import ShopifyClient
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.pipeline import Row, pipeline
from analytics_ingestion.shopify.report_source import ReportRun, load_report
from analytics_ingestion.shopify.reports import ReportKind
from analytics_ingestion.shopify.settings import Settings, ShopifyCredentials

SHOP = "gid://shopify/Shop/1"
DAY = date(2026, 10, 12)
END = datetime(2026, 10, 14, 12, tzinfo=UTC)


def settings(root: Path, kind: ReportKind = "sessions") -> Settings:
    source = f"shopify_{kind}"
    return Settings(
        ShopifyCredentials("fixture.myshopify.com", "fixture-token-only-0000000"),
        f"{source}_raw",
        Target(source, "local", root / source, None),
    )


class Reports:
    def __init__(self, kind: ReportKind = "sessions") -> None:
        self.kind = kind
        self.shop = SHOP
        self.zone = ZoneInfo("America/Los_Angeles")
        self.rows: dict[date, list[Row]] = {}
        self.reads: list[date] = []
        self.fail: date | None = None

    def facts(self, _client: ShopifyClient) -> tuple[str, ZoneInfo]:
        return self.shop, self.zone

    def read(
        self, _client: ShopifyClient, kind: ReportKind, day: date, _zone: ZoneInfo
    ) -> list[Row]:
        assert kind == self.kind
        self.reads.append(day)
        if self.fail == day:
            raise SourceError("fixture interrupted report")
        return self.rows.get(day, [])

    def currency(self, _client: ShopifyClient) -> str:
        return "USD"

    def install(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setattr(report_source, "report_shop", self.facts)
        monkeypatch.setattr(report_source, "report_rows", self.read)
        monkeypatch.setattr(report_source, "shop_currency", self.currency)


def row(day: date = DAY, sessions: int = 3, device: str = "mobile") -> Row:
    return {
        "day": day,
        "hour": datetime.combine(
            day, datetime.min.time(), ZoneInfo("America/Los_Angeles")
        ),
        "device_type": device,
        "country_code": "US",
        "traffic_type": "direct",
        "marketing_channel": None,
        "is_bot": False,
        "sessions": sessions,
        "sessions_with_cart_additions": 1,
        "sessions_that_reached_checkout": 1,
        "sessions_that_completed_checkout": 1,
    }


def query(
    root: Path, sql: str, kind: ReportKind = "sessions"
) -> list[tuple[object, ...]]:
    with pipeline(settings(root, kind), kind).sql_client() as client:
        return [tuple(r) for r in (client.execute_sql(sql) or [])]


def load(root: Path, day: date = DAY, kind: ReportKind = "sessions") -> None:
    _ = load_report(settings(root, kind), kind, ReportRun("fixture-run", END, day=day))


def test_repeat_replaces_groups_and_empty_day_without_touching_other_days(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)
    reports.rows[DAY] = [row(), row(device="desktop")]
    reports.rows[DAY - timedelta(days=1)] = [row(DAY - timedelta(days=1))]
    load(tmp_path)
    load(tmp_path, DAY - timedelta(days=1))
    reports.rows[DAY] = [row(sessions=7)]
    load(tmp_path)
    assert query(
        tmp_path, "select sessions from shopify_sessions_raw.sessions order by day"
    ) == [(3,), (7,)]
    reports.rows[DAY] = []
    load(tmp_path)
    assert query(tmp_path, "select sessions from shopify_sessions_raw.sessions") == [
        (3,)
    ]
    assert query(
        tmp_path,
        (
            "select rows_loaded from shopify_sessions_raw.sessions_report_days "
            "where day = DATE '2026-10-12'"
        ),
    ) == [(0,)]


def test_replacement_is_scoped_to_the_shop(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)
    reports.rows[DAY] = [row()]
    load(tmp_path)
    reports.shop = "gid://shopify/Shop/2"
    reports.rows[DAY] = []
    load(tmp_path)
    assert query(tmp_path, "select shop_id from shopify_sessions_raw.sessions") == [
        (SHOP,)
    ]


def test_initial_empty_day_creates_declared_tables(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)
    load(tmp_path)
    assert query(tmp_path, "select count(*) from shopify_sessions_raw.sessions") == [
        (0,)
    ]
    assert query(
        tmp_path,
        "select is_closed, rows_loaded from shopify_sessions_raw.sessions_report_days",
    ) == [(True, 0)]


def test_first_refresh_loads_recent_days_and_reports_remaining_history(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)
    run = ReportRun("first", END, start=datetime(2026, 10, 10, 7, tzinfo=UTC))
    summary = load_report(settings(tmp_path), "sessions", run)
    assert reports.reads == [date(2026, 10, 13), date(2026, 10, 14), date(2026, 10, 10)]
    assert summary.metadata()["missing_closed_days"] == 2
    assert summary.metadata()["oldest_missing_day"] == "2026-10-11"


def test_refresh_reloads_recent_days_and_repairs_oldest_gap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)
    load(tmp_path, date(2026, 10, 11))
    load(tmp_path, date(2026, 10, 12))
    reports.reads.clear()
    run = ReportRun("refresh", END, start=datetime(2026, 10, 10, 7, tzinfo=UTC))
    _ = load_report(settings(tmp_path), "sessions", run)
    assert reports.reads == [date(2026, 10, 13), date(2026, 10, 14), date(2026, 10, 10)]
    reports.reads.clear()
    _ = load_report(settings(tmp_path), "sessions", run)
    assert reports.reads == [date(2026, 10, 13), date(2026, 10, 14)]


def test_report_evidence_stays_independent_in_a_shared_schema(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)
    shared = settings(tmp_path)
    _ = load_report(shared, "sessions", ReportRun("sessions", END, day=DAY))
    reports.kind = "landing_pages"
    reports.reads.clear()
    run = ReportRun("landing", END, start=datetime(2026, 10, 12, 7, tzinfo=UTC))
    _ = load_report(shared, "landing_pages", run)
    assert DAY in reports.reads
    assert query(
        tmp_path, "select count(*) from shopify_sessions_raw.sessions_report_days"
    ) == [(1,)]
    assert query(
        tmp_path, "select count(*) from shopify_sessions_raw.landing_pages_report_days"
    ) == [(3,)]


def test_source_failure_preserves_old_rows_and_evidence(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)
    reports.rows[DAY] = [row()]
    load(tmp_path)
    reports.fail = DAY
    with pytest.raises(SourceError, match="interrupted"):
        load(tmp_path)
    assert query(tmp_path, "select sessions from shopify_sessions_raw.sessions") == [
        (3,)
    ]
    assert query(
        tmp_path, "select count(*) from shopify_sessions_raw.sessions_report_days"
    ) == [(1,)]


def test_retry_after_data_load_before_evidence_reloads_missing_day(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)
    reports.rows[DAY] = [row()]
    original = Writes.run
    calls = 0

    def interrupt(self: Writes, data: object) -> object:
        nonlocal calls
        calls += 1
        if calls == 2:
            raise RuntimeError("before evidence")
        return original(self, data)

    with monkeypatch.context() as scoped:
        scoped.setattr(Writes, "run", interrupt)
        with pytest.raises(RuntimeError, match="before evidence"):
            load(tmp_path)
    reports.rows[DAY] = [row(sessions=9)]
    load(tmp_path)
    assert query(tmp_path, "select sessions from shopify_sessions_raw.sessions") == [
        (9,)
    ]
    assert query(
        tmp_path, "select rows_loaded from shopify_sessions_raw.sessions_report_days"
    ) == [(1,)]


def test_pending_package_finishes_before_reading_new_data(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)
    reports.rows[DAY] = [row(sessions=1)]
    original = Pipeline.load

    def fail_load(_self: Pipeline, *_args: object, **_kwargs: object) -> None:
        raise RuntimeError("fixture interrupted load")

    with monkeypatch.context() as scoped:
        scoped.setattr(Pipeline, "load", fail_load)
        with pytest.raises(RuntimeError, match="interrupted load"):
            load(tmp_path)
    assert pipeline(settings(tmp_path), "sessions").has_pending_data
    reports.rows[DAY] = [row(sessions=8)]

    # The first new read must see the old package already loaded.
    def read(
        client: ShopifyClient, kind: ReportKind, day: date, zone: ZoneInfo
    ) -> list[Row]:
        assert query(
            tmp_path, "select sessions from shopify_sessions_raw.sessions"
        ) == [(1,)]
        return reports.read(client, kind, day, zone)

    monkeypatch.setattr(report_source, "report_rows", read)
    assert Pipeline.load is original
    load(tmp_path)
    assert query(tmp_path, "select sessions from shopify_sessions_raw.sessions") == [
        (8,)
    ]


def test_landing_pages_share_empty_replacement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports("landing_pages")
    reports.install(monkeypatch)
    reports.rows[DAY] = [
        {
            "day": DAY,
            "landing_page_type": "product",
            "landing_page_path": "/products/a",
            "is_bot": False,
            "sessions": 4,
            "bounces": 1,
            "pageviews": 8,
            "sessions_with_cart_additions": 2,
            "sessions_that_completed_checkout": 1,
        }
    ]
    load(tmp_path, kind="landing_pages")
    reports.rows[DAY] = []
    load(tmp_path, kind="landing_pages")
    assert query(
        tmp_path,
        "select count(*) from shopify_landing_pages_raw.landing_pages",
        "landing_pages",
    ) == [(0,)]


def test_dst_day_evidence_uses_shop_midnights(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)
    _ = load_report(
        settings(tmp_path),
        "sessions",
        ReportRun("dst", datetime(2026, 11, 3, tzinfo=UTC), day=date(2026, 11, 1)),
    )
    assert query(
        tmp_path,
        "select window_start, window_end "
        "from shopify_sessions_raw.sessions_report_days",
    ) == [(datetime(2026, 11, 1, 7, tzinfo=UTC), datetime(2026, 11, 2, 8, tzinfo=UTC))]


def test_invalid_run_and_future_day_fail_before_extraction(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with pytest.raises(ValueError):
        ReportRun("bad", END)
    with pytest.raises(ValueError):
        ReportRun("bad", END.replace(tzinfo=None), day=DAY)
    reports = Reports()
    reports.install(monkeypatch)
    with pytest.raises(ValueError, match="future"):
        load(tmp_path, date(2026, 10, 20))
    assert reports.reads == []


def sale(number: int, amount: str = "4.50", day: date = DAY) -> Row:
    return {
        "day": day,
        "sale_id": f"gid://shopify/Sale/{number}",
        "cost": Decimal(amount),
    }


def test_costs_load_per_sale_in_the_shop_currency_and_replace_their_day(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports("costs")
    reports.install(monkeypatch)
    reports.rows[DAY] = [sale(11), sale(12, "0.00")]
    load(tmp_path, kind="costs")
    assert query(
        tmp_path,
        "select shop_id, day, sale_id, cost, currency_code "
        "from shopify_costs_raw.costs order by sale_id",
        "costs",
    ) == [
        (SHOP, DAY, "gid://shopify/Sale/11", Decimal("4.5"), "USD"),
        (SHOP, DAY, "gid://shopify/Sale/12", Decimal(0), "USD"),
    ]

    # A reread of the day replaces it, so a sale Shopify no longer reports goes.
    reports.rows[DAY] = [sale(11, "5.25")]
    load(tmp_path, kind="costs")

    assert query(
        tmp_path, "select sale_id, cost from shopify_costs_raw.costs", "costs"
    ) == [("gid://shopify/Sale/11", Decimal("5.25"))]
    assert query(
        tmp_path,
        "select rows_loaded, is_closed from shopify_costs_raw.costs_report_days",
        "costs",
    ) == [(1, True)]


def test_store_credit_transactions_load_with_their_own_currency(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    kind: ReportKind = "store_credit_transactions"
    reports = Reports(kind)
    reports.install(monkeypatch)
    reports.rows[DAY] = [
        {
            "day": DAY,
            "store_credit_id": "7",
            "occurred_at": datetime(2026, 10, 12, 16, 30, tzinfo=UTC),
            "store_credit_event": "Order refund",
            "store_credit_source": "Shopify",
            "currency_code": "CAD",
            "store_credit_expires_at": None,
            "customer_id": "gid://shopify/Customer/42",
            "order_id": "gid://shopify/Order/1001",
            "company_id": None,
            "company_location_id": None,
            "credited_store_credit_value": Decimal("12.00"),
            "debited_store_credit_value": None,
            "expired_store_credit_value": Decimal(0),
        }
    ]
    load(tmp_path, kind=kind)

    assert query(
        tmp_path,
        "select store_credit_id, customer_id, currency_code, "
        "credited_store_credit_value, debited_store_credit_value "
        "from shopify_store_credit_transactions_raw.store_credit_transactions",
        kind,
    ) == [("7", "gid://shopify/Customer/42", "CAD", Decimal(12), None)]
    assert query(
        tmp_path,
        "select rows_loaded from "
        "shopify_store_credit_transactions_raw.store_credit_transactions_report_days",
        kind,
    ) == [(1,)]


@pytest.mark.parametrize(
    "kind", ["gift_cards", "store_credit_summaries", "subscriptions"]
)
def test_finance_totals_create_their_tables_on_an_empty_day(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, kind: ReportKind
) -> None:
    Reports(kind).install(monkeypatch)
    load(tmp_path, kind=kind)
    assert query(tmp_path, f"select count(*) from shopify_{kind}_raw.{kind}", kind) == [
        (0,)
    ]


def stock(item: int, location: int, end: int | None, day: date = DAY) -> Row:
    return {
        "day": day,
        "inventory_item_id": f"gid://shopify/InventoryItem/{item}",
        "location_id": f"gid://shopify/Location/{location}",
        "starting_units": 4,
        "ending_units": end,
    }


def test_inventory_history_loads_stock_per_item_and_location_by_day(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports("inventory_history")
    reports.install(monkeypatch)
    before = DAY - timedelta(days=1)
    reports.rows[before] = [stock(1, 1, 4, before)]
    reports.rows[DAY] = [stock(1, 1, 2), stock(1, 2, None)]
    load(tmp_path, before, "inventory_history")
    load(tmp_path, kind="inventory_history")

    # A reread of the day replaces it and leaves the other days alone.
    reports.rows[DAY] = [stock(1, 1, -1)]
    load(tmp_path, kind="inventory_history")

    assert query(
        tmp_path,
        "select day, inventory_item_id, location_id, starting_units, ending_units "
        "from shopify_inventory_history_raw.inventory_history order by day",
        "inventory_history",
    ) == [
        (before, "gid://shopify/InventoryItem/1", "gid://shopify/Location/1", 4, 4),
        (DAY, "gid://shopify/InventoryItem/1", "gid://shopify/Location/1", 4, -1),
    ]
    assert query(
        tmp_path,
        "select rows_loaded from shopify_inventory_history_raw."
        "inventory_history_report_days where day = DATE '2026-10-12'",
        "inventory_history",
    ) == [(1,)]
