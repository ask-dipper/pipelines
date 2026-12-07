"""ShopifyQL reports behind ``kit.windowed``: a window's shop-local days,
replaced whole, in a real offline DuckDB."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

from analytics_ingestion.kit.windowed import Metadata
from analytics_ingestion.kit.windowed import load as load_window
from analytics_ingestion.shopify import report_source
from analytics_ingestion.shopify.client import ShopifyClient
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.pipeline import Row
from analytics_ingestion.shopify.report_source import windowed
from analytics_ingestion.shopify.reports import ReportKind
from tests.duckdb_reads import raw_rows
from tests.source_environment import write_settings

SHOP = "gid://shopify/Shop/1"
ZONE = ZoneInfo("America/Los_Angeles")
DAY = date(2026, 10, 12)


def midnight(day: date) -> datetime:
    return datetime.combine(day, datetime.min.time(), ZONE).astimezone(UTC)


class Reports:
    """Stands in for the ShopifyQL readers; rows by shop-local day."""

    def __init__(self, kind: ReportKind = "sessions") -> None:
        self.kind = kind
        self.shop = SHOP
        self.rows: dict[date, list[Row]] = {}
        self.reads: list[date] = []
        self.fail: date | None = None

    def facts(self, _client: ShopifyClient) -> tuple[str, ZoneInfo]:
        return self.shop, ZONE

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
        "hour": midnight(day),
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
    source = f"shopify_{kind}"
    return raw_rows(root / "state" / source / "local" / f"{source}.duckdb", sql)


def load_days(
    root: Path, first: date, last: date, kind: ReportKind = "sessions"
) -> Metadata:
    """Load the window from ``first``'s shop midnight to ``last``'s end."""
    window = (midnight(first), midnight(last + timedelta(days=1)))
    return load_window(windowed(kind), write_settings(root), window)


def load(root: Path, day: date = DAY, kind: ReportKind = "sessions") -> Metadata:
    return load_days(root, day, day, kind)


def test_a_window_reads_every_shop_day_it_touches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)

    _ = load(tmp_path)
    # A UTC day straddles two Los Angeles days.
    utc_day = (datetime(2026, 10, 12, tzinfo=UTC), datetime(2026, 10, 13, tzinfo=UTC))
    _ = load_window(windowed("sessions"), write_settings(tmp_path), utc_day)

    assert reports.reads == [DAY, DAY - timedelta(days=1), DAY]


def test_a_window_touching_removed_shop_days_reads_only_retained_days(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)
    before = DAY - timedelta(days=1)
    reports.rows[before] = [row(before)]
    reports.rows[DAY] = [row()]
    source = windowed("sessions", retain_from=DAY)
    utc_day = (datetime(2026, 10, 12, tzinfo=UTC), datetime(2026, 10, 13, tzinfo=UTC))

    metadata = load_window(source, write_settings(tmp_path), utc_day)

    assert reports.reads == [DAY]
    assert metadata["sessions_rows"] == 1
    assert query(tmp_path, "select day from raw_shopify_sessions.sessions") == [(DAY,)]


def test_a_reload_replaces_its_days_and_empties_a_day_without_rows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)
    before = DAY - timedelta(days=1)
    reports.rows[DAY] = [row(), row(device="desktop")]
    reports.rows[before] = [row(before)]
    _ = load_days(tmp_path, before, DAY)

    reports.rows[DAY] = [row(sessions=7)]
    report = load(tmp_path)

    assert report["sessions_rows"] == 1
    assert query(
        tmp_path, "select sessions from raw_shopify_sessions.sessions order by day"
    ) == [(3,), (7,)]
    reports.rows[DAY] = []
    _ = load(tmp_path)
    assert query(tmp_path, "select day from raw_shopify_sessions.sessions") == [
        (before,)
    ]


def test_a_reload_leaves_another_shop_alone(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)
    reports.rows[DAY] = [row()]
    _ = load(tmp_path)

    reports.shop = "gid://shopify/Shop/2"
    reports.rows[DAY] = []
    _ = load(tmp_path)

    assert query(tmp_path, "select shop_id from raw_shopify_sessions.sessions") == [
        (SHOP,)
    ]


def test_an_empty_first_window_creates_the_table(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    Reports().install(monkeypatch)

    _ = load(tmp_path)

    assert query(tmp_path, "select count(*) from raw_shopify_sessions.sessions") == [
        (0,)
    ]


def test_each_row_carries_its_shop_zone_and_utc_day_bounds(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)
    # Daylight saving ends: the shop's day is 25 hours long.
    fall_back = date(2026, 11, 1)
    reports.rows[fall_back] = [row(fall_back)]

    _ = load(tmp_path, fall_back)

    assert query(
        tmp_path,
        "select shop_time_zone, day_start, day_end, is_day_closed"
        " from raw_shopify_sessions.sessions",
    ) == [
        (
            "America/Los_Angeles",
            datetime(2026, 11, 1, 7, tzinfo=UTC),
            datetime(2026, 11, 2, 8, tzinfo=UTC),
            True,
        )
    ]


def test_a_day_still_open_when_read_is_marked_partial(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)
    today = datetime.now(ZONE).date()
    reports.rows[today] = [row(today)]

    _ = load(tmp_path, today)

    assert query(
        tmp_path, "select is_day_closed from raw_shopify_sessions.sessions"
    ) == [(False,)]


def test_costs_are_in_the_shops_currency(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports("costs")
    reports.install(monkeypatch)
    reports.rows[DAY] = [{"day": DAY, "sale_id": "gid://shopify/Sale/1", "cost": 2}]

    _ = load(tmp_path, kind="costs")

    assert query(
        tmp_path, "select currency_code from raw_shopify_costs.costs", "costs"
    ) == [("USD",)]


def test_a_failed_read_keeps_the_rows_already_loaded(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    reports = Reports()
    reports.install(monkeypatch)
    reports.rows[DAY] = [row()]
    _ = load(tmp_path)

    reports.fail = DAY
    with pytest.raises(Exception, match="interrupted"):
        _ = load(tmp_path)

    assert query(tmp_path, "select sessions from raw_shopify_sessions.sessions") == [
        (3,)
    ]


def test_coverage_stops_at_the_end_of_the_last_finished_shop_day(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A New York reporting day ends at 21:00 in the Los Angeles shop, so its
    last shop day is read three hours short."""
    reports = Reports()
    reports.install(monkeypatch)
    new_york_day = (
        datetime(2026, 12, 1, 5, tzinfo=UTC),
        datetime(2026, 12, 2, 5, tzinfo=UTC),
    )

    metadata = load_window(windowed("sessions"), write_settings(tmp_path), new_york_day)

    assert reports.reads == [date(2026, 11, 30), date(2026, 12, 1)]
    # The end of the shop's 30 November, not of New York's 1 December.
    assert metadata["coverage_end"] == datetime(2026, 12, 1, 8, tzinfo=UTC).isoformat()


def test_a_window_of_whole_shop_days_is_covered_to_its_end(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    Reports().install(monkeypatch)

    metadata = load(tmp_path)

    assert metadata["coverage_end"] == midnight(DAY + timedelta(days=1)).isoformat()
