"""Independent report configuration and shop-calendar history labels."""

from collections.abc import Callable
from datetime import UTC, date, datetime

import pytest

from analytics_client_config import (
    ConfigError,
    Schedule,
    ShopifyReport,
    Sources,
    parse,
)

BASE = """version: 1
client: example
reporting_time_zone: America/New_York
warehouse: ducklake
"""


def test_reports_are_independently_enabled_and_manual_by_default() -> None:
    empty = parse(BASE)
    assert not empty.enabled("shopify_sessions")
    assert not empty.enabled("shopify_landing_pages")
    config = parse(BASE + "sources:\n  shopify_sessions:\n")
    assert config.sources.enabled == ("shopify_sessions",)
    assert config.sources.shopify_sessions is not None
    assert config.sources.shopify_sessions.schedule is None
    assert config.sources.shopify_sessions.history_start is None
    assert config.sources.shopify_landing_pages is None


@pytest.mark.parametrize("quoted", [False, True])
def test_reports_parse_dates_separately_from_schedule_instants(quoted: bool) -> None:
    label = '"2024-03-10"' if quoted else "2024-03-10"
    config = parse(
        BASE + "sources:\n  shopify_sessions:\n"
        f"    history_start: {label}\n"
        "    schedule: {start: '2024-03-10T05:00:00Z', refresh: hourly}\n"
        "  shopify_landing_pages:\n"
        "    schedule: {start: '2024-03-10T05:00:00Z', refresh: weekly}\n"
    )
    sessions = config.sources.shopify_sessions
    landing = config.sources.shopify_landing_pages
    assert sessions is not None and landing is not None
    assert sessions.history_start == date(2024, 3, 10)
    assert sessions.schedule == Schedule(datetime(2024, 3, 10, 5, tzinfo=UTC), "hourly")
    assert landing.history_start is None
    assert landing.schedule == Schedule(datetime(2024, 3, 10, 5, tzinfo=UTC), "weekly")
    assert config.sources.enabled == ("shopify_landing_pages", "shopify_sessions")


@pytest.mark.parametrize("source", ["shopify_sessions", "shopify_landing_pages"])
@pytest.mark.parametrize(
    "value",
    [
        "'2024-02-30'",
        "2024-02-30",
        "'20240310'",
        "'2024-W10-7'",
        "'2024-3-10'",
        "2024-03-10T00:00:00Z",
        "'2024-03-10T00:00:00Z'",
        "null",
        "true",
        "123",
    ],
)
def test_history_start_rejects_non_dates(source: str, value: str) -> None:
    with pytest.raises(
        ConfigError, match=rf"sources\.{source}\.history_start.*YYYY-MM-DD"
    ):
        _ = parse(BASE + f"sources:\n  {source}:\n    history_start: {value}\n")


@pytest.mark.parametrize("source", ["shopify_sessions", "shopify_landing_pages"])
def test_report_schedule_requires_an_aware_instant(source: str) -> None:
    with pytest.raises(ConfigError, match=rf"sources\.{source}\.schedule\.start"):
        _ = parse(
            BASE + f"sources:\n  {source}:\n    schedule: {{start: 2024-03-10}}\n"
        )


@pytest.mark.parametrize("source", ["shopify_sessions", "shopify_landing_pages"])
def test_report_options_reject_unknown_fields(source: str) -> None:
    with pytest.raises(ConfigError, match=rf"sources\.{source}\.zone is not a setting"):
        _ = parse(BASE + f"sources:\n  {source}: {{zone: UTC}}\n")


def test_costs_are_a_report_of_their_own_in_the_hourly_lane() -> None:
    config = parse(
        BASE + "sources:\n  shopify_costs:\n"
        "    history_start: 2024-03-10\n"
        "    schedule: {start: '2024-03-10T05:00:00Z', refresh: hourly}\n"
    )

    costs = config.sources.shopify_costs
    assert costs is not None
    assert config.sources.enabled == ("shopify_costs",)
    assert costs.history_start == date(2024, 3, 10)
    assert costs.schedule == Schedule(datetime(2024, 3, 10, 5, tzinfo=UTC), "hourly")
    assert parse(BASE).sources.shopify_costs is None


def test_costs_run_no_faster_than_hourly() -> None:
    with pytest.raises(ConfigError, match="hourly, daily, weekly"):
        _ = parse(
            BASE + "sources:\n  shopify_costs:\n"
            "    schedule: {start: '2024-03-10T05:00:00Z', refresh: every_5_minutes}\n"
        )


# Each finance report, how to read its options, and its fastest refresh.
FINANCE: dict[str, tuple[Callable[[Sources], ShopifyReport | None], str, str]] = {
    "shopify_gift_cards": (lambda s: s.shopify_gift_cards, "daily", "hourly"),
    "shopify_store_credit_summaries": (
        lambda s: s.shopify_store_credit_summaries,
        "daily",
        "hourly",
    ),
    "shopify_store_credit_transactions": (
        lambda s: s.shopify_store_credit_transactions,
        "hourly",
        "every_15_minutes",
    ),
    "shopify_subscriptions": (lambda s: s.shopify_subscriptions, "daily", "hourly"),
}


@pytest.mark.parametrize("source", FINANCE)
def test_finance_reports_are_reports_of_their_own(source: str) -> None:
    pick, fastest, too_fast = FINANCE[source]
    config = parse(
        BASE + f"sources:\n  {source}:\n"
        "    history_start: 2024-03-10\n"
        f"    schedule: {{start: '2024-03-10T05:00:00Z', refresh: {fastest}}}\n"
    )

    report = pick(config.sources)
    assert report is not None
    assert config.sources.enabled == (source,)
    assert report.history_start == date(2024, 3, 10)
    with pytest.raises(ConfigError, match="schedule.refresh"):
        _ = parse(
            BASE + f"sources:\n  {source}:\n"
            f"    schedule: {{start: '2024-03-10T05:00:00Z', refresh: {too_fast}}}\n"
        )


def test_inventory_history_is_a_report_of_its_own_in_the_hourly_lane() -> None:
    config = parse(
        BASE + "sources:\n  shopify_inventory_history:\n"
        "    history_start: 2024-03-10\n"
        "    schedule: {start: '2024-03-10T05:00:00Z', refresh: daily}\n"
    )

    history = config.sources.shopify_inventory_history
    assert history is not None
    assert config.sources.enabled == ("shopify_inventory_history",)
    assert history.history_start == date(2024, 3, 10)
    assert history.schedule == Schedule(datetime(2024, 3, 10, 5, tzinfo=UTC), "daily")
    assert parse(BASE).sources.shopify_inventory_history is None
    with pytest.raises(ConfigError, match="hourly, daily, weekly"):
        _ = parse(
            BASE + "sources:\n  shopify_inventory_history:\n"
            "    schedule: {start: '2024-03-10T05:00:00Z', refresh: every_5_minutes}\n"
        )
