"""ShopifyQL report configuration: each report is its own windowed source."""

from collections.abc import Callable
from datetime import date

import pytest

from analytics_client_config import ConfigError, Sources, Windowed, parse
from analytics_client_config.sources import shopify

BASE = """version: 1
client: example
reporting_time_zone: America/New_York
warehouse: ducklake
"""
# Each report, how to read its options, its fastest refresh and one too fast.
REPORTS: dict[str, tuple[Callable[[Sources], Windowed | None], str, str]] = {
    "shopify_sessions": (
        lambda s: s.get(shopify.SESSIONS),
        "every_15_minutes",
        "every_5_minutes",
    ),
    "shopify_landing_pages": (
        lambda s: s.get(shopify.LANDING_PAGES),
        "daily",
        "hourly",
    ),
    "shopify_costs": (lambda s: s.get(shopify.COSTS), "hourly", "every_15_minutes"),
    "shopify_inventory_history": (
        lambda s: s.get(shopify.INVENTORY_HISTORY),
        "hourly",
        "every_15_minutes",
    ),
    "shopify_gift_cards": (lambda s: s.get(shopify.GIFT_CARDS), "daily", "hourly"),
    "shopify_store_credit_summaries": (
        lambda s: s.get(shopify.STORE_CREDIT_SUMMARIES),
        "daily",
        "hourly",
    ),
    "shopify_store_credit_transactions": (
        lambda s: s.get(shopify.STORE_CREDIT_TRANSACTIONS),
        "hourly",
        "every_15_minutes",
    ),
    "shopify_subscriptions": (
        lambda s: s.get(shopify.SUBSCRIPTIONS),
        "daily",
        "hourly",
    ),
}


@pytest.mark.parametrize("source", REPORTS)
def test_a_report_is_its_first_day_and_a_refresh(source: str) -> None:
    pick, fastest, too_fast = REPORTS[source]
    config = parse(
        BASE + f"sources:\n  {source}:\n    history_start: 2024-03-10\n"
        f"    schedule: {{refresh: {fastest}}}\n"
    )

    report = pick(config.sources)
    assert report is not None
    assert config.sources.enabled == (source,)
    assert report.history_start == date(2024, 3, 10)
    assert report.schedule is not None and report.schedule.refresh == fastest
    assert pick(parse(BASE).sources) is None
    with pytest.raises(ConfigError, match="schedule.refresh"):
        _ = parse(
            BASE + f"sources:\n  {source}:\n    history_start: 2024-03-10\n"
            f"    schedule: {{refresh: {too_fast}}}\n"
        )


@pytest.mark.parametrize("source", ["shopify_sessions", "shopify_costs"])
def test_a_report_needs_its_first_day(source: str) -> None:
    with pytest.raises(ConfigError, match=rf"sources\.{source}\.history_start"):
        _ = parse(BASE + f"sources:\n  {source}:\n")


@pytest.mark.parametrize("source", ["shopify_sessions", "shopify_landing_pages"])
def test_a_report_schedule_takes_no_start(source: str) -> None:
    with pytest.raises(ConfigError, match=rf"sources\.{source}\.schedule\.start"):
        _ = parse(
            BASE + f"sources:\n  {source}:\n    history_start: 2024-03-10\n"
            "    schedule: {start: '2024-03-10T05:00:00Z', refresh: daily}\n"
        )


@pytest.mark.parametrize("source", ["shopify_sessions", "shopify_landing_pages"])
def test_report_options_reject_unknown_fields(source: str) -> None:
    with pytest.raises(ConfigError, match=rf"sources\.{source}\.zone is not a setting"):
        _ = parse(
            BASE + f"sources:\n  {source}: {{history_start: 2024-03-10, zone: UTC}}\n"
        )
