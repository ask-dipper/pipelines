"""Every source set by a first day and a refresh cadence reads its block the
same way. The sources are found from ``Sources``, so a new one is covered
without a test of its own."""

from datetime import date
from typing import cast

import pytest

from analytics_client_config import (
    CADENCES,
    DEFAULT_REGISTRY,
    FASTEST,
    LANES,
    ConfigError,
    Refresh,
    Windowed,
    parse,
)
from analytics_client_config.options import parse_windowed
from tests.test_config import MINIMAL

WINDOWED = [
    decl.name
    for decl in DEFAULT_REGISTRY.declarations.values()
    if decl.parse is parse_windowed and not decl.takes_connections
]
DAY = date(2024, 6, 1)
TRIM_SOURCES = (
    "shopify_orders",
    "shopify_inventory_history",
    "shopify_sessions",
    "shopify_landing_pages",
)


def block(source: str, settings: str) -> Windowed | None:
    config = parse(MINIMAL + f"sources:\n  {source}: {settings}\n")
    return cast(Windowed | None, config.sources.raw(source))


def test_the_sources_set_by_a_first_day_are_found() -> None:
    assert {
        "shopify_orders",
        "meta_ads_objects",
        "meta_ads_insights",
        "meta_ads_breakdowns",
        "meta_ads_hourly",
        "roster",
        "rivo",
    } <= set(WINDOWED)


@pytest.mark.parametrize("source", WINDOWED)
def test_a_source_takes_a_first_day_and_an_optional_refresh_cadence(
    source: str,
) -> None:
    fastest = FASTEST[LANES[source]]
    scheduled = f"{{history_start: {DAY}, schedule: {{refresh: {fastest}}}}}"
    assert block(source, f"{{history_start: {DAY}}}") == Windowed(DAY, None)
    assert block(source, scheduled) == Windowed(DAY, Refresh(fastest))


@pytest.mark.parametrize("source", TRIM_SOURCES)
def test_supported_sources_can_keep_a_later_start_with_a_retention_floor(
    source: str,
) -> None:
    options = block(source, f"{{history_start: {DAY}, retain_from: '2024-01-01'}}")
    assert options is not None
    assert options.history_start == DAY
    assert options.retain_from == date(2024, 1, 1)


@pytest.mark.parametrize("source", TRIM_SOURCES)
def test_history_cannot_start_before_the_retention_floor(source: str) -> None:
    with pytest.raises(
        ConfigError, match=r"history_start must be on or after retain_from"
    ):
        _ = block(source, f"{{history_start: {DAY}, retain_from: '2024-06-02'}}")


@pytest.mark.parametrize(
    "source", ["shopify_products", "shopify_costs", "meta_ads_insights"]
)
def test_other_sources_do_not_accept_a_retention_floor(source: str) -> None:
    with pytest.raises(ConfigError, match=r"retain_from is not a setting"):
        _ = block(source, "{retain_from: '2024-01-01'}")


@pytest.mark.parametrize("source", WINDOWED)
def test_a_source_needs_a_first_day_and_refuses_a_schedule_start(source: str) -> None:
    path = rf"sources\.{source}"
    with pytest.raises(ConfigError, match=rf"{path}\.history_start must be a date"):
        _ = block(source, "{}")
    # The consumer picks the days; the first day is history_start.
    start = "{start: 2024-01-01T00:00:00Z, refresh: weekly}"
    with pytest.raises(ConfigError, match=rf"{path}\.schedule\.start is not a setting"):
        _ = block(source, f"{{history_start: {DAY}, schedule: {start}}}")


@pytest.mark.parametrize(
    "source", [name for name in WINDOWED if FASTEST[LANES[name]] != CADENCES[0]]
)
def test_a_source_refuses_a_cadence_faster_than_its_lane(source: str) -> None:
    faster = CADENCES[CADENCES.index(FASTEST[LANES[source]]) - 1]
    message = rf"sources\.{source}\.schedule\.refresh must be one of "
    with pytest.raises(ConfigError, match=message):
        _ = block(source, f"{{history_start: {DAY}, schedule: {{refresh: {faster}}}}}")
