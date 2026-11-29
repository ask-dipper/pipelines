"""Every source set by a first day and a refresh cadence reads its block the
same way. The sources are found from ``Sources``, so a new one is covered
without a test of its own."""

from dataclasses import fields
from datetime import date
from typing import cast

import pytest

from analytics_client_config import (
    CADENCES,
    FASTEST,
    LANES,
    ConfigError,
    Refresh,
    Sources,
    Windowed,
    parse,
)
from tests.test_config import MINIMAL

WINDOWED = [
    field.name
    for field in fields(Sources)
    if cast(object, field.type) == Windowed | None
]
DAY = date(2024, 6, 1)


def block(source: str, settings: str) -> Windowed | None:
    config = parse(MINIMAL + f"sources:\n  {source}: {settings}\n")
    return cast(Windowed | None, getattr(config.sources, source))


def test_the_sources_set_by_a_first_day_are_found() -> None:
    assert {"shopify_orders", "meta_ads", "roster", "rivo"} <= set(WINDOWED)


@pytest.mark.parametrize("source", WINDOWED)
def test_a_source_takes_a_first_day_and_an_optional_refresh_cadence(
    source: str,
) -> None:
    fastest = FASTEST[LANES[source]]
    scheduled = f"{{history_start: {DAY}, schedule: {{refresh: {fastest}}}}}"
    assert block(source, f"{{history_start: {DAY}}}") == Windowed(DAY, None)
    assert block(source, scheduled) == Windowed(DAY, Refresh(fastest))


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
