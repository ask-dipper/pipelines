"""Each schedule whose cadence client.yaml sets names that setting and the
cadences its source's lane allows, so a tool such as Dipper can change the
cadence without knowing the toolkit's sources."""

from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config import LANES
from analytics_client_config.lanes import allowed

from analytics_ingestion.kit.dagster import (
    CADENCE_SETTING,
    CADENCES_ALLOWED,
    TIME_SETTING,
)
from tests.test_contract import CONNECTIONS
from tests.test_source_contract import load


def tagged(loaded: dg.Definitions) -> dict[str, dict[str, str]]:
    """The cadence tags of each schedule that carries them, by schedule name."""
    found: dict[str, dict[str, str]] = {}
    for schedule in loaded.schedules or []:
        assert isinstance(schedule, dg.ScheduleDefinition)
        tags = {
            key: value
            for key, value in (schedule.tags or {}).items()
            if key in (CADENCE_SETTING, CADENCES_ALLOWED, TIME_SETTING)
        }
        if tags:
            found[schedule.name] = tags
    return found


def test_each_source_with_a_lane_tags_its_schedules_with_its_setting_and_cadences(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    found = tagged(load(monkeypatch, tmp_path))

    listings = {
        source: (
            f"{source}.{CONNECTIONS[source]}.tables.products"
            if source == "google_sheets"
            else f"{source}.{CONNECTIONS[source]}"
            if source in CONNECTIONS
            else source
        )
        for source in LANES
    }
    expected = {
        f"sources.{listing}.schedule.refresh": " ".join(allowed(source))
        for source, listing in listings.items()
    }
    assert {
        tags[CADENCE_SETTING]: tags[CADENCES_ALLOWED] for tags in found.values()
    } == expected
    assert all(
        tags[TIME_SETTING] == tags[CADENCE_SETTING].replace(".refresh", ".at")
        for tags in found.values()
    )
