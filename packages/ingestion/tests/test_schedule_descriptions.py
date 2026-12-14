"""A schedule's description says what its runs read, from the plan alone."""

from collections.abc import Mapping
from dataclasses import replace
from datetime import date, datetime

from analytics_client_config import Refresh
from analytics_client_config.reader import Reader
from analytics_client_config.schedules import schedule
from dlt.extract.source import DltSource

from analytics_ingestion.kit.partitioned import Plan
from analytics_ingestion.kit.reads import Slots
from analytics_ingestion.kit.schedule_descriptions import (
    daily_audit_description,
    refresh_description,
    weekly_audit_description,
)
from analytics_ingestion.kit.windowed import Table, WindowedSource

EVENTS = Table("events", ("id",), "day", "Fake events.")
LISTS = Table("lists", ("id",), None, "A fake snapshot.")


def _source(*tables: Table) -> WindowedSource:
    def unused_read(
        _env: Mapping[str, str], _start: datetime, _end: datetime
    ) -> DltSource:
        raise AssertionError("not loaded")

    return WindowedSource("fake", tables, unused_read)


PLAN = Plan(date(2026, 1, 1), "fake_load", None)


def test_the_days_come_from_the_plan_and_the_rows_from_the_declaration() -> None:
    plan = replace(PLAN, rerun_days=3, rows="fake events")
    source = _source(EVENTS)

    assert refresh_description(source, plan, narrow=False) == (
        "Read today and the last 3 days of fake events."
    )
    assert daily_audit_description(source, plan) == (
        "Reread the last 3 days of fake events once a day."
    )
    assert refresh_description(
        source, replace(PLAN, rows="fake events"), narrow=False
    ) == ("Read today and yesterday of fake events.")
    assert refresh_description(
        source, replace(PLAN, incremental=True, rows="fake events"), narrow=True
    ) == ("Incrementally read today's fake events, recovering missed days.")


def test_a_weekly_refresh_says_it_reads_the_whole_week() -> None:
    """A weekly refresh reads at least seven days before today, so its ticks
    overlap, whatever ``rerun_days`` says."""
    plan = replace(PLAN, schedule=Refresh("weekly"), rows="fake events")

    assert refresh_description(_source(EVENTS), plan, narrow=False) == (
        "Read today and the last 7 days of fake events."
    )


def test_only_a_source_with_snapshot_tables_says_it_reloads_them() -> None:
    plan = PLAN

    assert "snapshot" not in refresh_description(_source(EVENTS), plan, narrow=False)
    assert "snapshot" not in daily_audit_description(_source(EVENTS), plan)
    assert refresh_description(_source(EVENTS, LISTS), plan, narrow=False) == (
        "Reload snapshot tables and read today and yesterday of windowed tables."
    )
    assert refresh_description(_source(LISTS), plan, narrow=False) == (
        "Reload snapshot tables."
    )


def test_custom_audits_do_not_advertise_an_incorrect_day_or_frequency() -> None:
    monthly = {"calendar": {"rules": [{"monthDay": 1, "start": "08:00"}]}}
    config = {"refresh": "hourly", "audits": {"daily": monthly, "weekly": monthly}}
    custom = schedule(
        Reader("test", "schedule", config), "hourly", audits=("daily", "weekly")
    )
    plan = replace(PLAN, schedule=custom, slots=Slots(weekly=frozenset({"lists"})))
    assert "once a day" not in daily_audit_description(_source(EVENTS), plan)
    assert weekly_audit_description(plan) == "Reload lists."


def test_the_weekly_audit_names_its_tables_and_their_days() -> None:
    plan = replace(
        PLAN, slots=Slots(weekly=frozenset({"lists"}), weekly_days={"events": 36})
    )

    assert weekly_audit_description(plan) == (
        "Reload lists and reread the last 36 days of events every Sunday."
    )
