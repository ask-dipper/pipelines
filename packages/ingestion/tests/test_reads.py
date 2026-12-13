"""Which scheduled run reads each table (``kit.reads``, ADR 0089): a
declaration's rules resolved against a manifest, and a windowed table that
only the weekly audit reads."""

from datetime import UTC, datetime
from pathlib import Path
from typing import cast

import dagster as dg
import pytest
from analytics_client_config import Refresh

from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan
from analytics_ingestion.kit.partitioned_schedules import RANGE_END, RANGE_START
from analytics_ingestion.kit.reads import (
    Reads,
    Slots,
    check_slots,
    prunes,
    table_slots,
)
from analytics_ingestion.kit.schedule_descriptions import weekly_audit_description
from analytics_ingestion.kit.windowed import Table, WindowedSource
from tests.dagster_runs import turn_on_refresh
from tests.duckdb_reads import coverage
from tests.source_environment import write_settings
from tests.test_partitioned import (
    EVENTS,
    NAME,
    OTHERS,
    SNAPSHOT,
    TABLES,
    Recorder,
    database,
    definitions,
    run,
    ticked,
)

KEYS = Table(
    "events_keys", TABLES[0].primary_key, None, "Every event's key.", prunes="events"
)
SOURCE = WindowedSource(NAME, (*TABLES, SNAPSHOT, KEYS), Recorder().read)


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for name, value in write_settings(tmp_path).items():
        monkeypatch.setenv(name, value)


def test_rules_name_tables_or_test_each_one_of_the_manifest() -> None:
    slots = table_slots(
        SOURCE,
        (
            Reads(frozenset({"others"}), "daily"),
            Reads(frozenset({"lists"}), "weekly"),
            Reads(prunes, "weekly"),
            Reads(frozenset({"events"}), weekly_days=30),
        ),
    )

    assert slots == Slots(
        daily=frozenset({"others"}),
        weekly=frozenset({"lists", "events_keys"}),
        weekly_days={"events": 30},
    )
    check_slots(SOURCE, slots)
    assert table_slots(SOURCE, ()) == Slots()


def test_a_windowed_table_left_to_the_weekly_audit_is_read_over_a_week() -> None:
    slots = table_slots(SOURCE, (Reads(frozenset({"others"}), "weekly"),))

    assert slots == Slots(weekly=frozenset({"others"}), weekly_days={"others": 7})
    longer = table_slots(SOURCE, (Reads(frozenset({"others"}), "weekly", 14),))
    assert longer.weekly_days == {"others": 14}


@pytest.mark.parametrize(
    ("reads", "message"),
    [
        ((Reads(frozenset({"missing"}), "weekly"),), "names no table"),
        (
            (Reads(frozenset({"events_keys"}), "weekly"), Reads(prunes, "weekly")),
            "two rules of reads cover events_keys",
        ),
    ],
)
def test_a_rule_that_cannot_be_resolved_is_refused(
    reads: tuple[Reads, ...], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        _ = table_slots(SOURCE, reads)


@pytest.mark.parametrize(
    ("slots", "message"),
    [
        (Slots(daily=frozenset({"lists"})), "only a windowed table can wait"),
        (Slots(weekly_days={"lists": 7}), "only windowed tables are read over days"),
        (Slots(weekly=frozenset({"others"})), "needs its days"),
        (Slots(weekly=frozenset({"missing"})), "a table not in it"),
        (
            Slots(
                daily=frozenset({"events"}),
                weekly=frozenset({"others"}),
                weekly_days={"others": 7},
            ),
            "must read at least one windowed table",
        ),
    ],
)
def test_slots_a_manifest_cannot_take_are_refused(slots: Slots, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        check_slots(SOURCE, slots)


def weekly_others() -> Recorder:
    """``others`` is a windowed table only the weekly audit reads."""
    recorder = Recorder(weekly=frozenset({"others"}))
    recorder.weekly_rereads = {"others": 7}
    return recorder


def schedules(defs: dg.Definitions) -> dict[str, dg.ScheduleDefinition]:
    return {
        s.name: s for s in defs.schedules or [] if isinstance(s, dg.ScheduleDefinition)
    }


@pytest.mark.usefixtures("env")
def test_a_windowed_table_can_wait_for_the_weekly_audit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    hourly = Refresh("hourly")
    found = schedules(definitions(monkeypatch, tmp_path, weekly_others(), hourly))
    at = datetime(2026, 7, 12, 15, tzinfo=UTC)

    assert ticked(found["fake_refresh_schedule"], at).asset_selection == [EVENTS]
    assert ticked(found["fake_daily_audit_schedule"], at).asset_selection == [EVENTS]
    weekly = ticked(found["fake_weekly_audit_schedule"], at)
    assert weekly.asset_selection == [OTHERS]
    assert (weekly.tags[RANGE_START], weekly.tags[RANGE_END]) == (
        "2026-07-05",
        "2026-07-12",
    )


@pytest.mark.usefixtures("env")
def test_a_daily_refresh_leaves_a_weekly_windowed_table_out_too(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    daily = Refresh("daily")
    found = schedules(definitions(monkeypatch, tmp_path, weekly_others(), daily))

    refresh = ticked(
        found["fake_refresh_schedule"], datetime(2026, 7, 12, 15, tzinfo=UTC)
    )
    assert refresh.asset_selection == [EVENTS]


@pytest.mark.usefixtures("env")
def test_a_missed_sunday_is_read_by_the_next_weekly_audit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The weekly audit starts at the last day its table loaded when that is
    further back than its usual days, so a skipped week leaves no hole."""
    hourly = Refresh("hourly")
    defs = definitions(monkeypatch, tmp_path, weekly_others(), hourly)
    weekly = schedules(defs)["fake_weekly_audit_schedule"]
    at = datetime(2026, 7, 19, 15, tzinfo=UTC)
    with dg.instance_for_test() as instance:
        assert run(defs, instance, ("2026-07-01", "2026-07-05"), [OTHERS]).success
        with dg.build_schedule_context(
            instance=instance, scheduled_execution_time=at
        ) as context:
            turn_on_refresh(instance, weekly)
            [request] = weekly.evaluate_tick(context).run_requests or []

    assert (request.tags[RANGE_START], request.tags[RANGE_END]) == (
        "2026-07-05",
        "2026-07-19",
    )


@pytest.mark.usefixtures("env")
def test_a_weekly_windowed_table_neither_holds_coverage_back_nor_refuses_a_plain_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    recorder = weekly_others()
    recorder.days_per_run = 1
    defs = definitions(monkeypatch, tmp_path, recorder)
    with dg.instance_for_test() as instance:
        # ``others`` loaded only its first day; ``events`` is up to date.
        assert run(defs, instance, ("2026-07-01", "2026-07-01"), [OTHERS]).success
        assert coverage(database(tmp_path)) == {}
        assert run(defs, instance, ("2026-07-01", "2026-07-03"), [EVENTS]).success
        assert coverage(database(tmp_path)) == {
            NAME: datetime(2026, 7, 4, 4, tzinfo=UTC)
        }
        with monkeypatch.context() as patch:
            patch.setattr(
                "analytics_ingestion.kit.partitioned.datetime", _At(2026, 7, 4, 15)
            )
            # ``events`` is a day behind and ``others`` three: the span is
            # set by ``events``, and both are read over it.
            assert run(defs, instance, None).success
        loaded = instance.get_materialized_partitions(OTHERS)
    assert {"2026-07-03", "2026-07-04"} <= loaded


class _At:
    """``datetime`` whose ``now`` is fixed, for a run without days."""

    def __init__(self, *moment: int) -> None:
        self.moment = datetime(*moment, tzinfo=UTC)

    def now(self, _zone: object = None) -> datetime:
        return self.moment

    def __getattr__(self, name: str) -> object:
        return cast(object, getattr(datetime, name))


def test_the_weekly_audit_says_which_tables_it_reads_for_the_only_time() -> None:
    plan = Plan(
        None,
        Load("fake_load", "raw_fake"),
        None,
        slots=Slots(
            weekly=frozenset({"lists", "others"}),
            weekly_days={"others": 7, "events": 30},
        ),
    )

    assert weekly_audit_description(plan) == (
        "Reload lists and reread the last 30 days of events and read the last "
        "7 days of others every Sunday."
    )
