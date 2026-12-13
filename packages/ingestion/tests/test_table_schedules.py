"""Per-table schedule routing, pruning weekly audits, Klaviyo flow_daily
chunking, and generalized per-table jobs for windowed sources (#339, #341, #342)."""

from datetime import UTC, date, datetime
from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config import ClientConfig, Refresh

from analytics_ingestion.bigquery.source_declaration import SOURCE as BIGQUERY
from analytics_ingestion.kit.dagster import (
    CADENCE_SETTING,
    DAILY_AUDIT_ROLE,
    REFRESH_ROLE,
    SCHEDULE_ROLE,
    TIME_SETTING,
    WEEKLY_AUDIT_ROLE,
    Load,
)
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.kit.partitioned_schedules import RANGE_END, RANGE_START
from analytics_ingestion.kit.reads import Reads, Slots, prunes, table_slots
from analytics_ingestion.kit.windowed import Table, WindowedSource, load
from analytics_ingestion.klaviyo.source import KLAVIYO
from analytics_ingestion.shopify.source_declaration import SOURCES as SHOPIFY_SOURCES
from tests.client_files import client
from tests.duckdb_reads import coverage
from tests.klaviyo_fakes import environment as klaviyo_env
from tests.klaviyo_fakes import fake as fake_klaviyo
from tests.source_environment import write_settings
from tests.test_partitioned import (
    EVENTS,
    FIRST,
    JOB,
    NAME,
    TABLES,
    Recorder,
    run,
    ticked,
)


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    for name, value in write_settings(tmp_path).items():
        monkeypatch.setenv(name, value)


def _schedules(defs: dg.Definitions) -> dict[str, dg.ScheduleDefinition]:
    return {
        s.name: s for s in defs.schedules or [] if isinstance(s, dg.ScheduleDefinition)
    }


def _config(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> ClientConfig:
    return client(
        monkeypatch,
        tmp_path,
        "sources:\n  roster: {history_start: 2026-07-01}\n",
        zone="America/New_York",
    )


def _jobs(defs: dg.Definitions) -> dict[str, dg.JobDefinition]:
    return {j.name: defs.resolve_job_def(j.name) for j in defs.jobs or []}


@pytest.mark.usefixtures("env")
def test_daily_windowed_table_skips_hourly_refresh_and_holds_back_coverage(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A windowed table on the daily slot sits out sub-daily refreshes, runs on
    the daily audit, and holds coverage back until it loads (#341)."""
    recorder = Recorder(TABLES)
    source = WindowedSource(NAME, recorder.tables, recorder.read)
    plan = Plan(
        FIRST,
        Load(JOB, f"raw_{NAME}"),
        Refresh("hourly"),
        slots=Slots(daily=frozenset({"others"})),
    )
    defs = partitioned_capture(
        _config(monkeypatch, tmp_path), write_settings(tmp_path), source, plan
    )
    schedules = _schedules(defs)
    at = datetime(2026, 7, 2, 15, tzinfo=UTC)

    refresh_req = ticked(schedules["fake_refresh_schedule"], at)
    assert refresh_req.asset_selection == [EVENTS]
    daily_req = ticked(schedules["fake_daily_audit_schedule"], at)
    assert daily_req.asset_selection is None

    # Loading only ``events`` on day 1 must not publish coverage while
    # ``others`` has not loaded day 1.
    db = tmp_path / f"state/{NAME}/local/{NAME}.duckdb"
    with dg.instance_for_test() as instance:
        run(defs, instance, ("2026-07-01", "2026-07-01"), [EVENTS])
        assert coverage(db) == {}
        run(defs, instance, ("2026-07-01", "2026-07-01"))
        assert NAME in coverage(db)


@pytest.mark.usefixtures("env")
def test_prune_weekly_routes_pruning_snapshots_to_weekly_audit(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A ``prunes`` rule puts any ``Table.prunes`` snapshot onto the weekly
    audit without listing its name statically (#341)."""
    pruner = Table(
        "events_keys", TABLES[0].primary_key, None, "Pruner.", prunes="events"
    )
    recorder = Recorder((TABLES[0], pruner))
    source = WindowedSource(NAME, recorder.tables, recorder.read)
    slots = table_slots(source, (Reads(prunes, "weekly"),))
    plan = Plan(FIRST, Load(JOB, f"raw_{NAME}"), Refresh("daily"), slots=slots)
    defs = partitioned_capture(
        _config(monkeypatch, tmp_path), write_settings(tmp_path), source, plan
    )
    schedules = _schedules(defs)
    assert set(schedules) == {"fake_refresh_schedule", "fake_weekly_audit_schedule"}

    at = datetime(2026, 7, 10, 15, tzinfo=UTC)
    assert ticked(schedules["fake_refresh_schedule"], at).asset_selection == [EVENTS]
    weekly_req = ticked(schedules["fake_weekly_audit_schedule"], at)
    assert weekly_req.asset_selection == [dg.AssetKey(["raw", NAME, "events_keys"])]


def test_shopify_discounts_and_bigquery_declarations() -> None:
    discounts = next(s for s in SHOPIFY_SOURCES if s.name == "shopify_discounts")
    assert discounts.reads == (
        Reads(frozenset({"discount_codes"}), "daily"),
        Reads(prunes, "weekly"),
    )
    assert BIGQUERY.job_per_table is True
    assert BIGQUERY.reads == (Reads(prunes, "weekly"),)


def test_klaviyo_flow_daily_is_snapshot_and_chunks_multi_year_requests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """``flow_daily`` is unpartitioned (0 requests during 1-day event backfills
    or hourly refreshes) and chunks long spans to <=60 days per request (#339)."""
    assert KLAVIYO.table("flow_daily").windowed is False
    klaviyo = fake_klaviyo(monkeypatch)
    span = (datetime(2025, 1, 1, 7, tzinfo=UTC), datetime(2026, 2, 5, 7, tzinfo=UTC))

    _ = load(KLAVIYO, klaviyo_env(tmp_path), span, ["flow_daily"])

    posted = klaviyo.posted()
    assert len(posted) == 7
    assert posted[0]["timeframe"] == {
        "start": "2025-01-01T00:00:00",
        "end": "2025-03-01T23:59:59",
    }
    assert posted[1]["timeframe"] == {
        "start": "2025-03-02T00:00:00",
        "end": "2025-04-30T23:59:59",
    }
    assert posted[-1]["timeframe"] == {
        "start": "2025-12-27T00:00:00",
        "end": "2026-02-04T23:59:59",
    }


@pytest.mark.usefixtures("env")
def test_job_per_table_supports_windowed_tables_and_pruning_snapshots(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """A ``job_per_table`` source with windowed tables builds one job per listed
    table (carrying its pruning snapshot) and full refresh/audit schedules (#342)."""
    items = Table("items", ("id",), "day", "Windowed items.")
    items_keys = Table("items_keys", ("id",), None, "Item keys.", prunes="items")
    snapshot = Table("inventory", ("id",), None, "Snapshot inventory.")
    recorder = Recorder((items, items_keys, snapshot))
    source = WindowedSource(NAME, recorder.tables, recorder.read)
    plan = Plan(
        FIRST,
        Load(JOB, f"raw_{NAME}"),
        Refresh("daily"),
        incremental=True,
        slots=table_slots(source, (Reads(prunes, "weekly"),)),
        table_schedules={"items": Refresh("hourly"), "inventory": None},
    )
    defs = partitioned_capture(
        _config(monkeypatch, tmp_path), write_settings(tmp_path), source, plan
    )

    jobs = _jobs(defs)
    assert set(jobs) == {"fake_items_load", "fake_inventory_load"}
    schedules = _schedules(defs)
    assert set(schedules) == {
        "fake_items_refresh_schedule",
        "fake_items_daily_audit_schedule",
        "fake_items_weekly_audit_schedule",
        "fake_inventory_refresh_schedule",
    }

    items_refresh = schedules["fake_items_refresh_schedule"]
    items_daily = schedules["fake_items_daily_audit_schedule"]
    items_weekly = schedules["fake_items_weekly_audit_schedule"]
    inv_refresh = schedules["fake_inventory_refresh_schedule"]

    assert items_refresh.tags[SCHEDULE_ROLE] == REFRESH_ROLE
    assert (
        items_refresh.tags[CADENCE_SETTING]
        == f"sources.{NAME}.tables.items.schedule.refresh"
    )
    assert items_daily.tags[SCHEDULE_ROLE] == DAILY_AUDIT_ROLE
    assert (
        items_daily.tags[TIME_SETTING]
        == f"sources.{NAME}.tables.items.schedule.audits.daily.at"
    )
    assert items_weekly.tags[SCHEDULE_ROLE] == WEEKLY_AUDIT_ROLE
    assert (
        items_weekly.tags[TIME_SETTING]
        == f"sources.{NAME}.tables.items.schedule.audits.weekly.at"
    )
    assert inv_refresh.tags[CADENCE_SETTING] == f"sources.{NAME}.schedule.refresh"

    at = datetime(2026, 7, 10, 15, tzinfo=UTC)
    req = ticked(items_refresh, at)
    assert req.asset_selection == [dg.AssetKey(["raw", NAME, "items"])]
    assert (req.tags[RANGE_START], req.tags[RANGE_END]) == ("2026-07-10", "2026-07-10")
    assert ticked(items_weekly, at).asset_selection == [
        dg.AssetKey(["raw", NAME, "items_keys"])
    ]
    assert date.fromisoformat(req.tags[RANGE_START]) == date(2026, 7, 10)
