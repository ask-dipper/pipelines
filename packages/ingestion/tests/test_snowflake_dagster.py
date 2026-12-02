"""Snowflake in the reference Dagster consumer: each connection is a source,
with one asset per table."""

from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.defs.sources import for_source
from analytics_ingestion.kit.dagster import cron
from tests.client_files import client
from tests.duckdb_reads import coverage, raw_rows
from tests.snowflake_fakes import FakeSnowflake, environment, raw_file

build_definitions = for_source("snowflake")

JOB = "snowflake_heap_load"
LISTED = """\
sources:
  snowflake:
    heap:
      database: HEAP_SHARE
      schema: main
      warehouse: LOADING
      history_start: 2026-01-01
      tables:
        users:
        all_events: {window_column: time, primary_key: [event_id]}
"""
SCHEDULED = LISTED.replace(
    "      tables:\n", "      schedule: {refresh: weekly}\n      tables:\n"
)


def definitions(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, body: str = LISTED
) -> dg.Definitions:
    """The connection's definitions, with the process environment a run reads."""
    env = environment(tmp_path)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    return build_definitions(client(monkeypatch, tmp_path, body), env)


def key(table: str) -> dg.AssetKey:
    return dg.AssetKey(["raw", "snowflake", "heap", table])


def test_each_table_is_an_asset_and_a_table_without_a_window_a_snapshot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = definitions(monkeypatch, tmp_path)
    graph = loaded.resolve_asset_graph()

    assert set(graph.get_all_asset_keys()) == {
        key("users"),
        key("all_events"),
        key("all_events_keys"),
    }
    assert graph.get(key("all_events")).is_partitioned
    assert not graph.get(key("users")).is_partitioned
    assert not graph.get(key("all_events_keys")).is_partitioned
    job = loaded.resolve_job_def(JOB)
    assert job.tags["analytics/exclusive-resource"] == "snowflake-heap"
    assert job.tags["analytics/dataset"] == "raw_snowflake_heap"
    assert not loaded.schedules


def test_a_run_of_one_day_loads_that_day_and_the_snapshot(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    fake = FakeSnowflake(tmp_path).install(monkeypatch)
    fake.run(
        "insert into users values (10, 'a@example.com')",
        "insert into all_events values (1, 10, '2026-01-08 12:00:00.000000'),"
        " (2, 10, '2026-01-09 12:00:00.000000')",
    )
    job = definitions(monkeypatch, tmp_path).resolve_job_def(JOB)

    with dg.instance_for_test() as instance:
        days = job.execute_in_process(
            instance=instance,
            partition_key="2026-01-09",
            asset_selection=[key("all_events")],
        )
        snapshot = job.execute_in_process(
            instance=instance, asset_selection=[key("users")]
        )

    assert days.success and snapshot.success
    assert raw_rows(
        raw_file(tmp_path), "select event_id from raw_snowflake_heap.all_events"
    ) == [(2,)]
    assert raw_rows(
        raw_file(tmp_path), "select user_id from raw_snowflake_heap.users"
    ) == [(10,)]
    # Days before the 9th are missing, so nothing is claimed complete.
    assert "snowflake.heap" not in coverage(raw_file(tmp_path))


def test_a_schedule_block_adds_a_stopped_refresh_at_its_cadence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    loaded = definitions(monkeypatch, tmp_path, SCHEDULED)
    schedule = loaded.resolve_schedule_def("snowflake_heap_refresh_schedule")

    assert schedule.cron_schedule == cron("weekly", schedule.name)
    assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
    assert schedule.tags["analytics/cadence-setting"] == (
        "sources.snowflake.heap.schedule.refresh"
    )


def test_a_connection_needs_its_settings_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = environment(tmp_path)
    assert not build_definitions(client(monkeypatch, tmp_path), env).jobs
    (tmp_path / "secrets" / "snowflake_heap.json").unlink()
    with pytest.raises(ValueError, match="snowflake_heap.json must be readable"):
        _ = build_definitions(client(monkeypatch, tmp_path, LISTED), env)
