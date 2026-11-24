"""The shared factory for windowed sources: partitions, runs, schedule and
coverage, proven with a source that records the windows it is asked for."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import dagster as dg
import dlt
import pytest
from analytics_client_config import Refresh
from analytics_client_config.run_tags import EXCLUSIVE_RESOURCE, STARTABLE
from dlt.extract.resource import DltResource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import (
    RANGE_END,
    RANGE_START,
    WindowedSource,
    partitioned_capture,
)
from analytics_ingestion.kit.runtime import target
from tests.client_files import client
from tests.duckdb_reads import coverage, raw_rows
from tests.source_environment import write_settings

FIRST = date(2026, 7, 1)
NAME = "roster"  # Any listed source with a settings file will do.
JOB = "fake_load"


class Recorder:
    def __init__(self) -> None:
        self.windows: list[tuple[datetime, datetime]] = []

    def pipeline(self, env: Mapping[str, str]) -> Pipeline:
        return target(env, NAME).source_pipeline("raw_fake")

    def read(
        self, _env: Mapping[str, str], start: datetime, end: datetime
    ) -> list[DltResource]:
        self.windows.append((start, end))

        @dlt.resource(name="events", primary_key="day", write_disposition="merge")
        def events() -> Iterator[dict[str, object]]:
            yield {"day": start.date().isoformat()}

        return [events()]


@pytest.fixture
def env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> dict[str, str]:
    found = write_settings(tmp_path)
    for name, value in found.items():
        monkeypatch.setenv(name, value)
    return found


def definitions(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    env: Mapping[str, str],
    recorder: Recorder,
    schedule: Refresh | None = None,
) -> dg.Definitions:
    config = client(
        monkeypatch, tmp_path, "sources:\n  roster:\n", zone="America/New_York"
    )
    return partitioned_capture(
        config,
        env,
        WindowedSource(NAME, recorder.pipeline, recorder.read, FIRST),
        asset="fake_raw",
        job=Load(JOB, "raw_fake"),
        kinds={"dlt"},
        description="A fake windowed source.",
        schedule=schedule,
    )


def run(
    defs: dg.Definitions, instance: dg.DagsterInstance, first: str, last: str
) -> dg.ExecuteInProcessResult:
    job = defs.resolve_job_def(JOB)
    return job.execute_in_process(
        instance=instance, tags={RANGE_START: first, RANGE_END: last}
    )


def test_a_range_of_days_reads_as_one_window_in_the_reporting_zone(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, env: dict[str, str]
) -> None:
    recorder = Recorder()
    defs = definitions(monkeypatch, tmp_path, env, recorder)
    with dg.instance_for_test() as instance:
        result = run(defs, instance, "2026-07-01", "2026-07-03")

    assert result.success
    assert recorder.windows == [
        (datetime(2026, 7, 1, 4, tzinfo=UTC), datetime(2026, 7, 4, 4, tzinfo=UTC))
    ]
    [event] = result.get_asset_materialization_events()[:1]
    metadata = event.materialization.metadata
    assert metadata["events_rows"].value == 1
    assert metadata["dagster/row_count"].value == 1


def test_coverage_is_claimed_only_once_no_earlier_day_is_missing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, env: dict[str, str]
) -> None:
    defs = definitions(monkeypatch, tmp_path, env, Recorder())
    database = tmp_path / "state" / NAME / "local" / f"{NAME}.duckdb"
    with dg.instance_for_test() as instance:
        assert run(defs, instance, "2026-07-03", "2026-07-03").success
        assert coverage(database) == {}

        assert run(defs, instance, "2026-07-01", "2026-07-02").success

    assert coverage(database) == {NAME: datetime(2026, 7, 3, 4, tzinfo=UTC)}
    assert raw_rows(database, "select count(*) from raw_fake.events") == [(2,)]


def test_today_reads_only_up_to_the_run(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, env: dict[str, str]
) -> None:
    recorder = Recorder()
    defs = definitions(monkeypatch, tmp_path, env, recorder)
    today = datetime.now(ZoneInfo("America/New_York")).date().isoformat()
    with dg.instance_for_test() as instance:
        before = datetime.now(UTC).replace(microsecond=0)
        assert run(defs, instance, today, today).success

    [(start, end)] = recorder.windows
    assert start < before <= end <= datetime.now(UTC)


def test_the_job_is_startable_serialized_and_may_retry(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, env: dict[str, str]
) -> None:
    defs = definitions(monkeypatch, tmp_path, env, Recorder())
    tags = defs.resolve_job_def(JOB).tags

    assert tags[EXCLUSIVE_RESOURCE] == NAME
    assert tags["analytics/dataset"] == "raw_fake"
    assert STARTABLE.items() <= tags.items()
    assert "dagster/retry_on_asset_or_op_failure" not in tags
    assert list(defs.schedules or []) == []


def test_a_refresh_reads_today_and_the_days_before_it_again(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, env: dict[str, str]
) -> None:
    defs = definitions(monkeypatch, tmp_path, env, Recorder(), Refresh("hourly"))
    [schedule] = list(defs.schedules or [])
    assert isinstance(schedule, dg.ScheduleDefinition)
    assert schedule.name == "fake_refresh_schedule"
    assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
    assert schedule.execution_timezone == "America/New_York"
    assert (
        schedule.tags["analytics/cadence-setting"] == "sources.roster.schedule.refresh"
    )

    with dg.instance_for_test() as instance:
        context = dg.build_schedule_context(
            instance=instance,
            scheduled_execution_time=datetime(2026, 7, 10, 15, tzinfo=UTC),
        )
        data = schedule.evaluate_tick(context)

    [request] = data.run_requests or []
    assert (request.tags[RANGE_START], request.tags[RANGE_END]) == (
        "2026-07-09",
        "2026-07-10",
    )


def test_an_unlisted_source_registers_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, env: dict[str, str]
) -> None:
    config = client(monkeypatch, tmp_path)
    defs = partitioned_capture(
        config,
        env,
        WindowedSource(NAME, Recorder().pipeline, Recorder().read, FIRST),
        asset="fake_raw",
        job=Load(JOB, "raw_fake"),
        kinds={"dlt"},
        description="A fake windowed source.",
        schedule=None,
    )
    assert list(defs.assets or []) == []
