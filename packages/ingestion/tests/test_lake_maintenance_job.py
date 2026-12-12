"""The nightly lake maintenance job: where it exists, how it queues, and what
it reports (ADR 0078)."""

from datetime import UTC, datetime, timedelta
from pathlib import Path

import dagster as dg
import pytest
from analytics_client_config import parse
from analytics_client_config.run_tags import DBT_PROJECT, WORK_LANE

from analytics_ingestion.defs import lake_maintenance
from analytics_ingestion.defs.lake_maintenance import (
    JOB_NAME,
    SCHEDULE_NAME,
    build_definitions,
    run_limits,
)
from analytics_ingestion.kit.dagster import BACKGROUND_PRIORITY, NIGHTLY_HOUR
from analytics_ingestion.kit.lake_maintenance import (
    MARGIN,
    Maintained,
    Vacuumed,
    settle_period,
)
from analytics_ingestion.kit.partitioned_schedules import WEEKLY_MAX_RUNTIME
from tests.test_kit import DUCKLAKE

LAKE = """\
version: 1
client: fixture
reporting_time_zone: America/Denver
warehouse: ducklake
"""
PRODUCTION = {"ANALYTICS_ENVIRONMENT": "production"}
# As deploy/dagster/instance.yaml sets it.
MONITORED = {"run_monitoring": {"enabled": True, "max_runtime_seconds": 21600}}


@dg.op
def _nothing() -> None:
    return None


def _repository(*limits: int) -> dg.RepositoryDefinition:
    jobs = [
        dg.JobDefinition(
            graph_def=dg.GraphDefinition(name=f"job_{n}", node_defs=[_nothing]),
            tags={"dagster/max_runtime": str(limit)},
        )
        for n, limit in enumerate(limits)
    ]
    return dg.Definitions(jobs=jobs).get_repository_def()


@pytest.mark.parametrize(
    ("text", "environment"),
    [
        (LAKE.replace("ducklake", "snowflake"), "production"),
        (LAKE, "local"),
        (LAKE, "ci"),
    ],
)
def test_only_a_lake_that_loads_write_is_maintained(
    text: str, environment: str
) -> None:
    loaded = build_definitions(parse(text), {"ANALYTICS_ENVIRONMENT": environment})

    assert not loaded.jobs
    assert not loaded.schedules


def test_the_job_never_runs_beside_a_dbt_build() -> None:
    loaded = build_definitions(parse(LAKE), PRODUCTION)
    job = loaded.resolve_job_def(JOB_NAME)

    assert job.tags.items() >= {**WORK_LANE, **DBT_PROJECT}.items()
    assert "analytics/startable" not in job.tags


def test_the_schedule_runs_nightly_from_the_start_in_the_reporting_time_zone() -> None:
    loaded = build_definitions(parse(LAKE), PRODUCTION)
    schedule = loaded.resolve_schedule_def(SCHEDULE_NAME)

    assert schedule.job_name == JOB_NAME
    assert schedule.default_status == dg.DefaultScheduleStatus.RUNNING
    assert schedule.execution_timezone == "America/Denver"
    minute, hour, *days = str(schedule.cron_schedule).split()
    assert (hour, days) == (str(NIGHTLY_HOUR), ["*", "*", "*"])
    assert 0 <= int(minute) < 60


def test_a_tick_queues_behind_loads_and_skips_while_a_run_is_active() -> None:
    loaded = build_definitions(parse(LAKE), PRODUCTION)
    schedule = loaded.resolve_schedule_def(SCHEDULE_NAME)
    assert isinstance(schedule, dg.ScheduleDefinition)
    at = datetime.now(UTC) - timedelta(minutes=1)
    with dg.instance_for_test() as instance:
        with dg.build_schedule_context(instance, scheduled_execution_time=at) as tick:
            [request] = schedule.evaluate_tick(tick).run_requests or []
        assert request.tags.items() >= BACKGROUND_PRIORITY.items()

        _ = instance.create_run_for_job(
            loaded.resolve_job_def(JOB_NAME), status=dg.DagsterRunStatus.STARTED
        )
        with dg.build_schedule_context(instance, scheduled_execution_time=at) as tick:
            result = schedule.evaluate_tick(tick)
        assert not result.run_requests
        assert (
            result.skip_message == f"A {JOB_NAME} run is queued, running or canceling"
        )


def test_a_run_keeps_the_days_client_yaml_names_and_reports_what_it_deleted(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    settings = tmp_path / "client.yaml"
    _ = settings.write_text(LAKE + "ducklake: {time_travel_days: 30}\n")
    password = tmp_path / "catalog_password"
    _ = password.write_text("pw\n")
    for name, value in {
        **DUCKLAKE,
        **PRODUCTION,
        "ANALYTICS_CLIENT_CONFIG": str(settings),
        "ANALYTICS_INGESTION_STATE_ROOT": str(tmp_path / "state"),
        "DUCKLAKE_CATALOG_PASSWORD_PATH": str(password),
        "DUCKLAKE_DATA_PATH": str(tmp_path / "lake"),
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.delenv("PGPASSWORD", raising=False)
    kept: list[tuple[int, timedelta]] = []

    def maintain(_: object, days: int, now: datetime, settle: timedelta) -> Maintained:
        assert now.tzinfo is not None
        kept.append((days, settle))
        return Maintained(snapshots=120, files=7, orphans=1)

    loaded = build_definitions(parse(LAKE), PRODUCTION)

    # A run in process has no code location; read this one's jobs instead.
    def settle_for(context: dg.OpExecutionContext) -> timedelta:
        limits = run_limits(loaded.get_repository_def(), context.instance)
        return settle_period(limits)

    vacuumed_calls: list[bool] = []

    def vacuum_ducklake(_: object, *, full: bool) -> Vacuumed:
        vacuumed_calls.append(full)
        return Vacuumed(full=3, analyzed=4)

    monkeypatch.setattr(lake_maintenance, "maintain", maintain)
    monkeypatch.setattr(lake_maintenance, "settle_for", settle_for)
    monkeypatch.setattr(lake_maintenance, "vacuum_ducklake", vacuum_ducklake)
    job = loaded.resolve_job_def(JOB_NAME)

    with dg.instance_for_test(overrides=MONITORED) as instance:
        result = job.execute_in_process(instance=instance)

    # A weekly audit's day is the longest limit here, past the instance's.
    assert kept == [(30, WEEKLY_MAX_RUNTIME + MARGIN)]
    assert vacuumed_calls == [True]
    [materialized] = [
        event
        for event in result.all_events
        if event.event_type == dg.DagsterEventType.STEP_OUTPUT
    ]
    reported = materialized.step_output_data.metadata
    assert {name: value.value for name, value in reported.items()} == {
        "time_travel_days": 30,
        "settle_hours": 25.0,
        "snapshots_expired": 120,
        "files_deleted": 7,
        "orphaned_files_deleted": 1,
        "catalog_tables_vacuumed_full": 3,
        "catalog_tables_analyzed": 4,
    }


def test_files_settle_for_the_longest_any_run_may_last_and_an_hour_more() -> None:
    with dg.instance_for_test(overrides=MONITORED) as instance:
        limits = run_limits(_repository(600, 30 * 60 * 60), instance)

    assert settle_period(limits) == timedelta(hours=31)


def test_without_a_limit_on_every_run_no_file_is_deleted() -> None:
    unbounded = {"run_monitoring": {"enabled": True}}
    for overrides in ({}, unbounded):
        with (
            dg.instance_for_test(overrides=overrides) as instance,
            pytest.raises(dg.Failure, match="sets no max_runtime_seconds"),
        ):
            _ = run_limits(_repository(600), instance)
