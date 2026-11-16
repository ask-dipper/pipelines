"""Each BigQuery connection registers a serialized job and, optionally, a schedule."""

from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import pytest
from dagster._core.definitions.schedule_definition import ScheduleExecutionData

from analytics_ingestion.client import client_config
from analytics_ingestion.defs.bigquery import build_definitions
from analytics_ingestion.kit.dagster import cron
from tests.test_bigquery_runtime import CLIENT, environment, local_environment

SCHEDULED = CLIENT.replace(
    "      tables:\n",
    '      schedule: {start: "2026-06-01T00:00:00Z", refresh: weekly}\n      tables:\n',
)


def definitions(env: dict[str, str]) -> dg.Definitions:
    return build_definitions(client_config(), env)


def use(monkeypatch: pytest.MonkeyPatch, env: dict[str, str]) -> dict[str, str]:
    monkeypatch.setenv("ANALYTICS_CLIENT_CONFIG", env["ANALYTICS_CLIENT_CONFIG"])
    return env


def test_no_connections_register_nothing(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = use(
        monkeypatch,
        environment(
            tmp_path,
            "version: 1\nclient: fixture\n"
            "reporting_time_zone: UTC\nwarehouse: snowflake\n",
        ),
    )
    assert not definitions(env).jobs


def test_connection_job_is_serialized_and_unscheduled_by_default(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    defs = definitions(use(monkeypatch, local_environment(tmp_path)))
    job = defs.resolve_job_def("bigquery_goodday_load")
    assert job.tags["analytics/exclusive-resource"] == "bigquery-goodday"
    assert job.tags["dagster/retry_on_asset_or_op_failure"] == "false"
    assert not defs.schedules
    asset = defs.resolve_assets_def(dg.AssetKey(["raw", "bigquery", "goodday"]))
    assert "inventory_by_item (snapshot)" in str(asset.descriptions_by_key)


def scheduled(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> dg.ScheduleDefinition:
    env = local_environment(tmp_path)
    (tmp_path / "client.yaml").write_text(SCHEDULED)
    defs = definitions(use(monkeypatch, env))
    return defs.resolve_schedule_def("bigquery_goodday_refresh_schedule")


def tick(
    schedule: dg.ScheduleDefinition,
    when: datetime,
    status: dg.DagsterRunStatus | None = None,
) -> ScheduleExecutionData:
    with dg.instance_for_test() as instance:
        if status is not None:
            _ = instance.add_run(
                dg.DagsterRun(
                    job_name="bigquery_goodday_load", run_id="busy", status=status
                )
            )
        with dg.build_schedule_context(
            instance=instance, scheduled_execution_time=when
        ) as context:
            return schedule.evaluate_tick(context)


def test_schedule_starts_stopped_and_skips_before_start(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    schedule = scheduled(monkeypatch, tmp_path)
    assert schedule.cron_schedule == cron("weekly", "bigquery_goodday_refresh_schedule")
    assert schedule.default_status == dg.DefaultScheduleStatus.STOPPED
    assert tick(schedule, datetime(2026, 5, 1, tzinfo=UTC)).skip_message
    requests = tick(schedule, datetime(2026, 7, 1, tzinfo=UTC)).run_requests
    assert requests is not None and len(requests) == 1


@pytest.mark.parametrize(
    "status", [dg.DagsterRunStatus.STARTED, dg.DagsterRunStatus.CANCELING]
)
def test_schedule_skips_while_a_run_is_active_or_canceling(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, status: dg.DagsterRunStatus
) -> None:
    schedule = scheduled(monkeypatch, tmp_path)
    result = tick(schedule, datetime(2026, 7, 1, tzinfo=UTC), status)
    assert not result.run_requests and result.skip_message


def test_remote_activation_requires_a_readable_snowflake_key(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = use(monkeypatch, environment(tmp_path))
    (tmp_path / "key.pem").write_text("fixture")
    assert definitions(env).resolve_job_def("bigquery_goodday_load")
    env["SNOWFLAKE_PRIVATE_KEY_PATH"] = "/dev/null"
    with pytest.raises(ValueError, match="SNOWFLAKE_PRIVATE_KEY_PATH"):
        _ = definitions(env)


def test_activation_requires_the_key_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = use(monkeypatch, local_environment(tmp_path))
    (tmp_path / "secrets" / "bigquery_goodday.json").unlink()
    with pytest.raises(ValueError, match="bigquery_goodday.json"):
        _ = definitions(env)
