"""The shared source kit: settings files, destination and job."""

import json
import os
from datetime import UTC, datetime, time, timedelta
from pathlib import Path
from typing import cast

import dagster as dg
import duckdb
import pytest
from analytics_client_config import CADENCES, Cadence, Refresh
from dlt.destinations.impl.ducklake.configuration import DuckLakeCredentials

from analytics_ingestion.kit.dagster import (
    EXCLUSIVE_RESOURCE,
    ScheduleSpec,
    cadence_tags,
    cron,
    holder,
    job_tags,
    load_job,
    refresh_schedule,
    require_files,
)
from analytics_ingestion.kit.runtime import DuckLake, read_settings, target
from tests.client_files import serving as client_serving
from tests.dagster_runs import tick


def secrets(root: Path, source: str, value: object) -> dict[str, str]:
    folder = root / "secrets"
    folder.mkdir(exist_ok=True)
    (folder / f"{source}.json").write_text(json.dumps(value))
    return {
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_SOURCE_SECRETS_ROOT": str(folder),
        "ANALYTICS_INGESTION_STATE_ROOT": str(root / "state"),
    }


def test_settings_come_from_the_source_file(tmp_path: Path) -> None:
    env = secrets(tmp_path, "fixture", {"token": "t", "limit": 3})
    assert read_settings(env, "fixture") == {"token": "t", "limit": 3}


@pytest.mark.parametrize("content", ["", "[1]", '{"token": "s3cr3t-fixture'])
def test_invalid_settings_file_does_not_leak(tmp_path: Path, content: str) -> None:
    env = secrets(tmp_path, "fixture", {})
    (tmp_path / "secrets" / "fixture.json").write_text(content)
    with pytest.raises(ValueError, match="fixture.json") as error:
        _ = read_settings(env, "fixture")
    assert "s3cr3t" not in str(error.value)


def test_missing_settings_file_names_the_expected_path(tmp_path: Path) -> None:
    env = secrets(tmp_path, "other", {})
    with pytest.raises(ValueError, match=r"secrets/fixture\.json"):
        _ = read_settings(env, "fixture")


def test_local_target_uses_the_raw_file_local_dbt_attaches(tmp_path: Path) -> None:
    env = secrets(tmp_path, "fixture", {})
    local = target(env, "fixture")
    assert local.duckdb_path == tmp_path / "state/fixture/local/fixture.duckdb"
    assert local.identity == ("duckdb", str(local.duckdb_path))
    assert local.warehouse is None


def test_local_target_has_no_destination_until_something_loads(
    tmp_path: Path,
) -> None:
    env = secrets(tmp_path, "fixture", {})
    local = target(env, "fixture")
    assert local.existing() is None
    assert not local.duckdb_path.exists()
    local.root.mkdir(parents=True)
    duckdb.connect(str(local.duckdb_path)).close()
    assert local.existing() is not None


def test_pipeline_names_separate_destination_dataset_and_scope(
    tmp_path: Path,
) -> None:
    env = secrets(tmp_path, "fixture", {})
    local = target(env, "fixture")
    name = local.pipeline_name("raw_fixture", "account-1")
    assert name.startswith("fixture_")
    assert name == target(env, "fixture").pipeline_name("raw_fixture", "account-1")
    others = {
        local.pipeline_name("raw_fixture", "account-2"),
        local.pipeline_name("raw_other", "account-1"),
        target(
            {**env, "ANALYTICS_INGESTION_STATE_ROOT": str(tmp_path / "moved")},
            "fixture",
        ).pipeline_name("raw_fixture", "account-1"),
    }
    assert name not in others and len(others) == 3


@pytest.mark.parametrize("environment", ["", "ci", "prod"])
def test_live_targets_need_an_explicit_environment(
    tmp_path: Path, environment: str
) -> None:
    env = secrets(tmp_path, "fixture", {}) | {"ANALYTICS_ENVIRONMENT": environment}
    with pytest.raises(ValueError, match="ANALYTICS_ENVIRONMENT"):
        _ = target(env, "fixture")


def serving(root: Path, warehouse: str) -> dict[str, str]:
    """A development environment whose client.yaml serves from ``warehouse``."""
    return (
        secrets(root, "fixture", {})
        | client_serving(root, warehouse)
        | {"ANALYTICS_ENVIRONMENT": "development"}
    )


SNOWFLAKE = {
    "SNOWFLAKE_ACCOUNT": "account",
    "SNOWFLAKE_USER": "loader",
    "SNOWFLAKE_ROLE": "loader_role",
    "SNOWFLAKE_DATABASE": "development",
    "SNOWFLAKE_WAREHOUSE": "loader_warehouse",
}


def test_remote_target_loads_snowflake_when_client_yaml_names_it(
    tmp_path: Path,
) -> None:
    env = serving(tmp_path, "snowflake") | SNOWFLAKE
    env["SNOWFLAKE_PRIVATE_KEY_PATH"] = str(tmp_path / "key.pem")
    remote = target(env, "fixture")
    assert remote.identity == ("account", "development")
    assert remote.credential_files() == [
        ("SNOWFLAKE_PRIVATE_KEY_PATH", tmp_path / "key.pem")
    ]
    assert remote.pipeline("fixture", "raw_fixture").destination.destination_type == (
        "dlt.destinations.snowflake"
    )
    with pytest.raises(ValueError, match="local target"):
        _ = target(env, "fixture", local_only=True)
    del env["SNOWFLAKE_ROLE"]
    with pytest.raises(ValueError, match="SNOWFLAKE_ROLE"):
        _ = target(env, "fixture")


DUCKLAKE = {
    "DUCKLAKE_CATALOG_HOST": "postgres",
    "DUCKLAKE_CATALOG_PORT": "5432",
    "DUCKLAKE_CATALOG_DATABASE": "lake_development",
    "DUCKLAKE_CATALOG_USER": "loader",
}


def ducklake(root: Path) -> dict[str, str]:
    """A development environment on DuckLake, with a catalog password file."""
    password = root / "catalog_password"
    _ = password.write_text("pg s3cr3t/pass\n")
    return (
        serving(root, "ducklake")
        | DUCKLAKE
        | {
            "DUCKLAKE_CATALOG_PASSWORD_PATH": str(password),
            "DUCKLAKE_DATA_PATH": str(root / "lake"),
        }
    )


def test_remote_target_loads_ducklake_when_client_yaml_names_it(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.delenv("PGPASSWORD", raising=False)
    env = ducklake(tmp_path) | SNOWFLAKE
    remote = target(env, "fixture")
    assert remote.warehouse == DuckLake(
        host="postgres",
        port=5432,
        database="lake_development",
        user="loader",
        password_path=tmp_path / "catalog_password",
        data_path=tmp_path / "lake",
    )
    assert remote.identity == ("ducklake", "postgres:5432/lake_development")
    assert remote.credential_files() == [
        ("DUCKLAKE_CATALOG_PASSWORD_PATH", tmp_path / "catalog_password")
    ]
    assert "s3cr3t" not in repr(remote)
    assert remote.existing() is not None
    destination = remote.pipeline("fixture", "raw_fixture").destination
    assert destination.destination_type == "dlt.destinations.ducklake"
    credentials = cast(object, destination.config_params["credentials"])
    assert isinstance(credentials, DuckLakeCredentials)
    assert credentials.ducklake_name == "lake"
    assert credentials.catalog.drivername == "postgres"
    assert credentials.catalog.host == "postgres"
    assert credentials.catalog.port == 5432
    assert credentials.catalog.database == "lake_development"
    assert credentials.catalog.username == "loader"
    assert credentials.catalog.password is None
    assert os.environ["PGPASSWORD"] == "pg s3cr3t/pass"
    assert credentials.storage.bucket_url == (tmp_path / "lake").as_uri()


def test_bucket_target_preserves_catalog_identity_and_mounts(tmp_path: Path) -> None:
    env = ducklake(tmp_path)
    disk = target(env, "fixture")
    settings = tmp_path / "writer.json"
    _ = settings.write_text(
        json.dumps(
            {
                "endpoint_url": "http://localhost:9000",
                "region": "us-east-1",
                "access_key_id": "fixture",
                "secret_access_key": "fixture-test-only",
            }
        )
    )
    bucket = target(
        env
        | {
            "DUCKLAKE_DATA_PATH": "s3://test-bucket/client/lake/",
            "DUCKLAKE_S3_SETTINGS_PATH": str(settings),
        },
        "fixture",
    )
    assert bucket.identity == disk.identity
    assert bucket.credential_files() == [
        *disk.credential_files(),
        ("DUCKLAKE_S3_SETTINGS_PATH", settings),
    ]
    assert isinstance(bucket.warehouse, DuckLake)
    assert bucket.warehouse.credentials().storage_url == "s3://test-bucket/client/lake/"


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"DUCKLAKE_CATALOG_HOST": ""}, "Set DUCKLAKE_CATALOG_HOST"),
        ({"DUCKLAKE_CATALOG_PORT": "pg"}, "DUCKLAKE_CATALOG_PORT must be a port"),
        ({"DUCKLAKE_CATALOG_PORT": "70000"}, "DUCKLAKE_CATALOG_PORT must be a port"),
        ({"DUCKLAKE_CATALOG_DATABASE": "lake-dev"}, "DATABASE must be an identifier"),
        ({"DUCKLAKE_CATALOG_USER": ""}, "Set DUCKLAKE_CATALOG_USER"),
        ({"DUCKLAKE_CATALOG_PASSWORD_PATH": "pw"}, "PASSWORD_PATH must be an absolute"),
        ({"DUCKLAKE_DATA_PATH": "lake"}, "DUCKLAKE_DATA_PATH must be an absolute"),
        ({"DUCKLAKE_DATA_PATH": "s3://bucket/lake"}, "canonical s3://"),
    ],
)
def test_ducklake_target_needs_every_catalog_value(
    tmp_path: Path, change: dict[str, str], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        _ = target(ducklake(tmp_path) | change, "fixture")


@pytest.mark.parametrize("content", [None, "  \n"])
def test_unusable_catalog_password_stops_the_load(
    tmp_path: Path, content: str | None
) -> None:
    env = ducklake(tmp_path)
    password = Path(env["DUCKLAKE_CATALOG_PASSWORD_PATH"])
    if content is None:
        password.unlink()
    else:
        _ = password.write_text(content)
    remote = target(env, "fixture")
    with pytest.raises(ValueError, match="DUCKLAKE_CATALOG_PASSWORD_PATH"):
        _ = remote.pipeline("fixture", "raw_fixture")


def test_remote_target_needs_the_client_configuration(tmp_path: Path) -> None:
    env = serving(tmp_path, "ducklake")
    env["ANALYTICS_CLIENT_CONFIG"] = str(tmp_path / "missing.yaml")
    with pytest.raises(ValueError, match="client configuration is unreadable"):
        _ = target(env, "fixture")


# client.yaml lists only toolkit sources, so a real name stands in for a fixture.
SOURCE = "okendo"
JOB = "fixture_capture"


def timer(
    refresh: Cadence = "daily", time_zone: str = "UTC", at: time | None = None
) -> dg.ScheduleDefinition:
    return refresh_schedule(
        ScheduleSpec(JOB, cadence_tags(SOURCE), "Reload fixture snapshots."),
        Refresh(refresh, at),
        time_zone,
    )


def test_a_load_job_is_startable_and_serialized_on_its_resource() -> None:
    @dg.asset(key_prefix=["raw", SOURCE], description="Fixture capture.")
    def fixture_raw() -> None:
        return None

    tags = job_tags(SOURCE, timedelta(hours=1))
    job = dg.Definitions(
        assets=[fixture_raw], jobs=[load_job(JOB, [fixture_raw], tags)]
    ).resolve_job_def(JOB)
    assert job.run_tags["analytics/loads-raw"] == "true"
    assert job.tags["analytics/exclusive-resource"] == "okendo"
    assert job.tags["dagster/retry_on_asset_or_op_failure"] == "false"
    assert job.tags["dagster/max_runtime"] == "3600"
    assert job.description == "Fixture capture."


def test_activation_requires_a_readable_settings_file(tmp_path: Path) -> None:
    env = secrets(tmp_path, "other", {})
    with pytest.raises(ValueError, match=rf"{SOURCE}\.json"):
        require_files(env, SOURCE)


def test_remote_activation_requires_a_readable_catalog_password(
    tmp_path: Path,
) -> None:
    env = ducklake(tmp_path)
    Path(env["DUCKLAKE_CATALOG_PASSWORD_PATH"]).unlink()
    _ = secrets(tmp_path, SOURCE, {})
    with pytest.raises(ValueError, match="DUCKLAKE_CATALOG_PASSWORD_PATH"):
        require_files(env, SOURCE)


def test_a_schedule_runs_the_job_at_the_client_cadence() -> None:
    daily = timer()
    assert daily.name == "fixture_capture_refresh_schedule"
    assert daily.job_name == JOB
    assert daily.cron_schedule == "20 6 * * *"
    assert daily.execution_timezone == "UTC"
    assert daily.default_status == dg.DefaultScheduleStatus.STOPPED
    assert daily.tags == {
        "analytics/schedule-role": "refresh",
        "analytics/cadence-setting": "sources.okendo.schedule.refresh",
        "analytics/cadences": "daily weekly",
        "analytics/time-setting": "sources.okendo.schedule.at",
    }
    assert daily.description == "Reload fixture snapshots."
    assert timer("weekly").cron_schedule == "20 6 * * 0"
    assert timer(time_zone="America/New_York").execution_timezone == (
        "America/New_York"
    )


@pytest.mark.parametrize(
    ("cadence", "expected"),
    [
        ("every_5_minutes", "0-59/5 * * * *"),
        ("every_15_minutes", "5-59/15 * * * *"),
        ("hourly", "20 * * * *"),
        ("daily", "20 6 * * *"),
        ("weekly", "20 6 * * 0"),
    ],
)
def test_a_cadence_becomes_a_cron_offset_by_the_schedule_name(
    cadence: Cadence, expected: str
) -> None:
    assert cron(cadence, "fixture_capture_refresh_schedule") == expected


def test_schedules_at_one_cadence_start_at_different_minutes_and_named_hours() -> None:
    names = [f"source_{index}_refresh_schedule" for index in range(20)]
    assert len({cron("hourly", name) for name in names}) > 10
    assert cron("daily", "fixture_capture_refresh_schedule", 1) == "20 1 * * *"


def test_a_daily_or_weekly_schedule_starts_at_the_time_the_client_names() -> None:
    assert timer(at=time(0, 0)).cron_schedule == "0 0 * * *"
    assert timer("weekly", at=time(18, 5)).cron_schedule == "5 18 * * 0"
    assert cron("hourly", "fixture_capture_refresh_schedule", at=time(0, 0)) == (
        "20 * * * *"
    )


def test_every_derived_cron_is_one_dagster_accepts() -> None:
    for cadence in CADENCES:
        for index in range(60):
            _ = dg.ScheduleDefinition(
                name="probe",
                job_name="probe",
                cron_schedule=cron(cadence, f"schedule_{index}"),
            )


def test_a_schedule_skips_while_a_run_is_canceling() -> None:
    at = datetime(2026, 2, 1, tzinfo=UTC)
    assert tick(timer(), at).requests
    result = tick(timer(), at, running=JOB, status=dg.DagsterRunStatus.CANCELING)
    assert not result.requests and result.skip_message


def test_a_waiting_run_holds_a_resource_only_for_a_run_the_queue_did_not_order() -> (
    None
):
    with dg.instance_for_test() as instance:
        for run_id, status in (
            ("mine", dg.DagsterRunStatus.STARTED),
            ("waiting", dg.DagsterRunStatus.NOT_STARTED),
        ):
            _ = instance.add_run(
                dg.DagsterRun(
                    "load",
                    run_id,
                    status=status,
                    tags={EXCLUSIVE_RESOURCE: "shopify-orders"},
                )
            )

        def held(*, queued: bool = True) -> str | None:
            run = holder(instance, "shopify-orders", besides="mine", queued=queued)
            return None if run is None else run.run_id

        # Started untagged, a run took the tag: any other run may be ahead.
        assert held() == "waiting"
        # Started with it, the queue held the others back behind this run.
        assert held(queued=False) is None
        assert holder(instance, "klaviyo") is None
