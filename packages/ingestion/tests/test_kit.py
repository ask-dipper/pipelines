"""The shared source kit: settings files, destination and job."""

import json
import os
from collections.abc import Mapping
from datetime import UTC, date, datetime
from pathlib import Path
from typing import cast

import dagster as dg
import pytest
from analytics_client_config import CADENCES, Cadence, Schedule
from dlt.destinations.impl.ducklake.configuration import DuckLakeCredentials

from analytics_ingestion.kit.dagster import (
    Load,
    Metadata,
    Windowed,
    cron,
    manual_capture,
)
from analytics_ingestion.kit.runtime import DuckLake, cpus, read_settings, target
from analytics_ingestion.kit.window import DayRequest
from tests.client_files import client, listing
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


@pytest.mark.parametrize(
    ("quota", "expected"),
    [("200000 100000\n", 2), ("50000 100000\n", 1), ("max 100000\n", None)],
)
def test_cpus_follow_the_container_quota(
    tmp_path: Path, quota: str, expected: int | None
) -> None:
    """DuckDB counts the host's CPUs, so a container limited to two would
    run ten threads, each holding its own buffers."""
    cpu_max = tmp_path / "cpu.max"
    _ = cpu_max.write_text(quota)
    assert cpus(cpu_max) == (expected or os.cpu_count())
    assert cpus(tmp_path / "missing") == os.cpu_count()


def test_duckdb_loads_spill_and_use_only_the_container_cpus(tmp_path: Path) -> None:
    """A large merge stays inside the run's memory: one thread per CPU, no
    insertion order to hold, and a temporary directory in the load's state."""
    local = target(secrets(tmp_path, "fixture", {}), "fixture")
    pipeline = local.pipeline("fixture", "raw_fixture")
    with pipeline.sql_client() as client:
        rows = client.execute_sql(
            "select current_setting('threads'),"
            " current_setting('preserve_insertion_order'),"
            " current_setting('temp_directory')"
        )
    assert rows == [(cpus(), False, str(local.root / "duckdb.tmp"))]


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
    assert credentials.global_config == {
        "threads": cpus(),
        "preserve_insertion_order": False,
        "temp_directory": str(remote.root / "duckdb.tmp"),
    }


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
        ({"DUCKLAKE_DATA_PATH": "s3://bucket/lake"}, "DATA_PATH must be an absolute"),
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
SOURCE = "klaviyo"


def build(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *listed: str,
    env: dict[str, str] | None = None,
    schedule: Schedule | None = None,
) -> dg.Definitions:
    """Build the job with ``listed`` sources in client.yaml."""
    return manual_capture(
        listing(monkeypatch, tmp_path, *listed),
        secrets(tmp_path, SOURCE, {}) if env is None else env,
        source=SOURCE,
        asset="fixture_raw",
        job=Load("fixture_capture", "raw_fixture"),
        kinds={"dlt"},
        description="Fixture capture.",
        run=lambda _env: {"rows": 1},
        schedule=schedule,
    )


def test_unlisted_source_registers_no_job(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    assert not build(monkeypatch, tmp_path).jobs
    assert not build(monkeypatch, tmp_path, "tiktok_ads").jobs


def test_listed_source_registers_a_manual_serialized_job(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    definitions = build(monkeypatch, tmp_path, SOURCE)
    job = definitions.resolve_job_def("fixture_capture")
    assert job.tags["analytics/exclusive-resource"] == "klaviyo"
    assert job.tags["dagster/retry_on_asset_or_op_failure"] == "false"
    assert job.tags["dagster/max_runtime"] == "3600"
    assert definitions.schedules is None
    asset = definitions.resolve_assets_def(dg.AssetKey(["raw", SOURCE, "fixture_raw"]))
    assert dg.materialize([asset]).success


def test_activation_requires_a_readable_settings_file(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = secrets(tmp_path, "other", {})
    with pytest.raises(ValueError, match=rf"{SOURCE}\.json"):
        _ = build(monkeypatch, tmp_path, SOURCE, env=env)


def test_remote_activation_requires_a_readable_catalog_password(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = ducklake(tmp_path)
    Path(env["DUCKLAKE_CATALOG_PASSWORD_PATH"]).unlink()
    _ = secrets(tmp_path, SOURCE, {})
    with pytest.raises(ValueError, match="DUCKLAKE_CATALOG_PASSWORD_PATH"):
        _ = build(monkeypatch, tmp_path, SOURCE, env=env)


START = datetime(2026, 1, 1, tzinfo=UTC)


def test_a_schedule_runs_the_job_at_the_client_cadence(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    definitions = build(
        monkeypatch, tmp_path, SOURCE, schedule=Schedule(START, "daily")
    )
    (timer,) = definitions.schedules or []
    assert isinstance(timer, dg.ScheduleDefinition)
    assert timer.name == "fixture_capture_refresh_schedule"
    assert timer.job_name == "fixture_capture"
    assert timer.cron_schedule == "20 6 * * *"
    assert timer.execution_timezone == "UTC"
    assert timer.default_status == dg.DefaultScheduleStatus.STOPPED
    assert timer.tags == {
        "analytics/cadence-setting": "sources.klaviyo.schedule.refresh",
        "analytics/cadences": "daily weekly",
    }

    weekly = build(monkeypatch, tmp_path, SOURCE, schedule=Schedule(START, "weekly"))
    (timer,) = weekly.schedules or []
    assert isinstance(timer, dg.ScheduleDefinition)
    assert timer.cron_schedule == "20 6 * * 0"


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


def test_every_derived_cron_is_one_dagster_accepts() -> None:
    for cadence in CADENCES:
        for index in range(60):
            _ = dg.ScheduleDefinition(
                name="probe",
                job_name="probe",
                cron_schedule=cron(cadence, f"schedule_{index}"),
            )


def test_a_schedule_skips_while_a_run_is_canceling(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    definitions = build(
        monkeypatch, tmp_path, SOURCE, schedule=Schedule(START, "daily")
    )
    (timer,) = definitions.schedules or []
    assert isinstance(timer, dg.ScheduleDefinition)
    at = datetime(2026, 2, 1, tzinfo=UTC)
    assert tick(timer, at).requests
    result = tick(
        timer, at, running="fixture_capture", status=dg.DagsterRunStatus.CANCELING
    )
    assert not result.requests and result.skip_message


def test_a_schedule_follows_the_reporting_time_zone(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    config = client(
        monkeypatch, tmp_path, f"sources:\n  {SOURCE}:\n", "America/New_York"
    )
    definitions = manual_capture(
        config,
        secrets(tmp_path, SOURCE, {}),
        source=SOURCE,
        asset="fixture_raw",
        job=Load("fixture_capture", "raw_fixture"),
        kinds={"dlt"},
        description="Fixture capture.",
        run=lambda _env: {"rows": 1},
        schedule=Schedule(START, "daily"),
    )
    (timer,) = definitions.schedules or []
    assert isinstance(timer, dg.ScheduleDefinition)
    assert timer.execution_timezone == "America/New_York"


def windowed(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, seen: list[DayRequest | None]
) -> dg.JobDefinition:
    """A job whose loader takes the days a run asks for."""

    def run(_env: Mapping[str, str], request: DayRequest | None) -> Metadata:
        seen.append(request)
        return {"rows": 1}

    definitions = manual_capture(
        listing(monkeypatch, tmp_path, SOURCE),
        secrets(tmp_path, SOURCE, {}),
        source=SOURCE,
        asset="fixture_raw",
        job=Load("fixture_capture", "raw_fixture"),
        kinds={"dlt"},
        description="Fixture capture.",
        run=Windowed(run, largest=30),
    )
    return definitions.resolve_job_def("fixture_capture")


def test_a_windowed_job_reads_recent_days_with_no_settings(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    seen: list[DayRequest | None] = []
    job = windowed(monkeypatch, tmp_path, seen)

    with dg.instance_for_test() as instance:
        assert job.execute_in_process(instance=instance).success

    assert seen == [None]


def test_a_windowed_job_passes_the_days_asked_for(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    seen: list[DayRequest | None] = []
    job = windowed(monkeypatch, tmp_path, seen)
    settings = {"start": "2026-09-01", "end": "2026-09-30"}

    with dg.instance_for_test() as instance:
        assert job.execute_in_process(
            instance=instance,
            run_config={"ops": {"raw__klaviyo__fixture_raw": {"config": settings}}},
        ).success

    assert seen == [DayRequest(date(2026, 9, 1), date(2026, 9, 30))]


def test_a_windowed_job_loads_a_long_stretch_piece_by_piece(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    seen: list[DayRequest | None] = []
    job = windowed(monkeypatch, tmp_path, seen)
    settings = {"start": "2026-01-01", "end": "2026-03-05"}

    with dg.instance_for_test() as instance:
        result = job.execute_in_process(
            instance=instance,
            run_config={"ops": {"raw__klaviyo__fixture_raw": {"config": settings}}},
        )

    assert seen == [
        DayRequest(date(2026, 1, 1), date(2026, 1, 30)),
        DayRequest(date(2026, 1, 31), date(2026, 3, 1)),
        DayRequest(date(2026, 3, 2), date(2026, 3, 5)),
    ]
    # Counts add up across the pieces, and the run says what it was asked.
    [event] = result.get_asset_materialization_events()
    metadata = event.step_materialization_data.materialization.metadata
    assert {name: value.value for name, value in metadata.items()} == {
        "rows": 3,
        "pieces": 3,
        "requested_start": "2026-01-01",
        "requested_end": "2026-03-05",
    }


def test_a_piece_that_fails_stops_the_run_after_the_pieces_before_it() -> None:
    loaded: list[DayRequest | None] = []

    def load(_env: Mapping[str, str], request: DayRequest | None) -> Metadata:
        if len(loaded) == 1:
            raise RuntimeError("the source is down")
        loaded.append(request)
        return {"rows": 1}

    stretch = DayRequest(date(2026, 1, 1), date(2026, 3, 5))
    with pytest.raises(RuntimeError, match="the source is down"):
        _ = Windowed(load, largest=30).run({}, stretch)

    assert loaded == [DayRequest(date(2026, 1, 1), date(2026, 1, 30))]
