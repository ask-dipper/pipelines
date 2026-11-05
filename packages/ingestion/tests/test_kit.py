"""The shared source kit: settings files, destination and job."""

import json
from pathlib import Path

import dagster as dg
import pytest

from analytics_ingestion.kit.dagster import manual_capture
from analytics_ingestion.kit.runtime import MotherDuck, read_settings, target
from tests.client_files import listing
from tests.client_files import serving as client_serving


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


def test_remote_target_loads_motherduck_when_client_yaml_names_it(
    tmp_path: Path,
) -> None:
    token = tmp_path / "motherduck_token"
    _ = token.write_text("md-s3cr3t-token\n")
    env = (
        serving(tmp_path, "motherduck")
        | SNOWFLAKE
        | {
            "MOTHERDUCK_DATABASE": "lola_development",
            "MOTHERDUCK_TOKEN_PATH": str(token),
        }
    )
    remote = target(env, "fixture")
    assert remote.warehouse == MotherDuck("lola_development", token)
    assert remote.identity == ("motherduck", "lola_development")
    assert remote.credential_files() == [("MOTHERDUCK_TOKEN_PATH", token)]
    assert "s3cr3t" not in repr(remote)
    destination = remote.pipeline("fixture", "raw_fixture").destination
    assert destination.destination_type == "dlt.destinations.motherduck"
    assert destination.config_params["credentials"] == {
        "database": "lola_development",
        "password": "md-s3cr3t-token",
    }


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"MOTHERDUCK_DATABASE": ""}, "Set MOTHERDUCK_DATABASE"),
        ({"MOTHERDUCK_DATABASE": "lola-dev"}, "MOTHERDUCK_DATABASE must be an"),
        ({"MOTHERDUCK_TOKEN_PATH": ""}, "Set MOTHERDUCK_TOKEN_PATH"),
        ({"MOTHERDUCK_TOKEN_PATH": "token"}, "MOTHERDUCK_TOKEN_PATH must be an"),
    ],
)
def test_motherduck_target_needs_a_database_and_token_file(
    tmp_path: Path, change: dict[str, str], message: str
) -> None:
    env = serving(tmp_path, "motherduck") | {
        "MOTHERDUCK_DATABASE": "lola_development",
        "MOTHERDUCK_TOKEN_PATH": str(tmp_path / "token"),
    }
    with pytest.raises(ValueError, match=message):
        _ = target(env | change, "fixture")


@pytest.mark.parametrize("content", [None, "  \n"])
def test_unusable_motherduck_token_stops_the_load(
    tmp_path: Path, content: str | None
) -> None:
    token = tmp_path / "token"
    if content is not None:
        _ = token.write_text(content)
    env = serving(tmp_path, "motherduck") | {
        "MOTHERDUCK_DATABASE": "lola_development",
        "MOTHERDUCK_TOKEN_PATH": str(token),
    }
    remote = target(env, "fixture")
    with pytest.raises(ValueError, match="MOTHERDUCK_TOKEN_PATH"):
        _ = remote.pipeline("fixture", "raw_fixture")


def test_remote_target_needs_the_client_configuration(tmp_path: Path) -> None:
    env = serving(tmp_path, "motherduck")
    env["ANALYTICS_CLIENT_CONFIG"] = str(tmp_path / "missing.yaml")
    with pytest.raises(ValueError, match="client configuration is unreadable"):
        _ = target(env, "fixture")


# client.yaml lists only toolkit sources, so a real name stands in for a fixture.
SOURCE = "impact_radius"


def build(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    *listed: str,
    env: dict[str, str] | None = None,
) -> dg.Definitions:
    """Build the job with ``listed`` sources in client.yaml."""
    return manual_capture(
        listing(monkeypatch, tmp_path, *listed),
        secrets(tmp_path, SOURCE, {}) if env is None else env,
        source=SOURCE,
        asset="fixture_raw",
        job="fixture_capture",
        kinds={"dlt"},
        description="Fixture capture.",
        run=lambda _env: {"rows": 1},
    )


def test_unlisted_source_registers_no_job(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    assert not build(monkeypatch, tmp_path).jobs
    assert not build(monkeypatch, tmp_path, "goodday").jobs


def test_listed_source_registers_a_manual_serialized_job(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    definitions = build(monkeypatch, tmp_path, SOURCE)
    job = definitions.resolve_job_def("fixture_capture")
    assert job.tags["analytics/exclusive-resource"] == "impact-radius"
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


def test_remote_activation_requires_a_readable_motherduck_token(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = serving(tmp_path, "motherduck") | {
        "MOTHERDUCK_DATABASE": "lola_development",
        "MOTHERDUCK_TOKEN_PATH": str(tmp_path / "missing_token"),
    }
    _ = secrets(tmp_path, SOURCE, {})
    with pytest.raises(ValueError, match="MOTHERDUCK_TOKEN_PATH"):
        _ = build(monkeypatch, tmp_path, SOURCE, env=env)
