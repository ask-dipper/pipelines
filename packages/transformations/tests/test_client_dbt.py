"""analytics-dbt passes the client settings from client.yaml to dbt."""

import os
import subprocess
from pathlib import Path

import pytest
from analytics_client_config import ConfigError

from analytics_transformations.client_dbt import dbt_env, executable
from tests.client_files import ROOT, write_client

GENERATED = (
    "ANALYTICS_ENABLED_SOURCES",
    "ANALYTICS_REPORTING_TIME_ZONE",
    "DBT_TARGET",
    "PGPASSWORD",
)


def test_env_derives_sources_zone_and_target(tmp_path: Path) -> None:
    client = write_client(
        tmp_path, "shopify_orders", "bigquery", "loop_returns", zone="Europe/Paris"
    )
    env = dbt_env({"PATH": "/bin", "ANALYTICS_ENVIRONMENT": "local", **client})
    assert env == {
        "PATH": "/bin",
        "ANALYTICS_ENVIRONMENT": "local",
        **client,
        "ANALYTICS_ENABLED_SOURCES": "bigquery.goodday,loop_returns,shopify_orders",
        "ANALYTICS_REPORTING_TIME_ZONE": "Europe/Paris",
        "DBT_TARGET": "local",
    }


def test_no_enabled_sources_is_an_empty_list(tmp_path: Path) -> None:
    env = dbt_env({"ANALYTICS_ENVIRONMENT": "ci", **write_client(tmp_path)})
    assert env["ANALYTICS_ENABLED_SOURCES"] == ""


@pytest.mark.parametrize("environment", ["local", "ci"])
@pytest.mark.parametrize("warehouse", ["ducklake", "motherduck", "snowflake"])
def test_local_environments_use_local_duckdb_files(
    tmp_path: Path, environment: str, warehouse: str
) -> None:
    client = write_client(tmp_path, warehouse=warehouse)
    env = dbt_env({"ANALYTICS_ENVIRONMENT": environment, **client})
    assert env["DBT_TARGET"] == "local"
    assert "PGPASSWORD" not in env
    assert "MOTHERDUCK_TOKEN" not in env


@pytest.mark.parametrize("environment", ["development", "production"])
def test_remote_environments_use_snowflake_when_chosen(
    tmp_path: Path, environment: str
) -> None:
    client = write_client(tmp_path, warehouse="snowflake")
    env = dbt_env(
        {
            "ANALYTICS_ENVIRONMENT": environment,
            **client,
            "DUCKLAKE_DATA_PATH": "invalid-unused-setting",
        }
    )
    assert env["DBT_TARGET"] == "snowflake"
    assert "PGPASSWORD" not in env


@pytest.mark.parametrize("environment", ["development", "production"])
def test_remote_environments_read_the_ducklake_catalog_password_file(
    tmp_path: Path, environment: str
) -> None:
    password = tmp_path / "catalog_password"
    _ = password.write_text("pg-secret\n")
    env = dbt_env(
        {
            "ANALYTICS_ENVIRONMENT": environment,
            "DUCKLAKE_CATALOG_PASSWORD_PATH": str(password),
            "DUCKLAKE_DATA_PATH": str(tmp_path / "lake"),
            **write_client(tmp_path, warehouse="ducklake"),
        }
    )
    assert env["DBT_TARGET"] == "ducklake"
    assert env["PGPASSWORD"] == "pg-secret"


@pytest.mark.parametrize(
    ("contents", "message"),
    [
        (None, "must be readable"),
        ("  \n", "is empty"),
    ],
)
def test_ducklake_password_file_must_hold_a_password(
    tmp_path: Path, contents: str | None, message: str
) -> None:
    password = tmp_path / "catalog_password"
    if contents is not None:
        _ = password.write_text(contents)
    env = {
        "ANALYTICS_ENVIRONMENT": "production",
        "DUCKLAKE_CATALOG_PASSWORD_PATH": str(password),
        "DUCKLAKE_DATA_PATH": str(tmp_path / "lake"),
        **write_client(tmp_path),
    }
    with pytest.raises(ConfigError, match=message):
        _ = dbt_env(env)


@pytest.mark.parametrize("path", [None, "", "relative/password"])
def test_ducklake_password_path_must_be_absolute(
    tmp_path: Path, path: str | None
) -> None:
    env = {"ANALYTICS_ENVIRONMENT": "development", **write_client(tmp_path)}
    if path is not None:
        env["DUCKLAKE_CATALOG_PASSWORD_PATH"] = path
    with pytest.raises(
        ConfigError, match="DUCKLAKE_CATALOG_PASSWORD_PATH must be an absolute"
    ):
        _ = dbt_env(env)


@pytest.mark.parametrize("environment", ["development", "production"])
def test_remote_environments_read_the_motherduck_token_file(
    tmp_path: Path, environment: str
) -> None:
    token = tmp_path / "motherduck_token"
    _ = token.write_text("md-secret\n")
    env = dbt_env(
        {
            "ANALYTICS_ENVIRONMENT": environment,
            "MOTHERDUCK_TOKEN_PATH": str(token),
            **write_client(tmp_path, warehouse="motherduck"),
        }
    )
    assert env["DBT_TARGET"] == "motherduck"
    assert env["MOTHERDUCK_TOKEN"] == "md-secret"
    assert "PGPASSWORD" not in env


@pytest.mark.parametrize(
    ("contents", "message"),
    [
        (None, "MOTHERDUCK_TOKEN_PATH: .* must be readable"),
        ("  \n", "MOTHERDUCK_TOKEN_PATH: .* is empty"),
    ],
)
def test_motherduck_token_file_must_hold_a_token(
    tmp_path: Path, contents: str | None, message: str
) -> None:
    token = tmp_path / "motherduck_token"
    if contents is not None:
        _ = token.write_text(contents)
    env = {
        "ANALYTICS_ENVIRONMENT": "production",
        "MOTHERDUCK_TOKEN_PATH": str(token),
        **write_client(tmp_path, warehouse="motherduck"),
    }
    with pytest.raises(ConfigError, match=message):
        _ = dbt_env(env)


def test_motherduck_token_path_must_be_absolute(tmp_path: Path) -> None:
    env = {
        "ANALYTICS_ENVIRONMENT": "development",
        "MOTHERDUCK_TOKEN_PATH": "relative/token",
        **write_client(tmp_path, warehouse="motherduck"),
    }
    with pytest.raises(ConfigError, match="MOTHERDUCK_TOKEN_PATH must be an absolute"):
        _ = dbt_env(env)


@pytest.mark.parametrize("environment", [None, "", "staging"])
def test_environment_must_be_selected(tmp_path: Path, environment: str | None) -> None:
    env = write_client(tmp_path)
    if environment is not None:
        env["ANALYTICS_ENVIRONMENT"] = environment
    with pytest.raises(ConfigError, match="ANALYTICS_ENVIRONMENT must be one of"):
        _ = dbt_env(env)


@pytest.mark.parametrize("name", GENERATED)
def test_generated_variables_are_refused(tmp_path: Path, name: str) -> None:
    # Even an empty or matching value: client.yaml is the only source.
    env = {
        "ANALYTICS_ENVIRONMENT": "local",
        **write_client(tmp_path, "shopify_orders"),
        name: "",
    }
    with pytest.raises(ConfigError, match=f"{name} is generated from client.yaml"):
        _ = dbt_env(env)


def test_missing_client_file_fails(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="client configuration is unreadable"):
        _ = dbt_env(
            {
                "ANALYTICS_ENVIRONMENT": "local",
                "ANALYTICS_CLIENT_CONFIG": str(tmp_path / "missing.yaml"),
            }
        )


def _wrapper(env: dict[str, str], *arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [executable("analytics-dbt"), *arguments],
        env=env,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


@pytest.mark.dbt_subprocess
def test_wrapper_execs_dbt_and_returns_its_exit_code(tmp_path: Path) -> None:
    env = {
        **os.environ,
        "ANALYTICS_ENVIRONMENT": "ci",
        **write_client(tmp_path, "shopify_orders"),
    }
    for name in GENERATED:
        _ = env.pop(name, None)
    assert _wrapper(env, "--version").returncode == 0
    # dbt's own failure code, not the wrapper's.
    failed = _wrapper(env, "parse", "--project-dir", str(tmp_path / "missing"))
    assert failed.returncode == 2, failed.stdout + failed.stderr
    assert "analytics-dbt" not in failed.stderr

    refused = _wrapper(env | {"ANALYTICS_REPORTING_TIME_ZONE": "UTC"}, "--version")
    assert refused.returncode == 2
    assert "ANALYTICS_REPORTING_TIME_ZONE is generated from client.yaml" in (
        refused.stderr
    )


# Parsing reads every project file, though it executes no node.
@pytest.mark.dbt("fqn:*", "source:*")
def test_plain_dbt_without_client_settings_fails_clearly(tmp_path: Path) -> None:
    env = {
        **os.environ,
        "DBT_TARGET": "local",
        "DBT_NAMESPACE": "plain",
        "DUCKDB_PATH": str(tmp_path / "warehouse.duckdb"),
    }
    for name in ("ANALYTICS_ENABLED_SOURCES", "ANALYTICS_REPORTING_TIME_ZONE"):
        _ = env.pop(name, None)
    arguments = [
        "parse",
        "--project-dir",
        str(ROOT / "dbt"),
        "--profiles-dir",
        str(ROOT / "dbt"),
        "--target-path",
        str(tmp_path / "target"),
        "--no-partial-parse",
    ]
    result = subprocess.run(
        ["dbt", *arguments], env=env, capture_output=True, text=True, check=False
    )
    assert result.returncode != 0
    assert "ANALYTICS_ENABLED_SOURCES" in result.stdout, result.stdout

    # The time zone has no default either.
    env["ANALYTICS_ENABLED_SOURCES"] = "shopify_orders"
    result = subprocess.run(
        ["dbt", *arguments], env=env, capture_output=True, text=True, check=False
    )
    assert result.returncode != 0
    assert "ANALYTICS_REPORTING_TIME_ZONE" in result.stdout, result.stdout
