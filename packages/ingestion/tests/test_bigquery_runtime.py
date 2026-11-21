"""Live access requires an explicit target, a listed connection and its key file."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest
import sqlalchemy as sa

from analytics_ingestion.bigquery import runtime
from analytics_ingestion.bigquery.runtime import load_connection, settings_from_env
from tests.duckdb_reads import coverage, raw_rows

ACCOUNT: dict[str, object] = {"type": "service_account"}
CLIENT = """\
version: 1
client: fixture
reporting_time_zone: UTC
warehouse: snowflake
sources:
  bigquery:
    goodday:
      project: source-project
      dataset: merchant_fixture
      billing_project: billing-project
      location: US
      tables:
        inventory_by_item: {mode: snapshot}
        items: {mode: scd2}
"""


def environment(root: Path, client: str = CLIENT) -> dict[str, str]:
    secrets = root / "secrets"
    secrets.mkdir(exist_ok=True)
    (secrets / "bigquery_goodday.json").write_text(
        json.dumps({"service_account": ACCOUNT})
    )
    (root / "client.yaml").write_text(client)
    return {
        "ANALYTICS_CLIENT_CONFIG": str(root / "client.yaml"),
        "ANALYTICS_ENVIRONMENT": "development",
        "ANALYTICS_SOURCE_SECRETS_ROOT": str(secrets),
        "ANALYTICS_INGESTION_STATE_ROOT": str(root / "state"),
        "SNOWFLAKE_ACCOUNT": "account",
        "SNOWFLAKE_USER": "loader",
        "SNOWFLAKE_ROLE": "loader_role",
        "SNOWFLAKE_DATABASE": "development",
        "SNOWFLAKE_WAREHOUSE": "loader_warehouse",
        "SNOWFLAKE_PRIVATE_KEY_PATH": str(root / "key.pem"),
    }


def local_environment(root: Path) -> dict[str, str]:
    """ADR 0029: local needs the source controls but no Snowflake settings."""
    env = {
        key: value
        for key, value in environment(root).items()
        if not key.startswith("SNOWFLAKE_")
    }
    env["ANALYTICS_ENVIRONMENT"] = "local"
    return env


@pytest.mark.parametrize("target", ["", "ci", "prod", "invalid"])
def test_live_entrypoint_rejects_implicit_or_ci_access(
    tmp_path: Path, target: str
) -> None:
    env = environment(tmp_path)
    env["ANALYTICS_ENVIRONMENT"] = target
    with pytest.raises(ValueError, match="ANALYTICS_ENVIRONMENT"):
        _ = settings_from_env(env, "goodday")


def test_unlisted_connection_fails_before_reading_anything(tmp_path: Path) -> None:
    with pytest.raises(ValueError, match=r"sources\.bigquery\.other is not listed"):
        _ = settings_from_env(environment(tmp_path), "other")


def test_missing_key_file_is_named(tmp_path: Path) -> None:
    env = environment(tmp_path)
    (tmp_path / "secrets" / "bigquery_goodday.json").unlink()
    with pytest.raises(ValueError, match="bigquery_goodday.json"):
        _ = settings_from_env(env, "goodday")


def test_the_key_is_the_service_account_field(tmp_path: Path) -> None:
    """The file is the form's: the key alone at the top level is refused."""
    env = environment(tmp_path)
    (tmp_path / "secrets" / "bigquery_goodday.json").write_text(json.dumps(ACCOUNT))
    with pytest.raises(
        ValueError, match="bigquery_goodday.json must set service_account"
    ):
        _ = settings_from_env(env, "goodday")


def test_pipeline_state_separates_environment_source_and_destination(
    tmp_path: Path,
) -> None:
    env = environment(tmp_path)
    dev = settings_from_env(env, "goodday")
    assert dev.service_account == ACCOUNT
    env["SNOWFLAKE_DATABASE"] = "another_database"
    other = settings_from_env(env, "goodday")
    assert dev.pipeline_name != other.pipeline_name
    _ = environment(tmp_path, CLIENT.replace("merchant_fixture", "another"))
    assert settings_from_env(env, "goodday").pipeline_name != other.pipeline_name


def test_local_loads_every_table_into_the_raw_file_local_dbt_attaches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = sa.create_engine(f"sqlite:///{tmp_path / 'source.sqlite'}")
    with source.begin() as connection:
        for table in ("inventory_by_item", "items"):
            _ = connection.exec_driver_sql(f"create table {table} (id integer)")
            _ = connection.exec_driver_sql(f"insert into {table} values (1), (2)")
    disposed: list[bool] = []
    schemas: list[str] = []

    def engine(billing: str, location: str, info: dict[str, object]) -> sa.Engine:
        assert (billing, location, info) == ("billing-project", "US", ACCOUNT)
        monkeypatch.setattr(source, "dispose", lambda: disposed.append(True))
        return source

    original = runtime.load_table

    def load_table(
        writes: runtime.Writes,
        engine: sa.Engine,
        schema: str,
        table: str,
        spec: runtime.BigQueryTable,
    ) -> runtime.TableReport:
        schemas.append(schema)
        return original(writes, engine, "main", table, spec)

    monkeypatch.setattr(runtime, "engine_from_info", engine)
    monkeypatch.setattr(runtime, "load_table", load_table)

    reports = load_connection(local_environment(tmp_path), "goodday")

    assert [(r.table, r.mode, r.row_count) for r in reports] == [
        ("inventory_by_item", "snapshot", 2),
        ("items", "scd2", 2),
    ]
    assert schemas == ["source-project.merchant_fixture"] * 2
    assert disposed == [True]
    raw = tmp_path / "state" / "goodday" / "local" / "goodday.duckdb"
    assert raw_rows(
        raw,
        "select (select count(*) from raw_goodday.inventory_by_item), "
        "(select row_count from raw_goodday.inventory_by_item_captures), "
        "(select count(*) from raw_goodday.items)",
    ) == [(2, 2, 2)]


def test_a_connection_is_complete_until_its_reads_started(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = sa.create_engine(f"sqlite:///{tmp_path / 'source.sqlite'}")
    with source.begin() as connection:
        for table in ("inventory_by_item", "items"):
            _ = connection.exec_driver_sql(f"create table {table} (id integer)")
    original = runtime.load_table

    def load_table(
        writes: runtime.Writes,
        engine: sa.Engine,
        _schema: str,
        table: str,
        spec: runtime.BigQueryTable,
    ) -> runtime.TableReport:
        return original(writes, engine, "main", table, spec)

    def engine(_billing: str, _location: str, _info: dict[str, object]) -> sa.Engine:
        return source

    monkeypatch.setattr(runtime, "engine_from_info", engine)
    monkeypatch.setattr(runtime, "load_table", load_table)
    before = datetime.now(UTC)

    _ = load_connection(local_environment(tmp_path), "goodday")

    raw = tmp_path / "state" / "goodday" / "local" / "goodday.duckdb"
    [(name, until)] = coverage(raw).items()
    assert name == "bigquery.goodday"
    assert before <= until <= datetime.now(UTC)
