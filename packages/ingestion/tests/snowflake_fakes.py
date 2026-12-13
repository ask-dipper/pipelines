"""A Snowflake connection read from SQLite and loaded into local DuckDB."""

import json
from datetime import date
from pathlib import Path

import pytest
import sqlalchemy as sa
from analytics_client_config import SqlSnapshot, SqlWindowedTable
from analytics_client_config.sources.snowflake import SnowflakeConnection

from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.snowflake import source as module
from tests import duckdb_reads
from tests.source_environment import SETTINGS

TABLES = {
    "users": SqlSnapshot(),
    "all_events": SqlWindowedTable("time", ("event_id",)),
}
# SQLite names its one schema main, as the connection names Heap's.
CONNECTION = SnowflakeConnection(
    database="HEAP_SHARE",
    schema="main",
    warehouse="LOADING",
    history_start=date(2026, 1, 1),
    schedule=None,
    tables=TABLES,
)


def environment(root: Path) -> dict[str, str]:
    """The local target, with connection ``heap``'s settings file."""
    secrets = root / "secrets"
    secrets.mkdir(exist_ok=True)
    (secrets / "snowflake_heap.json").write_text(json.dumps(SETTINGS["snowflake_heap"]))
    return {
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_SOURCE_SECRETS_ROOT": str(secrets),
        "ANALYTICS_INGESTION_STATE_ROOT": str(root / "state"),
    }


def raw_file(root: Path) -> Path:
    """The local raw file local dbt attaches (ADR 0029)."""
    return duckdb_reads.raw_file(root, "snowflake.heap")


class FakeSnowflake:
    """SQLite tables ``users(user_id, email)`` and ``all_events(event_id,
    user_id, time)``, read as the connection's schema."""

    def __init__(self, root: Path) -> None:
        self.engine = sa.create_engine(f"sqlite:///{root / 'source.sqlite'}")
        self.run(
            "create table users (user_id numeric(38, 0), email text)",
            "create table all_events (event_id numeric(38, 0) not null, "
            "user_id numeric(38, 0), time timestamp)",
        )

    def run(self, *statements: str) -> None:
        with self.engine.begin() as connection:
            for statement in statements:
                _ = connection.exec_driver_sql(statement)

    def install(self, monkeypatch: pytest.MonkeyPatch) -> "FakeSnowflake":
        original = module.connect

        def connect(
            env: dict[str, str], name: str, connection: SnowflakeConnection
        ) -> sa.Engine:
            # The real settings and key checks run first; then SQLite stands in.
            assert original(env, name, connection).dialect.name == "snowflake"
            return self.engine

        monkeypatch.setattr(module, "connect", connect)
        return self


def heap(connection: SnowflakeConnection = CONNECTION) -> WindowedSource:
    return module.source("heap", connection, "UTC")
