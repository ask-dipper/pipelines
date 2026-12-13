"""A BigQuery connection read from SQLite and loaded into local DuckDB."""

import json
from datetime import date
from pathlib import Path

import pytest
import sqlalchemy as sa
from analytics_client_config import SqlSnapshot, SqlWindowedTable
from analytics_client_config.sources.bigquery import BigQueryConnection

from analytics_ingestion.bigquery import source as module
from analytics_ingestion.kit.windowed import WindowedSource
from tests import duckdb_reads

ACCOUNT: dict[str, object] = {"type": "service_account"}
TABLES = {
    "inventory_by_item": SqlSnapshot(),
    "orders": SqlWindowedTable("updated_at", ("order_id",)),
}
CONNECTION = BigQueryConnection(
    project="source-project",
    dataset="merchant_fixture",
    billing_project="billing-project",
    location="US",
    history_start=date(2026, 1, 1),
    schedule=None,
    tables=TABLES,
)


def environment(root: Path) -> dict[str, str]:
    """The local target, with connection ``goodday``'s settings file."""
    secrets = root / "secrets"
    secrets.mkdir(exist_ok=True)
    (secrets / "bigquery_goodday.json").write_text(
        json.dumps({"service_account": ACCOUNT})
    )
    return {
        "ANALYTICS_ENVIRONMENT": "local",
        "ANALYTICS_SOURCE_SECRETS_ROOT": str(secrets),
        "ANALYTICS_INGESTION_STATE_ROOT": str(root / "state"),
    }


def raw_file(root: Path) -> Path:
    """The local raw file local dbt attaches (ADR 0029)."""
    return duckdb_reads.raw_file(root, "bigquery.goodday")


class FakeBigQuery:
    """SQLite tables ``inventory_by_item(item_id, on_hand)`` and
    ``orders(order_id, status, updated_at)``, read as the connection's
    dataset."""

    def __init__(self, root: Path) -> None:
        self.engine = sa.create_engine(f"sqlite:///{root / 'source.sqlite'}")
        self.run(
            "create table inventory_by_item (item_id integer, on_hand numeric(38, 9))",
            "create table orders (order_id integer not null, status text, "
            "updated_at timestamp)",
        )
        self.reads = 0

    def run(self, *statements: str) -> None:
        with self.engine.begin() as connection:
            for statement in statements:
                _ = connection.exec_driver_sql(statement)

    def install(self, monkeypatch: pytest.MonkeyPatch) -> "FakeBigQuery":
        original = module.connect

        def connect(
            env: dict[str, str], name: str, connection: BigQueryConnection
        ) -> tuple[sa.Engine, str]:
            # The real settings checks run first; then SQLite stands in.
            _, schema = original(env, name, connection)
            assert schema == "source-project.merchant_fixture"
            self.reads += 1
            return self.engine, "main"

        def engine(_billing: str, _location: str, _info: object) -> sa.Engine:
            return self.engine

        monkeypatch.setattr(module, "connect", connect)
        monkeypatch.setattr(module, "engine_from_info", engine)
        return self


def goodday(connection: BigQueryConnection = CONNECTION) -> WindowedSource:
    return module.source("goodday", connection, "UTC")
