"""Load one client.yaml BigQuery connection into ``raw_<name>``.

The connection's service-account key is ``service_account`` in the settings
file ``bigquery_<name>.json`` (``settings_forms.BIGQUERY``). Remote targets
load the client's warehouse; the local target loads
``<state root>/<name>/local/<name>.duckdb``, which local dbt attaches
(ADR 0029). CI uses fixtures only.

Tables load one after another, each in its own load package, in the order
client.yaml lists them:

- ``snapshot`` appends every complete read with count evidence.
- ``scd2`` reads the whole table; dlt closes changed and missing rows in
  ``_dlt_valid_to`` and adds new versions. A read with no rows changes nothing.
- ``change_timestamp`` reads rows from the last ``cursor`` value on and merges
  them on ``primary_key``, keeping the newest row per key. Source deletes stay.
"""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime

import dlt
import sqlalchemy as sa
from analytics_client_config import BigQueryConnection, BigQueryTable, load
from dlt.common.schema.typing import TTableSchemaColumns, TWriteDispositionConfig

from analytics_ingestion.bigquery.reader import engine_from_info, read_table
from analytics_ingestion.bigquery.snapshot import capture_snapshot
from analytics_ingestion.client import not_listed
from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.runtime import Target, target
from analytics_ingestion.kit.settings_file import json_value
from analytics_ingestion.kit.writes import Writes, open_writes
from analytics_ingestion.settings_forms import BIGQUERY

SCD2: TWriteDispositionConfig = {"disposition": "merge", "strategy": "scd2"}
MERGE: TWriteDispositionConfig = {"disposition": "merge", "strategy": "delete-insert"}


def dataset_name(connection: str) -> str:
    """The dataset connection ``connection`` loads."""
    return f"raw_{connection}"


@dataclass(frozen=True)
class TableReport:
    table: str
    mode: str
    row_count: int
    load_ids: tuple[str, ...]


@dataclass(frozen=True)
class Settings:
    name: str
    connection: BigQueryConnection
    target: Target
    service_account: dict[str, object] = field(repr=False)

    @property
    def dataset(self) -> str:
        return dataset_name(self.name)

    @property
    def schema(self) -> str:
        return f"{self.connection.project}.{self.connection.dataset}"

    @property
    def pipeline_name(self) -> str:
        return self.target.pipeline_name(self.dataset, scope=self.schema)


def settings_from_env(env: Mapping[str, str], name: str) -> Settings:
    """Validate all controls before credentials, source reads, or warehouse writes."""
    connection = load(env).sources.bigquery.get(name)
    if connection is None:
        raise ValueError(not_listed(f"bigquery.{name}"))
    destination = target(env, name)
    values = BIGQUERY.connection(name).read(env)
    return Settings(
        name, connection, destination, json_value(values, "service_account")
    )


def load_table(
    writes: Writes, engine: sa.Engine, schema: str, table: str, spec: BigQueryTable
) -> TableReport:
    """Read ``schema.table`` and load it as ``spec.mode`` says."""
    relation = f"{schema}.{table}"
    if spec.mode == "snapshot":
        observed_at = datetime.now(UTC)
        resource, columns = read_table(engine, schema, table)
        result = capture_snapshot(
            writes,
            table=table,
            source_relation=relation,
            observed_at=observed_at,
            columns=columns,
            rows=resource,
        )
        return TableReport(table, spec.mode, result.row_count, result.load_ids)

    cursor = None
    if spec.cursor is not None:
        cursor = dlt.sources.incremental[datetime](spec.cursor)
    resource, columns = read_table(engine, schema, table, incremental=cursor)
    hints: TTableSchemaColumns = {
        name: {**column, "nullable": False} if name in spec.primary_key else column
        for name, column in columns.items()
    }
    for key in (*spec.primary_key, *filter(None, [spec.cursor])):
        if key not in columns:
            raise ValueError(f"{relation} has no column {key}")
    if spec.cursor is not None:
        # Of rows sharing a key, the merge keeps the one with the newest cursor.
        hints[spec.cursor] = {**hints[spec.cursor], "dedup_sort": "desc"}
    count = 0

    def counted(row: object) -> object:
        nonlocal count
        count += 1
        return row

    _ = resource.add_map(counted).apply_hints(
        write_disposition=SCD2 if spec.mode == "scd2" else MERGE,
        primary_key=list(spec.primary_key) or None,
        columns=hints,
        schema_contract={
            "tables": "evolve",
            "columns": "evolve",
            "data_type": "freeze",
        },
        additional_table_hints={"description": _description(relation, spec)},
    )
    info = writes.run(resource)
    return TableReport(table, spec.mode, count, tuple(info.loads_ids))


def _description(relation: str, spec: BigQueryTable) -> str:
    if spec.mode == "scd2":
        return f"Row history of {relation}; _dlt_valid_to is null on current rows."
    keys = ", ".join(spec.primary_key)
    return f"Latest row per {keys} of {relation}, read past {spec.cursor}."


def load_connection(env: Mapping[str, str], name: str) -> list[TableReport]:
    """Orchestrated run; serialize writers and preserve this state directory."""
    settings = settings_from_env(env, name)
    pipeline = settings.target.pipeline(settings.pipeline_name, settings.dataset)
    # A pending package from a failed run loads first, with no source query.
    writes = open_writes(pipeline)
    connection = settings.connection
    engine = engine_from_info(
        connection.billing_project, connection.location, settings.service_account
    )
    started = datetime.now(UTC)
    try:
        reports = [
            load_table(writes, engine, settings.schema, table, spec)
            for table, spec in connection.tables.items()
        ]
    finally:
        engine.dispose()
    # Each table's query ran after the run started and read every row the
    # table then held, or every row past its cursor.
    coverage.publish(pipeline, f"bigquery.{name}", started)
    return reports
