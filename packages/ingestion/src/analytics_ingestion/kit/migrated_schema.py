"""Recover dlt table definitions, not pipeline cursors, across a dataset rename."""

from collections.abc import Sequence
from typing import cast

from analytics_client_config import SchemaRename
from dlt.common.destination.exceptions import DestinationUndefinedEntity
from dlt.common.json import json
from dlt.common.schema import Schema
from dlt.common.schema.typing import LOADS_TABLE_NAME
from dlt.destinations.job_client_impl import SqlJobClientBase
from dlt.destinations.sql_client import SqlClientBase
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.migration_files import LEDGER_SCHEMA, LEDGER_TABLE


def _legacy_version(sql: SqlClientBase[object], rename: SchemaRename) -> str | None:
    """The final successful load before the rename. Never fall back to an
    earlier version: its tables may already have been dropped."""
    loads = sql.make_qualified_table_name(LOADS_TABLE_NAME)
    with sql.with_alternative_dataset_name(LEDGER_SCHEMA):
        ledger = sql.make_qualified_table_name(LEDGER_TABLE)
    try:
        rows: Sequence[Sequence[object]] | None = sql.execute_sql(
            f"select schema_version_hash from {loads} where status = 0 "
            f"and inserted_at <= (select min(recorded_at) from {ledger} "
            "where migration_id = %s and source = %s and old_schema = %s "
            "and new_schema = %s and status = 'completed') "
            "order by inserted_at desc, load_id desc limit 1",
            rename.id,
            rename.source,
            rename.old_schema,
            rename.new_schema,
        )
    except DestinationUndefinedEntity:
        return None  # No migration receipt or retained dlt load history.
    return version if rows and isinstance(version := rows[0][0], str) else None


def restore_migrated_schema(
    pipeline: Pipeline, renames: Sequence[SchemaRename], schema_name: str | None = None
) -> None:
    """Fill gaps in the current schema from the last pre-rename load. Only
    restore tables whose columns still exist. Keep newer definitions as-is."""
    rename = next((r for r in renames if r.new_schema == pipeline.dataset_name), None)
    if rename is None:
        return
    with pipeline.sql_client() as sql:
        version = _legacy_version(sql, rename)
    if version is None:
        return
    pipeline.sync_destination()
    with pipeline.destination_client() as client:
        if not isinstance(client, SqlJobClientBase):
            return
        stored = client.get_stored_schema_by_hash(version)
        if not stored or (schema_name and stored.schema_name != schema_name):
            return
        legacy = Schema.from_dict(cast(dict[str, object], json.loads(stored.schema)))
        schema = (
            pipeline.default_schema
            if pipeline.default_schema_name
            else Schema(legacy.name)
        )
        if schema.name != legacy.name:
            return
        missing = set(legacy.data_table_names()) - schema.tables.keys()
        fold = client.capabilities.casefold_identifier
        present = {
            name
            for name, columns in client.get_storage_tables(missing)
            if columns
            and set(map(fold, legacy.get_table_columns(name))) <= columns.keys()
        }
    if not present:
        return
    # dlt nested table names extend their parent's name.
    for name in sorted(present, key=len):
        table = legacy.tables[name]
        if not (parent := table.get("parent")) or parent in schema.tables:
            _ = schema.update_table(table)
    with pipeline.managed_state():
        _ = pipeline.schemas.save_schema(schema)
        pipeline.default_schema_name = schema.name
