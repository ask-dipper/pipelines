"""dlt plumbing shared by the Shopify sources.

Column declarations, their dlt hints, the write settings every raw table uses,
and the pipeline each source builds. Each source keeps its own pipeline name,
so state and load packages stay separate.
"""

from __future__ import annotations

from collections.abc import Generator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Literal

from dlt.common.schema.typing import (
    TColumnSchema,
    TSchemaContract,
    TTableSchemaColumns,
    TWriteDispositionConfig,
)
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.runtime import Snowflake
from analytics_ingestion.shopify.errors import ShopifyIngestionError
from analytics_ingestion.shopify.jsonvalue import DECIMAL_PRECISION, DECIMAL_SCALE
from analytics_ingestion.shopify.settings import Settings

ColumnType = Literal["text", "timestamp", "bool", "bigint", "decimal"]
Row = dict[str, object]

SCHEMA_CONTRACT: TSchemaContract = {
    "tables": "evolve",
    "columns": "evolve",
    "data_type": "freeze",
}
MERGE: TWriteDispositionConfig = {"disposition": "merge", "strategy": "delete-insert"}
LAG_SECONDS = 120


@dataclass(frozen=True)
class Column:
    """A raw column. ``description`` documents its meaning for readers."""

    name: str
    data_type: ColumnType
    nullable: bool = True
    description: str = field(kw_only=True)


def column_hints(columns: Sequence[Column]) -> TTableSchemaColumns:
    """dlt column hints; decimals use the fixed raw precision on every target."""
    hints: TTableSchemaColumns = {}
    for item in columns:
        column: TColumnSchema = {
            "name": item.name,
            "data_type": item.data_type,
            "nullable": item.nullable,
        }
        if item.data_type == "decimal":
            column["precision"] = DECIMAL_PRECISION
            column["scale"] = DECIMAL_SCALE
        hints[item.name] = column
    return hints


def pipeline(settings: Settings, name: str) -> Pipeline:
    """The ``name`` pipeline for the configured shop; its state lives in the
    destination, keyed by this pipeline name."""
    handle = settings.shop_handle.replace("-", "_")
    return settings.target.pipeline(
        f"shopify_{name}_dlt_{settings.environment}_{handle}",
        settings.dataset.lower(),
    )


_DUCKDB_TYPES = {
    "text": "varchar",
    "timestamp": "timestamp with time zone",
    "bool": "boolean",
    "bigint": "bigint",
    "decimal": f"decimal({DECIMAL_PRECISION}, {DECIMAL_SCALE})",
}
_SNOWFLAKE_TYPES = {
    "text": "varchar",
    "timestamp": "timestamp_tz",
    "bool": "boolean",
    "bigint": "number(19, 0)",
    "decimal": f"number({DECIMAL_PRECISION}, {DECIMAL_SCALE})",
}
_DLT_CHILD_COLUMNS = ("_dlt_root_id", "_dlt_parent_id", "_dlt_list_idx", "_dlt_id")


def ensure_child_tables(
    pipeline: Pipeline,
    settings: Settings,
    root: str,
    nested: Mapping[tuple[str, ...], Sequence[Column]],
) -> None:
    """Create declared child tables that no row has needed yet, so consumers can
    query a store that has none of some child, such as metafields. dlt
    creates a nested table only when a row first needs it; a later load finds
    the table, with the same columns dlt would have created, and fills it."""
    snowflake = isinstance(settings.target.warehouse, Snowflake)
    types = _SNOWFLAKE_TYPES if snowflake else _DUCKDB_TYPES
    with pipeline.sql_client() as client:
        for path, columns in nested.items():
            name = client.make_qualified_table_name(f"{root}__{'__'.join(path)}")
            declared = [
                f"{client.escape_column_name(c.name)} {types[c.data_type]}"
                for c in columns
            ]
            dlt_columns = [
                f"{client.escape_column_name(c)} "
                f"{types['bigint'] if c == '_dlt_list_idx' else types['text']}"
                for c in _DLT_CHILD_COLUMNS
            ]
            client.execute_sql(
                f"create table if not exists {name} "
                f"({', '.join([*declared, *dlt_columns])})"
            )


@contextmanager
def source_failures() -> Generator[None]:
    """Raise the source error behind a failed dlt step in its place, so callers
    see the ShopifyIngestionError rather than dlt's wrapper."""
    try:
        yield
    except PipelineStepFailed as error:
        cause: BaseException | None = error
        while cause is not None and not isinstance(cause, ShopifyIngestionError):
            cause = cause.__cause__ or cause.__context__
        if cause is None:
            raise
        raise cause from error


_DUCKDB_TYPES = {
    "text": "varchar",
    "timestamp": "timestamp with time zone",
    "bool": "boolean",
    "bigint": "bigint",
    "decimal": f"decimal({DECIMAL_PRECISION}, {DECIMAL_SCALE})",
}
_SNOWFLAKE_TYPES = {
    "text": "varchar",
    "timestamp": "timestamp_tz",
    "bool": "boolean",
    "bigint": "number(19, 0)",
    "decimal": f"number({DECIMAL_PRECISION}, {DECIMAL_SCALE})",
}
_DLT_CHILD_COLUMNS = ("_dlt_root_id", "_dlt_parent_id", "_dlt_list_idx", "_dlt_id")


def ensure_child_tables(
    pipeline: Pipeline,
    settings: Settings,
    root: str,
    children: Mapping[tuple[str, ...], Sequence[Column]],
) -> None:
    """Create declared child tables of ``root`` that no row has needed yet, so
    consumers can query a store or window with no rows for them, such as
    customer addresses or refund duties. dlt creates a nested table only when a
    row first needs it; a later load finds the table, with the same columns dlt
    would have created, and fills it."""
    snowflake = isinstance(settings.target.warehouse, Snowflake)
    types = _SNOWFLAKE_TYPES if snowflake else _DUCKDB_TYPES
    with pipeline.sql_client() as client:
        for path, columns in children.items():
            name = client.make_qualified_table_name(f"{root}__{'__'.join(path)}")
            declared = [
                f"{client.escape_column_name(c.name)} {types[c.data_type]}"
                for c in columns
            ]
            dlt_columns = [
                f"{client.escape_column_name(c)} "
                f"{types['bigint'] if c == '_dlt_list_idx' else types['text']}"
                for c in _DLT_CHILD_COLUMNS
            ]
            client.execute_sql(
                f"create table if not exists {name} "
                f"({', '.join([*declared, *dlt_columns])})"
            )
