"""dlt plumbing shared by the Shopify sources.

Column declarations, their dlt hints, the write settings every raw table uses,
and the pipeline each source builds. Each source keeps its own pipeline name,
so state and load packages stay separate.
"""

from __future__ import annotations

from collections.abc import Generator, Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import dataclass, field
from typing import Literal

import dlt
from dlt.common.destination.exceptions import DestinationUndefinedEntity
from dlt.common.schema.typing import (
    TColumnSchema,
    TSchemaContract,
    TTableSchemaColumns,
    TWriteDispositionConfig,
)
from dlt.extract.resource import DltResource
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.schema import DECIMAL_PRECISION, DECIMAL_SCALE
from analytics_ingestion.kit.tables import ensure_nested_tables
from analytics_ingestion.kit.windowed import Table
from analytics_ingestion.shopify.errors import ShopifyIngestionError
from analytics_ingestion.shopify.settings import Settings

ColumnType = Literal["text", "timestamp", "date", "bool", "bigint", "decimal"]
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


# A table's declared children: each nested path to its columns.
Children = Mapping[tuple[str, ...], Sequence[Column]]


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


def nested_columns(root: str, children: Children) -> dict[str, list[tuple[str, str]]]:
    """Each child of ``root`` by the table name dlt gives it, such as
    ``products__variants``, with its ``(column, dlt type)`` pairs."""
    return {
        "__".join((root, *path)): [(c.name, c.data_type) for c in columns]
        for path, columns in children.items()
    }


def ensure_child_tables(pipeline: Pipeline, root: str, children: Children) -> None:
    """Create declared child tables of ``root`` that no row has needed yet, so
    consumers can query a store or window with no rows for them, such as
    customer addresses or refund duties. dlt creates a nested table only when a
    row first needs it; a later load finds the table, with the same columns dlt
    would have created, and fills it."""
    ensure_nested_tables(pipeline, nested_columns(root, children))


def table_resource(
    table: Table,
    columns: Sequence[Column],
    rows: Iterator[object],
    children: Children | None = None,
) -> DltResource:
    """``rows`` as a ``kit.windowed`` table: merged on its key if windowed,
    else replaced in full. With no rows the table is still created."""

    def created() -> Iterator[object]:
        yield from rows
        yield dlt.mark.materialize_table_schema()

    return dlt.resource(
        created(),
        name=table.name,
        write_disposition="merge" if table.windowed else "replace",
        primary_key=list(table.primary_key),
        columns=column_hints(columns),
        nested_hints={
            path: {"columns": column_hints(declared)}
            for path, declared in (children or {}).items()
        },
        schema_contract=SCHEMA_CONTRACT,
    )


def select_rows(
    pipeline: Pipeline, tables: Mapping[str, str], sql: str, *args: object
) -> list[Sequence[object]]:
    """Rows of ``sql``, whose ``{name}`` placeholders stand for the qualified
    names of ``tables``; a table not yet created reads as empty."""
    with pipeline.sql_client() as client:
        names = {key: client.make_qualified_table_name(t) for key, t in tables.items()}
        try:
            result: Sequence[Sequence[object]] | None = client.execute_sql(
                sql.format(**names), *args
            )
        except DestinationUndefinedEntity:
            return []
    return list(result or [])


def append_resource(
    name: str, rows: Sequence[Row], columns: Sequence[Column]
) -> DltResource:
    """An append-only table of ``rows``; with none, dlt still creates the
    table, so a reader finds it empty rather than missing."""
    return dlt.resource(
        list(rows) or [dlt.mark.materialize_table_schema()],
        name=name,
        write_disposition="append",
        columns=column_hints(columns),
        schema_contract=SCHEMA_CONTRACT,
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
