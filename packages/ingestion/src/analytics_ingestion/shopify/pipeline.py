"""dlt plumbing shared by the Shopify sources.

Column declarations, their dlt hints, the write settings every raw table uses,
and the pipeline each source builds. Each source keeps its own pipeline name,
so state and load packages stay separate.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Literal

import dlt
from dlt.common.schema.typing import (
    TColumnSchema,
    TSchemaContract,
    TTableSchemaColumns,
)
from dlt.extract.resource import DltResource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.schema import DECIMAL_PRECISION, DECIMAL_SCALE
from analytics_ingestion.kit.windowed import Table
from analytics_ingestion.shopify.settings import Settings

ColumnType = Literal["text", "timestamp", "date", "bool", "bigint", "decimal"]
Row = dict[str, object]

SCHEMA_CONTRACT: TSchemaContract = {
    "tables": "evolve",
    "columns": "evolve",
    "data_type": "freeze",
}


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


# A table's nested tables: each one's path under it and its columns.
Children = Mapping[tuple[str, ...], Sequence[Column]]


def nested_tables(table: str, children: Children) -> dict[str, list[tuple[str, str]]]:
    """``children`` as a manifest ``Table`` declares them: each nested
    table's dlt name, such as ``products__variants``, and its columns."""
    return {
        "__".join((table, *path)): [(c.name, c.data_type) for c in columns]
        for path, columns in children.items()
    }


def pipeline(settings: Settings, name: str) -> Pipeline:
    """The ``name`` pipeline for the configured shop; its state lives in the
    destination, keyed by this pipeline name."""
    handle = settings.shop_handle.replace("-", "_")
    return settings.target.pipeline(
        f"shopify_{name}_dlt_{settings.environment}_{handle}",
        settings.dataset.lower(),
    )


def table_resource(
    table: Table,
    columns: Sequence[Column],
    rows: Iterator[object],
    nested: Children | None = None,
) -> DltResource:
    """``rows`` as ``table``, merged on its key if windowed, else replaced;
    with none, the table is still created."""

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
            for path, declared in (nested or {}).items()
        },
        schema_contract=SCHEMA_CONTRACT,
    )
