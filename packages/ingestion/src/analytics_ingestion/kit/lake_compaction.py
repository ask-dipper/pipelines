"""Compact a DuckLake source's raw schemas without racing loads (ADR 0090).

Frequent merge and append loads leave many small Parquet files, delete files,
and inlined-data tables behind. ``compact`` flushes inlined data, rewrites
data files that carry deletes, and merges adjacent small files for each table
in the named schemas. On an already-compacted schema every call is a no-op that
creates no snapshot.
"""

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

import dlt
from dlt.common.destination import TDestinationReferenceArg

from analytics_ingestion.kit.runtime import IDENTIFIER, LAKE


class _SqlClient(Protocol):
    def execute_sql(
        self, sql: str, *args: object
    ) -> Sequence[Sequence[object]] | None: ...


@dataclass(frozen=True)
class Compacted:
    """Tables flushed, data-file rewrites performed, and merge operations run."""

    flushed: int
    rewritten: int
    merged: int


def _validated(schema: str) -> str:
    if not IDENTIFIER.fullmatch(schema):
        raise ValueError(f"invalid schema name: {schema!r}")
    return schema


def _count(rows: Sequence[Sequence[object]] | None) -> int:
    return len(rows) if rows is not None else 0


def _compact_schema(client: _SqlClient, schema: str) -> Compacted:
    rows = client.execute_sql(
        "SELECT table_name FROM duckdb_tables() "
        "WHERE database_name = %s AND schema_name = %s ORDER BY table_name",
        LAKE,
        schema,
    )
    tables = [row[0] for row in rows or [] if isinstance(row[0], str)]
    if not tables:
        return Compacted(flushed=0, rewritten=0, merged=0)
    flushed = _count(
        client.execute_sql(
            f"CALL ducklake_flush_inlined_data('{LAKE}', schema_name => %s)",
            schema,
        )
    )
    rewritten = 0
    merged = 0
    for table in tables:
        rewritten += _count(
            client.execute_sql(
                f"CALL ducklake_rewrite_data_files('{LAKE}', %s, schema => %s, "
                "delete_threshold => 0.0)",
                table,
                schema,
            )
        )
        merged += _count(
            client.execute_sql(
                f"CALL ducklake_merge_adjacent_files('{LAKE}', %s, schema => %s)",
                table,
                schema,
            )
        )
    return Compacted(flushed=flushed, rewritten=rewritten, merged=merged)


def compact(destination: TDestinationReferenceArg, schemas: Sequence[str]) -> Compacted:
    """Flush inlined data, rewrite files with deletes, and merge adjacent
    Parquet files for every existing table in ``schemas``."""
    flushed = 0
    rewritten = 0
    merged = 0
    client = dlt.dataset(destination, "pipelines").sql_client
    with client:
        for raw_schema in schemas:
            done = _compact_schema(client, _validated(raw_schema))
            flushed += done.flushed
            rewritten += done.rewritten
            merged += done.merged
    return Compacted(flushed=flushed, rewritten=rewritten, merged=merged)
