"""Compact a DuckLake source's raw schemas without racing loads (ADR 0090).

Frequent merge and append loads leave many small Parquet files, delete files,
and inlined-data tables behind. ``compact`` flushes inlined data, rewrites
data files that carry deletes, and merges adjacent small files for each table
in the named schemas. On an already-compacted schema every call is a no-op that
creates no snapshot.
"""

import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Protocol

import dlt
from dlt.common.destination import TDestinationReferenceArg

from analytics_ingestion.kit.runtime import IDENTIFIER, LAKE

# Match DUCKLAKE_RETRIES's retry budget in Python around per-table flushes.
# DuckLake 1.0 (DuckDB 1.5.6) deletes flushed rows from Postgres's
# ducklake_inlined_delete_<id> before its commit batch; if a concurrent writer
# takes the next snapshot and DuckLake retries internally, Postgres rolls back
# that DELETE while DuckLake re-commits the new Parquet delete file, leaving
# duplicate delete positions that corrupt subsequent reads. Running each
# table's flush with ducklake_max_retry_count = 0 turns a snapshot race into a
# full rollback that Python safely retries from scratch.
FLUSH_MAX_ATTEMPTS = 100
FLUSH_INITIAL_WAIT_SECONDS = 0.1
FLUSH_BACKOFF = 1.05
FLUSH_MAX_WAIT_SECONDS = 12.5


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


def _is_commit_retry_exhausted(exc: BaseException) -> bool:
    seen: set[int] = set()
    cur: BaseException | None = exc
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        text = str(cur)
        if "Exceeded the maximum retry count of 0" in text or (
            "ducklake_max_retry_count" in text
            and "Failed to commit DuckLake transaction" in text
        ):
            return True
        cur = cur.__cause__ or cur.__context__
    return False


def _current_retry_count(client: _SqlClient) -> int:
    rows = client.execute_sql("SELECT current_setting('ducklake_max_retry_count')")
    if not rows or not rows[0]:
        raise RuntimeError("ducklake_max_retry_count setting returned no value")
    return int(str(rows[0][0]))


def flush_inlined_table(
    client: _SqlClient,
    schema: str,
    table: str,
    *,
    sleep: Callable[[float], None] = time.sleep,
) -> int:
    """Flush one table's inlined data and deletes without DuckLake's internal
    commit retry, retrying snapshot races from Python instead."""
    prior = _current_retry_count(client)
    client.execute_sql("SET ducklake_max_retry_count = 0")
    try:
        for attempt in range(FLUSH_MAX_ATTEMPTS):
            try:
                return _count(
                    client.execute_sql(
                        f"CALL ducklake_flush_inlined_data('{LAKE}', "
                        "schema_name => %s, table_name => %s)",
                        schema,
                        table,
                    )
                )
            except Exception as exc:
                if (
                    not _is_commit_retry_exhausted(exc)
                    or attempt == FLUSH_MAX_ATTEMPTS - 1
                ):
                    raise
                delay = min(
                    FLUSH_MAX_WAIT_SECONDS,
                    FLUSH_INITIAL_WAIT_SECONDS * (FLUSH_BACKOFF**attempt),
                )
                sleep(delay)
    finally:
        client.execute_sql(f"SET ducklake_max_retry_count = {prior}")
    raise AssertionError("unreachable")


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
    flushed = 0
    rewritten = 0
    merged = 0
    for table in tables:
        flushed += flush_inlined_table(client, schema, table)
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
