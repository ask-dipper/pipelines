"""Look at what a raw dataset holds, without loading anything (ADR 0055).

``look`` asks the warehouse which tables a dataset has and each one's columns
and types, as the warehouse stores them. Named one table, it also reads up to
``SAMPLE_ROWS`` of its rows. It changes nothing and keeps no state.

Sample rows are raw source rows and may hold personal data; the tool that
asked decides who sees them.
"""

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import cast

import dlt
from dlt.common.destination import TDestinationReferenceArg
from dlt.destinations.exceptions import DatabaseException
from dlt.destinations.impl.duckdb.configuration import DuckDbCredentials

from analytics_ingestion.kit.runtime import target

MAX_TABLES = 300
SAMPLE_ROWS = 5
MAX_TEXT = 200
NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
# dlt's own bookkeeping tables, which hold no source data.
INTERNAL = "_dlt"


@dataclass(frozen=True)
class Table:
    """One table of the dataset. ``sample`` is empty unless it was asked for."""

    name: str
    columns: Mapping[str, str]
    sample: Sequence[Mapping[str, object]]


@dataclass(frozen=True)
class Report:
    dataset: str
    tables: Sequence[Table]


class LookFailed(Exception):
    """The dataset or table can't be read; the message names no credential."""


def _value(value: object) -> object:
    if value is None or isinstance(value, (int, float, bool)):
        return value
    text = str(value)
    return text if len(text) <= MAX_TEXT else f"{text[:MAX_TEXT]}…"


def _columns(rows: Sequence[Sequence[object]]) -> dict[str, dict[str, str]]:
    tables: dict[str, dict[str, str]] = {}
    for table, column, kind in rows:
        name = str(table)
        if name.lower().startswith(INTERNAL):
            continue
        tables.setdefault(name, {})[str(column)] = str(kind).lower()
    return tables


def _named(tables: Mapping[str, object], dataset: str, table: str) -> str:
    for name in tables:
        if name.lower() == table.lower():
            return name
    raise LookFailed(
        f"{dataset} has no table named {table}. It has {', '.join(sorted(tables))}."
    )


def look(
    destination: TDestinationReferenceArg, dataset: str, table: str | None = None
) -> Report:
    """The tables of ``dataset`` at ``destination``, or only ``table`` with a
    sample of its rows. Raises ``LookFailed`` for a dataset with no tables or a
    table it doesn't have."""
    if not NAME.fullmatch(dataset):
        raise LookFailed("A dataset's name is letters, digits and underscores.")
    client = dlt.dataset(destination, dataset).sql_client
    try:
        with client:
            listed = client.execute_sql(
                "select table_name, column_name, data_type "
                "from information_schema.columns "
                f"where lower(table_schema) = '{dataset.lower()}' "
                "order by table_name, ordinal_position"
            )
            tables = _columns(listed or [])
            if not tables:
                raise LookFailed(
                    f"The warehouse has no tables in {dataset}. Its load may not "
                    "have run yet."
                )
            if table is None:
                names = sorted(tables)[:MAX_TABLES]
                return Report(dataset, [Table(n, tables[n], []) for n in names])
            name = _named(tables, dataset, table)
            qualified = client.make_qualified_table_name(name)
            with client.execute_query(
                f"select * from {qualified} limit {SAMPLE_ROWS}"
            ) as cursor:
                described = cast(Sequence[Sequence[object]], cursor.description)
                heading = [str(column[0]) for column in described]
                rows: list[tuple[object, ...]] = cursor.fetchall()
    except DatabaseException as error:
        raise LookFailed(f"The warehouse refused: {_value(error)}") from None
    sample = [
        {column: _value(cell) for column, cell in zip(heading, row, strict=True)}
        for row in rows
    ]
    return Report(dataset, [Table(name, tables[name], sample)])


def look_at(env: Mapping[str, str], dataset: str, table: str | None = None) -> Report:
    """``look`` at the client's warehouse. On the local target, where each
    source loads a DuckDB file of its own, look in the file of the source
    that loads ``dataset``, opened read-only (ADR 0055)."""
    if not NAME.fullmatch(dataset):
        raise LookFailed("A dataset's name is letters, digits and underscores.")
    where = target(env, "raw_look")
    if where.warehouse is not None:
        return look(where.destination(), dataset, table)
    # A source, connection or pipe loads raw_<target> into <target>.duckdb.
    local = target(env, dataset.lower().removeprefix("raw_"))
    if not local.duckdb_path.is_file():
        raise LookFailed(f"No load has written {dataset} here yet.")
    credentials = DuckDbCredentials(str(local.duckdb_path), read_only=True)
    return look(dlt.destinations.duckdb(credentials), dataset, table)
