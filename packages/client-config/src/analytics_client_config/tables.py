"""The tables a SQL connection's settings name, and how client.yaml's reader
parses each."""

import re
from dataclasses import dataclass, replace
from typing import cast

from analytics_client_config.reader import Reader
from analytics_client_config.schedules import Refresh, Rules

_COLUMN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")


def captures_table(table: str) -> str:
    """The evidence table a ``snapshot`` capture of ``table`` appends to."""
    return f"{table}_captures"


@dataclass(frozen=True)
class SqlSnapshot:
    """Read every row, replacing the last read or keeping each read."""

    keep_history: bool = False
    schedule: Refresh | None = None


@dataclass(frozen=True)
class SqlWindowedTable:
    """Merge a window on its key, optionally pruning deleted rows by key."""

    window_column: str
    primary_key: tuple[str, ...]
    prune_deletes: bool = True
    schedule: Refresh | None = None

    def __post_init__(self) -> None:
        if not self.primary_key:
            raise ValueError("A windowed SQL table needs a nonempty primary_key")


type SqlTable = SqlSnapshot | SqlWindowedTable


def _table_rules(table: SqlTable, rules: Rules) -> Rules:
    """Only a windowed table has audits. Its weekly audit lists current keys."""
    if isinstance(table, SqlSnapshot):
        return replace(rules, audits=())
    if not table.prune_deletes:
        return replace(rules, audits=tuple(a for a in rules.audits if a != "weekly"))
    return rules


def sql_table(reader: Reader, rules: Rules | None = None) -> SqlTable:
    """Parse the load settings before deciding which audits can be timed."""
    schedule = ("schedule",) if rules is not None else ()
    window = ("window_column", "primary_key", "prune_deletes")
    reader.only(*window, "keep_history", *schedule)
    if reader.has("keep_history") or not any(reader.has(key) for key in window):
        reader.only("keep_history", *schedule)
        table: SqlTable = SqlSnapshot(
            keep_history=reader.boolean("keep_history", False)
        )
    else:
        table = _windowed_table(reader)
    if rules is None or not reader.has("schedule"):
        return table
    return replace(table, schedule=_table_rules(table, rules).schedule(reader))


def _windowed_table(reader: Reader) -> SqlWindowedTable:
    window_column = reader.text("window_column", _COLUMN)
    value = reader.raw("primary_key")
    if not isinstance(value, list) or not value:
        raise reader.error("must be a nonempty list of column names", "primary_key")
    columns = cast(list[object], value)
    if not all(isinstance(c, str) and _COLUMN.fullmatch(c) for c in columns):
        raise reader.error(f"columns must match {_COLUMN.pattern}", "primary_key")
    return SqlWindowedTable(
        window_column,
        tuple(cast(list[str], columns)),
        prune_deletes=reader.boolean("prune_deletes", True),
    )
