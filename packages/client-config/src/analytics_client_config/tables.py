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
class SqlTable:
    """How one table or view of a SQL connection loads
    (ADR 0058).

    With ``window_column``, a date or timestamp column, the table is
    windowed: a load reads the rows whose column falls in its window and
    merges them on ``primary_key``; unless ``prune_deletes`` is false, a
    listing of every key removes the rows deleted at the source. Without, it
    is a snapshot: every load reads it in full and replaces it, or, with
    ``keep_history``, adds it as one more read beside the earlier ones."""

    window_column: str | None = None
    primary_key: tuple[str, ...] = ()
    keep_history: bool = False
    prune_deletes: bool = True
    schedule: Refresh | None = None

    @property
    def windowed(self) -> bool:
        return self.window_column is not None


def _table_rules(reader: Reader, rules: Rules) -> Rules:
    """``rules`` for one table's own ``schedule``, which may time only the
    audits that table has: none for a snapshot, and no weekly one for a
    windowed table with ``prune_deletes`` off, whose keys nothing lists."""
    if not reader.has("window_column"):
        return replace(rules, audits=())
    if reader.has("prune_deletes") and reader.raw("prune_deletes") is False:
        return replace(rules, audits=tuple(a for a in rules.audits if a != "weekly"))
    return rules


def sql_table(reader: Reader, rules: Rules | None = None) -> SqlTable:
    """A table with no settings is a snapshot, which ``keep_history`` keeps
    every read of; a windowed one sets both ``window_column`` and
    ``primary_key``, and may turn ``prune_deletes`` off. With ``rules``, a
    table may also set its own ``schedule``."""
    allowed_keys = ("window_column", "primary_key", "prune_deletes", "keep_history")
    if rules is not None:
        allowed_keys = (*allowed_keys, "schedule")
    reader.only(*allowed_keys)
    table_schedule = (
        None if rules is None else _table_rules(reader, rules).schedule(reader)
    )
    if reader.has("keep_history"):
        reader.only("keep_history", *(("schedule",) if rules is not None else ()))
        return SqlTable(
            keep_history=reader.boolean("keep_history", False),
            schedule=table_schedule,
        )
    if not any(
        reader.has(key) for key in ("window_column", "primary_key", "prune_deletes")
    ):
        return SqlTable(schedule=table_schedule)
    window_column = reader.text("window_column", _COLUMN)
    value = reader.raw("primary_key")
    if not isinstance(value, list) or not value:
        raise reader.error("must be a nonempty list of column names", "primary_key")
    columns = cast(list[object], value)
    if not all(isinstance(c, str) and _COLUMN.fullmatch(c) for c in columns):
        raise reader.error(f"columns must match {_COLUMN.pattern}", "primary_key")
    return SqlTable(
        window_column,
        tuple(cast(list[str], columns)),
        prune_deletes=reader.boolean("prune_deletes", True),
        schedule=table_schedule,
    )
