"""The tables a source's settings name: the tables of a BigQuery or Snowflake
connection and Google Sheets tabs, and how client.yaml's reader parses each."""

import re
from dataclasses import dataclass
from typing import cast

from analytics_client_config.reader import Reader

_NAME = re.compile(r"[a-z][a-z0-9_]*")
_COLUMN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_SPREADSHEET = re.compile(r"[A-Za-z0-9_-]+")


def captures_table(table: str) -> str:
    """The evidence table a ``snapshot`` capture of ``table`` appends to."""
    return f"{table}_captures"


@dataclass(frozen=True)
class SqlTable:
    """How one table or view of a BigQuery or Snowflake connection loads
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

    @property
    def windowed(self) -> bool:
        return self.window_column is not None


def sql_table(reader: Reader) -> SqlTable:
    """A table with no settings is a snapshot, which ``keep_history`` keeps
    every read of; a windowed one sets both ``window_column`` and
    ``primary_key``, and may turn ``prune_deletes`` off."""
    reader.only("window_column", "primary_key", "prune_deletes", "keep_history")
    if reader.has("keep_history"):
        reader.only("keep_history")
        return SqlTable(keep_history=reader.boolean("keep_history", False))
    if not reader.values:
        return SqlTable()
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
    )


@dataclass(frozen=True)
class SheetTab:
    """One spreadsheet tab to load into ``table``, named by ``tab_id``, the
    number after ``gid=`` in its URL, which a rename leaves as it was. Each
    load replaces the table, or with ``daily_snapshots`` keeps one copy of
    the tab per day."""

    table: str
    spreadsheet_id: str
    tab_id: int
    daily_snapshots: bool = False


def _sheet_tab(tab: Reader) -> SheetTab:
    if tab.has("tab"):
        raise tab.error(
            "is no longer a setting; name the tab by tab_id, the number after "
            "gid= in its URL",
            "tab",
        )
    tab.only("table", "spreadsheet_id", "tab_id", "daily_snapshots")
    return SheetTab(
        table=tab.text("table", _NAME),
        spreadsheet_id=tab.text("spreadsheet_id", _SPREADSHEET),
        # No default: -1 is refused, so a tab without its ID is too.
        tab_id=tab.integer("tab_id", -1, 0),
        daily_snapshots=tab.boolean("daily_snapshots", False),
    )


def sheet_tabs(source: Reader) -> tuple[SheetTab, ...]:
    """``sources.google_sheets.sheets``: each tab into a different table."""
    value = source.raw("sheets")
    if not isinstance(value, list) or not value:
        raise source.error("must be a nonempty list of tabs", "sheets")
    tabs: list[SheetTab] = []
    for index, item in enumerate(cast(list[object], value)):
        path = f"{source.path}.sheets[{index}]"
        tabs.append(_sheet_tab(Reader(source.origin, path, item, source.accepted)))
    tables = [tab.table for tab in tabs]
    if len(set(tables)) != len(tables):
        raise source.error("must name a different table for each tab", "sheets")
    return tuple(tabs)
