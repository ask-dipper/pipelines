"""The tables a source's settings name: BigQuery tables and Google Sheets tabs,
and how client.yaml's reader parses each."""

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
class BigQueryTable:
    """How one BigQuery table or view loads (ADR 0058).

    With ``window_column``, a DATE, DATETIME or TIMESTAMP column, the table is
    windowed: a load reads the rows whose column falls in its window and
    merges them on ``primary_key``. Without, it is a snapshot: every load
    reads it in full and replaces it, or, with ``keep_history``, adds it as
    one more read beside the earlier ones."""

    window_column: str | None = None
    primary_key: tuple[str, ...] = ()
    keep_history: bool = False

    @property
    def windowed(self) -> bool:
        return self.window_column is not None


def bigquery_table(reader: Reader) -> BigQueryTable:
    """A table with no settings is a snapshot, which ``keep_history`` keeps
    every read of; a windowed one sets both ``window_column`` and
    ``primary_key``."""
    reader.only("window_column", "primary_key", "keep_history")
    if reader.has("keep_history"):
        reader.only("keep_history")
        return BigQueryTable(keep_history=reader.boolean("keep_history", False))
    if not reader.values:
        return BigQueryTable()
    window_column = reader.text("window_column", _COLUMN)
    value = reader.raw("primary_key")
    if not isinstance(value, list) or not value:
        raise reader.error("must be a nonempty list of column names", "primary_key")
    columns = cast(list[object], value)
    if not all(isinstance(c, str) and _COLUMN.fullmatch(c) for c in columns):
        raise reader.error(f"columns must match {_COLUMN.pattern}", "primary_key")
    return BigQueryTable(window_column, tuple(cast(list[str], columns)))


@dataclass(frozen=True)
class SheetTab:
    """One spreadsheet tab to capture, named by its stable numeric
    ``sheet_id`` (not its title). ``columns`` pairs each exact source header,
    spelling and trailing spaces included, with the column it loads as, in
    the order client.yaml lists them. ``text_columns`` must hold source text,
    never a number coerced to text."""

    table: str
    spreadsheet_id: str
    sheet_id: int
    columns: tuple[tuple[str, str], ...]
    text_columns: frozenset[str] = frozenset()


def _sheet_columns(tab: Reader) -> tuple[tuple[str, str], ...]:
    columns = tab.child("columns")
    if not columns.values:
        raise tab.error("must map source headers to column names", "columns")
    pairs: list[tuple[str, str]] = []
    for key, name in columns.values.items():
        header = cast(str, key)
        if not header:
            raise columns.error("source headers must be nonempty text")
        if not isinstance(name, str) or not _NAME.fullmatch(name):
            raise columns.error(f"must match {_NAME.pattern}", header)
        pairs.append((header, name))
    names = [name for _, name in pairs]
    if len(set(names)) != len(names):
        raise tab.error("must load each source header as a different column", "columns")
    return tuple(pairs)


def _sheet_tab(tab: Reader) -> SheetTab:
    tab.only("table", "spreadsheet_id", "sheet_id", "columns", "text_columns")
    columns = _sheet_columns(tab)
    names = [name for _, name in columns]
    text: object = tab.raw("text_columns") or []
    if not isinstance(text, list) or not all(
        isinstance(name, str) and name in names for name in cast(list[object], text)
    ):
        raise tab.error("must list columns the tab loads", "text_columns")
    return SheetTab(
        table=tab.text("table", _NAME),
        spreadsheet_id=tab.text("spreadsheet_id", _SPREADSHEET),
        sheet_id=tab.integer("sheet_id", -1, minimum=0),
        columns=columns,
        text_columns=frozenset(cast(list[str], text)),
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
