"""The tables a source's settings name: BigQuery tables and Google Sheets tabs,
and how client.yaml's reader parses each."""

import re
from dataclasses import dataclass
from typing import Literal, cast

from analytics_client_config.reader import Reader

_NAME = re.compile(r"[a-z][a-z0-9_]*")
_COLUMN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_SPREADSHEET = re.compile(r"[A-Za-z0-9_-]+")


def captures_table(table: str) -> str:
    """The evidence table a ``snapshot`` capture of ``table`` appends to."""
    return f"{table}_captures"


BigQueryMode = Literal["snapshot", "scd2", "change_timestamp"]
BIGQUERY_MODES: tuple[BigQueryMode, ...] = ("snapshot", "scd2", "change_timestamp")


@dataclass(frozen=True)
class BigQueryTable:
    """How one BigQuery table or view loads.

    ``snapshot`` keeps every complete read; ``scd2`` keeps row history from
    complete reads; ``change_timestamp`` reads rows past ``cursor`` and merges
    them on ``primary_key``."""

    mode: BigQueryMode
    primary_key: tuple[str, ...] = ()
    cursor: str | None = None


def bigquery_table(reader: Reader) -> BigQueryTable:
    mode = reader.text("mode")
    if mode not in BIGQUERY_MODES:
        raise reader.error(f"must be one of {', '.join(BIGQUERY_MODES)}", "mode")
    if mode != "change_timestamp":
        reader.only("mode")
        return BigQueryTable(mode)
    reader.only("mode", "primary_key", "cursor")
    value = reader.raw("primary_key")
    if not isinstance(value, list) or not value:
        raise reader.error("must be a nonempty list of column names", "primary_key")
    columns = cast(list[object], value)
    if not all(isinstance(c, str) and _COLUMN.fullmatch(c) for c in columns):
        raise reader.error(f"columns must match {_COLUMN.pattern}", "primary_key")
    return BigQueryTable(
        mode, tuple(cast(list[str], columns)), reader.text("cursor", _COLUMN)
    )


@dataclass(frozen=True)
class SheetTab:
    """One spreadsheet tab to load into ``table``, named by its title as it
    shows on the tab."""

    table: str
    spreadsheet_id: str
    tab: str


def _sheet_tab(tab: Reader) -> SheetTab:
    tab.only("table", "spreadsheet_id", "tab")
    return SheetTab(
        table=tab.text("table", _NAME),
        spreadsheet_id=tab.text("spreadsheet_id", _SPREADSHEET),
        tab=tab.text("tab"),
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
