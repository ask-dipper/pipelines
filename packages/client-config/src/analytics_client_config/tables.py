"""The tables a source's settings name: the tables of a BigQuery or Snowflake
connection and Google Sheets tabs, and how client.yaml's reader parses each."""

import re
from dataclasses import dataclass
from typing import cast

from analytics_client_config.lanes import Lane
from analytics_client_config.reader import Reader
from analytics_client_config.schedules import Refresh, allowed_audit_slots, refresh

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
    schedule: Refresh | None = None

    @property
    def windowed(self) -> bool:
        return self.window_column is not None


def sql_table(
    reader: Reader, lane: Lane | None = None, *, weekly_audit: bool = False
) -> SqlTable:
    """A table with no settings is a snapshot, which ``keep_history`` keeps
    every read of; a windowed one sets both ``window_column`` and
    ``primary_key``, and may turn ``prune_deletes`` off. With ``lane``, a
    table may also set its own ``schedule``."""
    allowed_keys = ("window_column", "primary_key", "prune_deletes", "keep_history")
    if lane is not None:
        allowed_keys = (*allowed_keys, "schedule")
    reader.only(*allowed_keys)
    audits = (
        allowed_audit_slots(lane, windowed=True, weekly_audit=weekly_audit)
        if lane is not None
        else ()
    )
    table_schedule = refresh(reader, lane, audits=audits) if lane is not None else None
    if reader.has("keep_history"):
        reader.only("keep_history", *(("schedule",) if lane is not None else ()))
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


@dataclass(frozen=True)
class SheetTab:
    """One spreadsheet tab to load into ``table``, named by ``tab_id``, the
    number after ``gid=`` in its URL, which a rename leaves as it was. Each
    load replaces the table, or with ``daily_snapshots`` keeps one copy of
    the tab per day. ``schedule`` overrides the connection's schedule when set."""

    table: str
    spreadsheet_id: str
    tab_id: int
    daily_snapshots: bool = False
    schedule: Refresh | None = None


def sheet_tab(tab: Reader, lane: Lane = "sub_hourly") -> SheetTab:
    """The tab client.yaml lists under its table's name, as BigQuery and
    Snowflake list a table: ``tables.<table>``."""
    if tab.has("tab"):
        raise tab.error(
            "is no longer a setting; name the tab by tab_id, the number after "
            "gid= in its URL",
            "tab",
        )
    tab.only("spreadsheet_id", "tab_id", "daily_snapshots", "schedule")
    return SheetTab(
        table=tab.path.rpartition(".")[2],
        spreadsheet_id=tab.text("spreadsheet_id", _SPREADSHEET),
        # No default: -1 is refused, so a tab without its ID is too.
        tab_id=tab.integer("tab_id", -1, 0),
        daily_snapshots=tab.boolean("daily_snapshots", False),
        schedule=refresh(tab, lane),
    )
