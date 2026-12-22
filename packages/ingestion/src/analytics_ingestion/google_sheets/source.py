"""Google Sheets tabs, each read in full (ADR 0058, ADR 0068).

``snapshot(name, tabs, time_zone)`` is the source's public interface for one
client.yaml connection, ``google_sheets.<name>`` (ADR 0067): one snapshot
table per tab it is given, loaded into ``raw_google_sheets_<name>``, and
``kit.windowed.load``. A sheet has no time to filter by, so every load reads
each tab in full. Which tabs to load is the caller's argument; the source
imports no orchestrator.

A tab is named by its ID, the number after ``gid=`` in its URL, which a
rename leaves as it was. ``read`` is one dlt resource per tab. When a load
reads a tab, it asks the tab's spreadsheet for its tabs (``tabs_of``), once
per spreadsheet a load reads, and then the Sheets ``values`` endpoint by the
tab's title as it is now. A tab that is gone fails the loads that read it
and no other tab. The tab's configured header row
names its columns, in dlt's snake_case; every cell loads as the text the
sheet displays, so a column's type never changes with what someone types in
it. Columns without a header and rows without a value are left out.

A load replaces a tab's table. A tab with ``daily_snapshots`` instead keeps
one copy per day: its rows are stamped with ``_snapshot_date``, the day the
read starts in ``time_zone``, and merged on it, so a later read of the same
day replaces only that day's copy.

``google_sheets_<name>.json`` holds ``service_account``, a key for a service account
the spreadsheets are shared with, used only with the read-only Sheets scope.
"""

from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from functools import cache, partial
from typing import cast
from urllib.parse import quote
from zoneinfo import ZoneInfo

import dlt
from analytics_client_config.sources.google_sheets import SheetTab
from dlt.common.normalizers.naming.snake_case import NamingConvention
from dlt.common.schema.typing import TColumnSchema
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.sources.helpers.rest_client.auth import BearerTokenAuth
from dlt.sources.helpers.rest_client.client import RESTClient
from google.auth.transport.requests import Request

from analytics_ingestion.google_sheets.source_declaration import (
    SETTINGS as GOOGLE_SHEETS,
)
from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.google import service_account_credentials
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.settings_file import SettingsFile, json_value
from analytics_ingestion.kit.windowed import Table, WindowedSource

SOURCE = "google_sheets"
API = "https://sheets.googleapis.com/v4/spreadsheets/"
READONLY_SCOPE = "https://www.googleapis.com/auth/spreadsheets.readonly"
NAMING = NamingConvention()
SNAPSHOT_DATE = "_snapshot_date"
# What Google answers for a spreadsheet it can't show this service account.
REFUSED = (403, 404)


@dataclass(frozen=True)
class Tab:
    """One tab of a spreadsheet as it is now: its ID and its title."""

    tab_id: int
    title: str


def snapshot(name: str, tabs: Sequence[SheetTab], time_zone: str) -> WindowedSource:
    """Connection ``name``'s tabs behind the ``kit.windowed`` interface, one
    table each. ``time_zone`` is the one a daily snapshot's day is taken in."""
    tables = tuple(Table(tab.table, (), None, _about(tab)) for tab in tabs)
    settings = GOOGLE_SHEETS.connection(name)
    zone = ZoneInfo(time_zone)

    def window(env: Mapping[str, str], _start: datetime, _end: datetime) -> DltSource:
        return read(env, settings, tabs, windowed.capture_day(zone))

    return WindowedSource(f"{SOURCE}.{name}", tables, window)


def _about(tab: SheetTab) -> str:
    named = f"Tab {tab.tab_id} of spreadsheet {tab.spreadsheet_id}"
    if tab.daily_snapshots:
        return f"{named}: one copy per day, which {SNAPSHOT_DATE} names."
    return f"{named}, as last read."


def access_token(env: Mapping[str, str], file: SettingsFile) -> str:
    """A read-only Sheets token for the settings file's service account."""
    info = json_value(file.read(env), "service_account")
    credentials = service_account_credentials(
        info, READONLY_SCOPE, f"{file.name}.json service_account"
    )
    credentials.refresh(Request())  # pyright: ignore[reportUnknownMemberType]  # google-auth credential methods are untyped.
    token = cast(object, credentials.token)
    if not isinstance(token, str):
        raise ValueError(f"{file.name}.json service_account: Google returned no token")
    return token


def tabs_of(token: str, spreadsheet_id: str) -> tuple[Tab, ...]:
    """Every tab the spreadsheet has now. Fails, naming the spreadsheet, when
    Google can't show it to the service account."""
    client = RESTClient(base_url=API, auth=BearerTokenAuth(token))
    response = client.get(
        quote(spreadsheet_id, safe=""),
        params={"fields": "sheets.properties(sheetId,title)"},
    )
    if response.status_code in REFUSED:
        raise ValueError(
            f"Google Sheets can't read spreadsheet {spreadsheet_id}: share it "
            "with the service account as a Viewer, and check its ID."
        )
    response.raise_for_status()
    found = json_object(cast(object, response.json()))
    if found is None:
        raise ValueError("Google Sheets answered something other than an object")
    sheets = found.get("sheets", [])
    if not isinstance(sheets, list):
        raise ValueError("Google Sheets listed tabs as something other than a list")
    return tuple(_tab(sheet) for sheet in cast(list[object], sheets))


def _tab(sheet: object) -> Tab:
    properties = json_object((json_object(sheet) or {}).get("properties")) or {}
    tab_id, title = properties.get("sheetId", 0), properties.get("title")
    if type(tab_id) is not int or not isinstance(title, str):
        raise ValueError("Google Sheets listed a tab without an ID or a title")
    return Tab(tab_id, title)


def read(
    env: Mapping[str, str], file: SettingsFile, tabs: Sequence[SheetTab], day: date
) -> DltSource:
    """Every tab, each as one table that a load replaces, or for a tab with
    daily snapshots adds ``day``'s copy to. A tab looks its title up only
    when a load reads it, so a load lists only its own tabs' spreadsheets,
    each once, and a tab that is gone fails only the loads that read it."""
    token = access_token(env, file)
    client = RESTClient(base_url=API, auth=BearerTokenAuth(token))
    listed = cache(partial(tabs_of, token))

    def values(tab: SheetTab) -> object:
        response = client.get(
            path(tab, title(tab, listed(tab.spreadsheet_id))),
            params={"valueRenderOption": "FORMATTED_VALUE"},
        )
        response.raise_for_status()
        return cast(object, response.json())

    return google_sheets([resource(tab, values, day) for tab in tabs])


def title(tab: SheetTab, listed: Sequence[Tab]) -> str:
    """``tab``'s title now, among the ``listed`` tabs of its spreadsheet."""
    for found in listed:
        if found.tab_id == tab.tab_id:
            return found.title
    raise ValueError(
        f"Spreadsheet {tab.spreadsheet_id} has no tab with ID {tab.tab_id}, "
        f"which loads {tab.table}. It may have been deleted."
    )


def path(tab: SheetTab, title: str) -> str:
    """The ``values`` path of the tab now titled ``title``. A1 notation
    quotes a title and doubles its quotes; the path is encoded whole, so no
    title can reach the URL."""
    quoted = "'" + title.replace("'", "''") + "'"
    if tab.column_range:
        quoted += f"!{tab.column_range}"
    return f"{quote(tab.spreadsheet_id, safe='')}/values/{quote(quoted, safe='')}"


def resource(
    tab: SheetTab, values: Callable[[SheetTab], object], day: date
) -> DltResource:
    """``tab``'s rows as one resource, which asks ``values`` for the tab's
    cells, as a whole ``values`` answer, only when it is read."""
    stamp = day if tab.daily_snapshots else None

    def rows() -> Iterator[object]:
        names, data = _table(values(tab), tab)
        emitted = False
        for record in records(names, data):
            emitted = True
            yield record if stamp is None else {**record, SNAPSHOT_DATE: stamp}
        if names and not emitted:
            columns: list[TColumnSchema] = [
                {"name": name, "data_type": "text"} for name in names.values()
            ]
            _ = dlt.current.resource().apply_hints(columns=columns)
            yield dlt.mark.materialize_table_schema()

    if stamp is None:
        return dlt.resource(rows, name=tab.table, write_disposition="replace")
    # dlt deletes the rows of an earlier read of the same day and keeps
    # every other day.
    return dlt.resource(
        rows,
        name=tab.table,
        write_disposition={"disposition": "merge", "strategy": "delete-insert"},
        merge_key=SNAPSHOT_DATE,
        columns={
            SNAPSHOT_DATE: {
                "data_type": "date",
                "nullable": False,
                "description": "The day this copy of the tab was read.",
            }
        },
    )


@dlt.source(name=SOURCE, max_table_nesting=0)
def google_sheets(resources: Sequence[DltResource]) -> Iterator[DltResource]:
    # Text shaped like a time stays text, like every other cell.
    dlt.current.source_schema().remove_type_detection("iso_timestamp")
    yield from resources


def _table(answer: object, tab: SheetTab) -> tuple[dict[int, str], list[list[str]]]:
    """Apply exclusions and aliases to original headers before normalization."""
    found = json_object(answer)
    if found is None:
        raise ValueError("Google Sheets answered something other than an object")
    rows = cells(found.get("values", []))
    header = rows[tab.header_row - 1] if len(rows) >= tab.header_row else []
    if set(tab.exclude_columns).difference(header):
        raise ValueError("Google Sheets tab is missing an excluded header")
    names = {
        index: NAMING.normalize_identifier(tab.header_aliases.get(cell, cell))
        for index, cell in enumerate(header)
        if cell.strip() and cell not in tab.exclude_columns
    }
    taken = list(names.values())
    repeated = sorted({name for name in taken if taken.count(name) > 1})
    if repeated:
        raise ValueError(f"Google Sheets tab repeats the column {', '.join(repeated)}")
    if tab.daily_snapshots and SNAPSHOT_DATE in taken:
        raise ValueError(
            f"Google Sheets tab names a column {SNAPSHOT_DATE}, which a tab "
            "with daily snapshots keeps for the day of each copy"
        )
    start = tab.data_start_row or tab.header_row + 1
    return names, rows[start - 1 :]


def records(
    names: Mapping[int, str], rows: list[list[str]]
) -> Iterator[dict[str, str | date]]:
    for row in rows:
        record: dict[str, str | date] = {
            name: row[index]
            for index, name in names.items()
            if index < len(row) and row[index] != ""
        }
        if record:
            yield record


def cells(values: object) -> list[list[str]]:
    """Formatted values: rows of text, each cut after its last nonblank cell."""
    if not isinstance(values, list):
        raise ValueError("Google Sheets values must be a list of rows")
    rows: list[list[str]] = []
    for row in cast(list[object], values):
        if not isinstance(row, list):
            raise ValueError("Google Sheets values must be a list of rows")
        rows.append(
            ["" if cell is None else str(cell) for cell in cast(list[object], row)]
        )
    return rows
