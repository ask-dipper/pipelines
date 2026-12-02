"""Google Sheets tabs, each read in full (ADR 0058, ADR 0068).

``snapshot(name, tabs, time_zone)`` is the source's public interface for one
client.yaml connection, ``google_sheets.<name>`` (ADR 0067): one snapshot
table per tab it is given, loaded into ``raw_google_sheets_<name>``, and
``kit.windowed.load``. A sheet has no time to filter by, so every load reads
each tab in full. Which tabs to load is the caller's argument; the source
imports no orchestrator.

A tab is named by its ID, the number after ``gid=`` in its URL, which a
rename leaves as it was. ``read`` first asks each spreadsheet for its tabs
(``tabs_of``) and fails, before any tab loads, when one it was given is gone.
It then is a dlt ``rest_api`` config with one request per tab to the Sheets
``values`` endpoint, by the tab's title as it is now. The tab's first row
names its columns, in dlt's snake_case; every cell loads as the text the
sheet displays, so a column's type never changes with what someone types in
it. Columns without a header and rows without a value are left out.

A load replaces a tab's table. A tab with ``daily_snapshots`` instead keeps
one copy per day: its rows are stamped with ``_snapshot_date``, the day the
window ends in ``time_zone``, and merged on it, so a later read of the same
day replaces only that day's copy.

``google_sheets_<name>.json`` holds ``service_account``, a key for a service account
the spreadsheets are shared with, used only with the read-only Sheets scope.
"""

from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import cast
from urllib.parse import quote
from zoneinfo import ZoneInfo

import dlt
from analytics_client_config import SheetTab
from dlt.common.normalizers.naming.snake_case import NamingConvention
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.rest_client.auth import BearerTokenAuth
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig
from google.auth.transport.requests import Request

from analytics_ingestion.google_sheets.source_declaration import (
    SETTINGS as GOOGLE_SHEETS,
)
from analytics_ingestion.kit.google import service_account_credentials
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import dataset_name, target, target_name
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

    def pipeline(env: Mapping[str, str]) -> Pipeline:
        return target(env, target_name(f"{SOURCE}.{name}")).source_pipeline(
            dataset_name(f"{SOURCE}.{name}")
        )

    def window(env: Mapping[str, str], _start: datetime, end: datetime) -> DltSource:
        return read(env, settings, tabs, end.astimezone(zone).date())

    return WindowedSource(f"{SOURCE}.{name}", tables, pipeline, window)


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


def titles(token: str, tabs: Sequence[SheetTab]) -> dict[SheetTab, str]:
    """Each tab's title as it is now, asking each spreadsheet once."""
    listed = {
        spreadsheet: {tab.tab_id: tab.title for tab in tabs_of(token, spreadsheet)}
        for spreadsheet in dict.fromkeys(tab.spreadsheet_id for tab in tabs)
    }
    found: dict[SheetTab, str] = {}
    for tab in tabs:
        title = listed[tab.spreadsheet_id].get(tab.tab_id)
        if title is None:
            raise ValueError(
                f"Spreadsheet {tab.spreadsheet_id} has no tab with ID "
                f"{tab.tab_id}, which loads {tab.table}. It may have been "
                "deleted."
            )
        found[tab] = title
    return found


def read(
    env: Mapping[str, str], file: SettingsFile, tabs: Sequence[SheetTab], day: date
) -> DltSource:
    """Every tab, each as one table that a load replaces, or for a tab with
    daily snapshots adds ``day``'s copy to."""
    token = access_token(env, file)
    config: RESTAPIConfig = {
        "client": {
            "base_url": API,
            "auth": {"type": "bearer", "token": token},
            "paginator": "single_page",
        },
        "resources": [
            resource(tab, title) for tab, title in titles(token, tabs).items()
        ],
    }
    daily = {tab.table for tab in tabs if tab.daily_snapshots}
    return google_sheets(rest_api_resources(config), daily, day)


def resource(tab: SheetTab, title: str) -> EndpointResource:
    # A1 notation quotes a tab's title and doubles its quotes; the path is
    # encoded whole, so no title can reach the URL or dlt's path template.
    quoted = "'" + title.replace("'", "''") + "'"
    found: EndpointResource = {
        "name": tab.table,
        "write_disposition": "replace",
        "endpoint": {
            "path": f"{tab.spreadsheet_id}/values/{quote(quoted, safe='')}",
            "params": {"valueRenderOption": "FORMATTED_VALUE"},
            # The whole answer, so its first row can name the others.
            "data_selector": "$",
        },
    }
    if tab.daily_snapshots:
        # dlt deletes the rows of an earlier read of the same day and keeps
        # every other day.
        found["write_disposition"] = {
            "disposition": "merge",
            "strategy": "delete-insert",
        }
        found["merge_key"] = SNAPSHOT_DATE
        found["columns"] = {
            SNAPSHOT_DATE: {
                "data_type": "date",
                "nullable": False,
                "description": "The day this copy of the tab was read.",
            }
        }
    return found


@dlt.source(name=SOURCE, max_table_nesting=0)
def google_sheets(
    resources: Sequence[DltResource], daily: frozenset[str] | set[str], day: date
) -> Iterator[DltResource]:
    # Text shaped like a time stays text, like every other cell.
    dlt.current.source_schema().remove_type_detection("iso_timestamp")
    for tab in resources:
        yield tab.add_yield_map(rows_of(day if tab.name in daily else None))


def rows_of(day: date | None) -> Callable[[object], Iterator[dict[str, str | date]]]:
    """``records``, each stamped with ``day`` for a tab that keeps a copy per
    day."""

    def stamped(answer: object) -> Iterator[dict[str, str | date]]:
        for record in records(answer, reserved=day is not None):
            yield record if day is None else {**record, SNAPSHOT_DATE: day}

    return stamped


def records(answer: object, reserved: bool = False) -> Iterator[dict[str, str | date]]:
    """The rows of a ``values`` answer, keyed by its first row. With
    ``reserved``, a column named like the snapshot's day is refused."""
    found = json_object(answer)
    if found is None:
        raise ValueError("Google Sheets answered something other than an object")
    header, *rows = cells(found.get("values", [])) or [[]]
    names = {
        index: NAMING.normalize_identifier(cell)
        for index, cell in enumerate(header)
        if cell.strip()
    }
    taken = list(names.values())
    repeated = sorted({name for name in taken if taken.count(name) > 1})
    if repeated:
        raise ValueError(f"Google Sheets tab repeats the column {', '.join(repeated)}")
    if reserved and SNAPSHOT_DATE in taken:
        raise ValueError(
            f"Google Sheets tab names a column {SNAPSHOT_DATE}, which a tab "
            "with daily snapshots keeps for the day of each copy"
        )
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
        rows.append([str(cell) for cell in cast(list[object], row)])
    return rows
