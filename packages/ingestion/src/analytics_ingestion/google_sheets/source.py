"""Google Sheets tabs, each read in full and replaced (ADR 0058).

``snapshot(name, tabs)`` is the source's public interface for one
client.yaml connection, ``google_sheets.<name>`` (ADR 0067): one snapshot
table per tab it is given, loaded into ``raw_<name>``, and
``kit.windowed.load``. A sheet has no time to filter by,
so every load reads each tab asked for in full and the window is ignored.
Which tabs to load is the caller's argument; the source imports no
orchestrator.

``read`` is the whole source: a dlt ``rest_api`` config with one request per
tab to the Sheets ``values`` endpoint. The tab's first row names its columns,
in dlt's snake_case; every cell loads as the text the sheet displays, so a
column's type never changes with what someone types in it. Columns without a
header and rows without a value are left out.

``google_sheets_<name>.json`` holds ``service_account``, a key for a service account
the spreadsheets are shared with, used only with the read-only Sheets scope.
"""

from collections.abc import Iterator, Mapping, Sequence
from datetime import datetime
from typing import cast
from urllib.parse import quote

import dlt
from analytics_client_config import SheetTab
from dlt.common.normalizers.naming.snake_case import NamingConvention
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig
from google.auth.transport.requests import Request

from analytics_ingestion.kit.google import service_account_credentials
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.settings_file import SettingsFile, json_value
from analytics_ingestion.kit.sql import dataset_name
from analytics_ingestion.kit.windowed import Table, WindowedSource
from analytics_ingestion.settings_forms import GOOGLE_SHEETS

SOURCE = "google_sheets"
API = "https://sheets.googleapis.com/v4/spreadsheets/"
READONLY_SCOPE = "https://www.googleapis.com/auth/spreadsheets.readonly"
NAMING = NamingConvention()


def snapshot(name: str, tabs: Sequence[SheetTab]) -> WindowedSource:
    """Connection ``name``'s tabs behind the ``kit.windowed`` interface, one
    table each."""
    tables = tuple(
        Table(tab.table, (), None, f"The {tab.tab!r} tab, as last read.")
        for tab in tabs
    )
    settings = GOOGLE_SHEETS.connection(name)

    def pipeline(env: Mapping[str, str]) -> Pipeline:
        return target(env, name).source_pipeline(dataset_name(name))

    def window(env: Mapping[str, str], _start: datetime, _end: datetime) -> DltSource:
        return read(env, settings, tabs)

    return WindowedSource(f"{SOURCE}.{name}", tables, pipeline, window)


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


def read(
    env: Mapping[str, str], file: SettingsFile, tabs: Sequence[SheetTab]
) -> DltSource:
    """Every tab, each as one table that a load replaces."""
    config: RESTAPIConfig = {
        "client": {
            "base_url": API,
            "auth": {"type": "bearer", "token": access_token(env, file)},
            "paginator": "single_page",
        },
        "resources": [resource(tab) for tab in tabs],
    }
    return google_sheets(rest_api_resources(config))


def resource(tab: SheetTab) -> EndpointResource:
    # A1 notation quotes a tab's title and doubles its quotes; the path is
    # encoded whole, so no title can reach the URL or dlt's path template.
    title = "'" + tab.tab.replace("'", "''") + "'"
    return {
        "name": tab.table,
        "write_disposition": "replace",
        "endpoint": {
            "path": f"{tab.spreadsheet_id}/values/{quote(title, safe='')}",
            "params": {"valueRenderOption": "FORMATTED_VALUE"},
            # The whole answer, so its first row can name the others.
            "data_selector": "$",
        },
    }


@dlt.source(name=SOURCE, max_table_nesting=0)
def google_sheets(resources: Sequence[DltResource]) -> Iterator[DltResource]:
    # Text shaped like a time stays text, like every other cell.
    dlt.current.source_schema().remove_type_detection("iso_timestamp")
    for tab in resources:
        yield tab.add_yield_map(records)


def records(answer: object) -> Iterator[dict[str, str]]:
    """The rows of a ``values`` answer, keyed by its first row."""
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
    for row in rows:
        record = {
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
