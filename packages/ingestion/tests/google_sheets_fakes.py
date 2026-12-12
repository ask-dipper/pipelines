"""Offline Google Sheets responses and raw tables shared by connector tests."""

import json
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qs, unquote, urlsplit

import pytest
import requests

from analytics_ingestion.google_sheets import source
from analytics_ingestion.kit.settings_file import SettingsFile
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import source_rows
from tests.source_environment import SETTINGS, SHEETS_CONNECTION, write_settings

HOST = "sheets.googleapis.com"
ZONE = "America/New_York"
WINDOW = (datetime(2026, 1, 1, tzinfo=UTC), datetime(2026, 1, 2, tzinfo=UTC))
Values = list[list[object]]


@dataclass
class FakeTab:
    """One tab as Google holds it: its title, which a person can change, and
    its cells."""

    title: str
    values: Values


class FakeSheets:
    """Answers a spreadsheet's tab list, and each tab's ``values`` by its
    spreadsheet and A1 range, from tabs keyed by spreadsheet and tab ID."""

    def __init__(self, tabs: dict[tuple[str, int], FakeTab]) -> None:
        self.tabs = tabs
        self.asked: list[tuple[str, str, dict[str, list[str]]]] = []
        self.listed: list[str] = []
        self.headers: set[str] = set()

    def install(
        self, adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
    ) -> "FakeSheets":
        def token(_env: Mapping[str, str], file: SettingsFile) -> str:
            return token_of(file.name)

        monkeypatch.setattr(source, "access_token", token)
        _ = adapter(HOST, self.answer, self.status)
        return self

    def status(self, request: requests.PreparedRequest) -> int:
        spreadsheet = self.spreadsheet(request)
        return 200 if any(held == spreadsheet for held, _ in self.tabs) else 404

    def spreadsheet(self, request: requests.PreparedRequest) -> str:
        path = urlsplit(request.url or "").path.removeprefix("/v4/spreadsheets/")
        return path.partition("/values/")[0]

    def answer(self, request: requests.PreparedRequest) -> str:
        parts = urlsplit(request.url or "")
        spreadsheet = self.spreadsheet(request)
        self.headers.add(str(request.headers.get("Authorization")))
        _, values, quoted = parts.path.partition("/values/")
        if not values:
            self.listed.append(spreadsheet)
            assert parse_qs(parts.query)["fields"] == [
                "sheets.properties(sheetId,title)"
            ]
            return json.dumps({"sheets": self.sheets(spreadsheet)})
        title = unquote(quoted)
        self.asked.append((spreadsheet, title, parse_qs(parts.query)))
        [tab] = [
            tab
            for (held, _), tab in self.tabs.items()
            if held == spreadsheet and "'" + tab.title.replace("'", "''") + "'" == title
        ]
        return json.dumps(
            {"range": title, "majorDimension": "ROWS"}
            | ({"values": tab.values} if tab.values else {})
        )

    def sheets(self, spreadsheet: str) -> list[dict[str, object]]:
        return [
            # An API may leave a default value, such as a zero ID, out.
            {"properties": {"title": tab.title} | ({"sheetId": id_} if id_ else {})}
            for (held, id_), tab in self.tabs.items()
            if held == spreadsheet
        ]


def token_of(settings: str) -> str:
    """The fake token for the service account in ``<settings>.json``."""
    return f"token-for-{settings}"


def environment(root: Path) -> dict[str, str]:
    """Every settings file, with one for connections ``c`` and ``d`` too."""
    account = SETTINGS[f"google_sheets_{SHEETS_CONNECTION}"]
    return write_settings(
        root, {"google_sheets_c": account, "google_sheets_d": account}
    )


def rows(
    root: Path, sql: str, name: str = SHEETS_CONNECTION
) -> list[tuple[object, ...]]:
    """``sql`` against connection ``name``'s local raw file, ``raw_<name>``."""
    return source_rows(root, f"google_sheets.{name}", sql)
