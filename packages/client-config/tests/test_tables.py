"""The Google Sheets tabs client.yaml lists (``tables.py``)."""

import pytest

from analytics_client_config import ConfigError, GoogleSheets, SheetTab, parse
from tests.test_config import FULL, MINIMAL

TAB = "{table: t, spreadsheet_id: s, tab: Sheet1}"


def test_tabs_are_named_by_title() -> None:
    sheets = parse(FULL).sources.google_sheets
    assert sheets is not None
    assert sheets.sheets == (
        SheetTab("products", "fixture-spreadsheet", "Product catalog"),
    )


def test_tabs_need_no_schedule() -> None:
    config = parse(MINIMAL + f"sources:\n  google_sheets:\n    sheets: [{TAB}]\n")
    assert config.sources.google_sheets == GoogleSheets(
        (SheetTab("t", "s", "Sheet1"),), None
    )


def test_tabs_load_into_different_tables() -> None:
    body = f"sources:\n  google_sheets:\n    sheets: [{TAB}, {TAB}]\n"
    with pytest.raises(ConfigError, match="different table for each tab"):
        _ = parse(MINIMAL + body)


def test_a_tab_needs_a_title() -> None:
    tab = "{table: t, spreadsheet_id: s, tab: ' '}"
    body = f"sources:\n  google_sheets:\n    sheets: [{tab}]\n"
    with pytest.raises(ConfigError, match="nonempty text"):
        _ = parse(MINIMAL + body)
