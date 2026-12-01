"""The Google Sheets tabs client.yaml lists (``tables.py``)."""

import pytest

from analytics_client_config import ConfigError, SheetsConnection, SheetTab, parse
from tests.test_config import FULL, MINIMAL

TAB = "{table: t, spreadsheet_id: s, tab: Sheet1}"


def test_tabs_are_named_by_title() -> None:
    sheets = parse(FULL).sources.google_sheets["catalog"]
    assert sheets.sheets == (
        SheetTab("products", "fixture-spreadsheet", "Product catalog"),
    )


def test_tabs_need_no_schedule() -> None:
    config = parse(
        MINIMAL + f"sources:\n  google_sheets:\n    a:\n      sheets: [{TAB}]\n"
    )
    assert config.sources.google_sheets == {
        "a": SheetsConnection((SheetTab("t", "s", "Sheet1"),), None)
    }


def test_tabs_load_into_different_tables() -> None:
    body = f"sources:\n  google_sheets:\n    a:\n      sheets: [{TAB}, {TAB}]\n"
    with pytest.raises(ConfigError, match="different table for each tab"):
        _ = parse(MINIMAL + body)


def test_a_tab_needs_a_title() -> None:
    tab = "{table: t, spreadsheet_id: s, tab: ' '}"
    body = f"sources:\n  google_sheets:\n    a:\n      sheets: [{tab}]\n"
    with pytest.raises(ConfigError, match="nonempty text"):
        _ = parse(MINIMAL + body)


def test_two_connections_may_load_tables_of_the_same_name() -> None:
    body = (
        "sources:\n  google_sheets:\n"
        f"    a:\n      sheets: [{TAB}]\n    b:\n      sheets: [{TAB}]\n"
    )
    config = parse(MINIMAL + body)
    assert config.enabled("google_sheets.a")
    assert config.enabled("google_sheets.b")
    assert config.sources.google_sheets["b"].sheets == (SheetTab("t", "s", "Sheet1"),)
