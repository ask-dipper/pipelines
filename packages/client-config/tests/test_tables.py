"""The Google Sheets tabs client.yaml lists (``tables.py``)."""

import pytest

from analytics_client_config import ConfigError, GoogleSheets, SheetTab, parse
from tests.test_config import FULL, MINIMAL

TAB = "{table: t, spreadsheet_id: s, sheet_id: 0, columns: {A: a}}"


def test_tabs_keep_their_headers_exactly_and_in_order() -> None:
    sheets = parse(FULL).sources.google_sheets
    assert sheets is not None
    assert sheets.sheets == (
        SheetTab(
            "products",
            "fixture-spreadsheet",
            7,
            (("SKU ", "sku"), ("Category", "category")),
            frozenset({"sku"}),
        ),
    )


def test_tabs_need_no_schedule() -> None:
    config = parse(MINIMAL + f"sources:\n  google_sheets:\n    sheets: [{TAB}]\n")
    assert config.sources.google_sheets == GoogleSheets(
        (SheetTab("t", "s", 0, (("A", "a"),)),), None
    )


def test_tabs_load_into_different_tables() -> None:
    body = f"sources:\n  google_sheets:\n    sheets: [{TAB}, {TAB}]\n"
    with pytest.raises(ConfigError, match="different table for each tab"):
        _ = parse(MINIMAL + body)
