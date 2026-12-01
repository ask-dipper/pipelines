"""The Google Sheets tabs client.yaml lists (``tables.py``)."""

import pytest

from analytics_client_config import ConfigError, SheetsConnection, SheetTab, parse
from tests.test_config import FULL, MINIMAL

TAB = "{table: t, spreadsheet_id: s, tab_id: 0}"


def sheets(*tabs: str) -> str:
    return f"sources:\n  google_sheets:\n    a:\n      sheets: [{', '.join(tabs)}]\n"


def test_tabs_are_named_by_id() -> None:
    listed = parse(FULL).sources.google_sheets["catalog"]
    assert listed.sheets == (SheetTab("products", "fixture-spreadsheet", 1789),)


def test_tabs_need_no_schedule() -> None:
    config = parse(MINIMAL + sheets(TAB))
    assert config.sources.google_sheets == {
        "a": SheetsConnection((SheetTab("t", "s", 0),), None)
    }


def test_a_tab_can_keep_a_copy_per_day() -> None:
    tab = "{table: t, spreadsheet_id: s, tab_id: 7, daily_snapshots: true}"
    listed = parse(MINIMAL + sheets(tab)).sources.google_sheets["a"]
    assert listed.sheets == (SheetTab("t", "s", 7, daily_snapshots=True),)


def test_tabs_load_into_different_tables() -> None:
    with pytest.raises(ConfigError, match="different table for each tab"):
        _ = parse(MINIMAL + sheets(TAB, TAB))


def test_a_tab_needs_its_id() -> None:
    with pytest.raises(ConfigError, match="tab_id must be a whole number"):
        _ = parse(MINIMAL + sheets("{table: t, spreadsheet_id: s}"))


@pytest.mark.parametrize("tab_id", ["-1", "'0'", "1.5", "true"])
def test_a_tab_id_is_a_whole_number(tab_id: str) -> None:
    tab = f"{{table: t, spreadsheet_id: s, tab_id: {tab_id}}}"
    with pytest.raises(ConfigError, match="tab_id must be a whole number"):
        _ = parse(MINIMAL + sheets(tab))


def test_a_tab_named_by_title_is_told_to_use_its_id() -> None:
    tab = "{table: t, spreadsheet_id: s, tab: Sheet1}"
    with pytest.raises(ConfigError, match=r"tab is no longer a setting.*tab_id"):
        _ = parse(MINIMAL + sheets(tab))


def test_daily_snapshots_is_true_or_false() -> None:
    tab = "{table: t, spreadsheet_id: s, tab_id: 0, daily_snapshots: daily}"
    with pytest.raises(ConfigError, match="daily_snapshots must be true or false"):
        _ = parse(MINIMAL + sheets(tab))


def test_two_connections_may_load_tables_of_the_same_name() -> None:
    body = (
        "sources:\n  google_sheets:\n"
        f"    a:\n      sheets: [{TAB}]\n    b:\n      sheets: [{TAB}]\n"
    )
    config = parse(MINIMAL + body)
    assert config.enabled("google_sheets.a")
    assert config.enabled("google_sheets.b")
    assert config.sources.google_sheets["b"].sheets == (SheetTab("t", "s", 0),)
