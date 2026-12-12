"""The Google Sheets tabs client.yaml lists (``sources/google_sheets.py``)."""

import pytest

from analytics_client_config import (
    ConfigError,
    Refresh,
    parse,
)
from analytics_client_config.sources import google_sheets
from tests.test_config import FULL, MINIMAL

TAB = "{spreadsheet_id: s, tab_id: 0}"


def sheets(**tabs: str) -> str:
    listed = ", ".join(f"{table}: {tab}" for table, tab in tabs.items())
    return f"sources:\n  google_sheets:\n    a:\n      tables: {{{listed}}}\n"


def test_tabs_are_named_by_id_under_the_table_each_loads() -> None:
    listed = parse(FULL).sources.connections_of(google_sheets.SOURCE)["catalog"]
    assert listed.tables == {
        "products": google_sheets.SheetTab("products", "fixture-spreadsheet", 1789)
    }


def test_tabs_need_no_schedule() -> None:
    config = parse(MINIMAL + sheets(t=TAB))
    assert config.sources.connections_of(google_sheets.SOURCE) == {
        "a": google_sheets.SheetsConnection(
            None, {"t": google_sheets.SheetTab("t", "s", 0)}
        )
    }


def test_a_tab_can_keep_a_copy_per_day() -> None:
    tab = "{spreadsheet_id: s, tab_id: 7, daily_snapshots: true}"
    listed = parse(MINIMAL + sheets(t=tab)).sources.connections_of(
        google_sheets.SOURCE
    )["a"]
    assert listed.tables == {
        "t": google_sheets.SheetTab("t", "s", 7, daily_snapshots=True)
    }


def test_a_connection_lists_at_least_one_tab() -> None:
    with pytest.raises(ConfigError, match="tables must be a nonempty mapping"):
        _ = parse(MINIMAL + sheets())


def test_a_list_of_tabs_is_refused() -> None:
    body = (
        "sources:\n  google_sheets:\n    a:\n"
        "      sheets: [{table: t, spreadsheet_id: s, tab_id: 0}]\n"
    )
    with pytest.raises(ConfigError, match=r"a\.sheets is not a setting.*tables"):
        _ = parse(MINIMAL + body)


def test_a_table_name_is_lowercase() -> None:
    with pytest.raises(ConfigError, match=r"tables\.T must match"):
        _ = parse(MINIMAL + sheets(T=TAB))


def test_a_tab_needs_its_id() -> None:
    with pytest.raises(ConfigError, match="tab_id must be a whole number"):
        _ = parse(MINIMAL + sheets(t="{spreadsheet_id: s}"))


@pytest.mark.parametrize("tab_id", ["-1", "'0'", "1.5", "true"])
def test_a_tab_id_is_a_whole_number(tab_id: str) -> None:
    tab = f"{{spreadsheet_id: s, tab_id: {tab_id}}}"
    with pytest.raises(ConfigError, match="tab_id must be a whole number"):
        _ = parse(MINIMAL + sheets(t=tab))


def test_a_tab_named_by_title_is_told_to_use_its_id() -> None:
    tab = "{spreadsheet_id: s, tab: Sheet1}"
    with pytest.raises(ConfigError, match=r"tab is no longer a setting.*tab_id"):
        _ = parse(MINIMAL + sheets(t=tab))


def test_daily_snapshots_is_true_or_false() -> None:
    tab = "{spreadsheet_id: s, tab_id: 0, daily_snapshots: daily}"
    with pytest.raises(ConfigError, match="daily_snapshots must be true or false"):
        _ = parse(MINIMAL + sheets(t=tab))


def test_two_connections_may_load_tables_of_the_same_name() -> None:
    body = (
        "sources:\n  google_sheets:\n"
        f"    a:\n      tables: {{t: {TAB}}}\n    b:\n      tables: {{t: {TAB}}}\n"
    )
    config = parse(MINIMAL + body)
    assert config.enabled("google_sheets.a")
    assert config.enabled("google_sheets.b")
    assert config.sources.connections_of(google_sheets.SOURCE)["b"].tables == {
        "t": google_sheets.SheetTab("t", "s", 0)
    }


def test_a_tab_may_override_the_connections_schedule() -> None:
    tab = "{spreadsheet_id: s, tab_id: 7, schedule: {refresh: hourly}}"
    listed = parse(MINIMAL + sheets(t=tab)).sources.connections_of(
        google_sheets.SOURCE
    )["a"]
    assert listed.tables == {
        "t": google_sheets.SheetTab("t", "s", 7, schedule=Refresh("hourly"))
    }


def test_a_tabs_schedule_checks_its_cadence() -> None:
    tab = "{spreadsheet_id: s, tab_id: 7, schedule: {refresh: every_minute}}"
    with pytest.raises(ConfigError, match="refresh"):
        _ = parse(MINIMAL + sheets(t=tab))


def test_tab_headers_and_rows() -> None:
    tab = (
        "{spreadsheet_id: s, tab_id: 0, column_range: 'B:E', header_row: 3, "
        "data_start_row: 5, header_aliases: {'Fee %': rate}, exclude_columns: [Email]}"
    )
    config = parse(MINIMAL + sheets(t=tab))
    found = config.sources.connections_of(google_sheets.SOURCE)["a"].tables["t"]
    assert found.header_aliases == {"Fee %": "rate"}
    assert found.exclude_columns == ("Email",)
    assert (found.column_range, found.header_row, found.data_start_row) == ("B:E", 3, 5)
    with pytest.raises(ConfigError, match="data_start_row"):
        _ = parse(MINIMAL + sheets(t=tab.replace("row: 5", "row: 3")))


@pytest.mark.parametrize("setting", ["column_range: AA:Z", "header_aliases: null"])
def test_rejects_invalid_header_settings(setting: str) -> None:
    with pytest.raises(ConfigError, match=setting.split(":")[0]):
        _ = parse(MINIMAL + sheets(t=f"{{spreadsheet_id: s, tab_id: 0, {setting}}}"))
