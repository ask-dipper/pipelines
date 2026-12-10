"""Google Sheets named-connection declaration for client.yaml."""

import re
from collections.abc import Mapping
from dataclasses import dataclass

from analytics_client_config.connections import distinct_table_names, tables
from analytics_client_config.reader import Reader
from analytics_client_config.schedules import Refresh, Rules
from analytics_client_config.schema import (
    NAME_PATTERN,
    Schema,
    object_schema,
    schedule_schema,
    text_schema,
)
from analytics_client_config.sources import (
    LEGACY_CONNECTION_SCHEMA,
    SourceDeclaration,
)

_SPREADSHEET = r"[A-Za-z0-9_-]+"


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


@dataclass(frozen=True)
class SheetsConnection:
    """One group of Google Sheets tabs, read with its own service account and
    loaded into ``raw_<connection name>``, each tab into the table it is
    listed under."""

    schedule: Refresh | None
    tables: Mapping[str, SheetTab]


def _tab(tab: Reader, rules: Rules) -> SheetTab:
    """The tab client.yaml lists under its table's name: ``tables.<table>``."""
    if tab.has("tab"):
        raise tab.error(
            "is no longer a setting; name the tab by tab_id, the number after "
            "gid= in its URL",
            "tab",
        )
    tab.only("spreadsheet_id", "tab_id", "daily_snapshots", "schedule")
    return SheetTab(
        table=tab.path.rpartition(".")[2],
        spreadsheet_id=tab.text("spreadsheet_id", re.compile(_SPREADSHEET)),
        # No default: -1 is refused, so a tab without its ID is too.
        tab_id=tab.integer("tab_id", -1, 0),
        daily_snapshots=tab.boolean("daily_snapshots", False),
        schedule=rules.schedule(tab),
    )


def _parse(source: Reader, rules: Rules) -> SheetsConnection:
    source.only("schedule", "tables")
    return SheetsConnection(
        rules.schedule(source), tables(source, lambda tab: _tab(tab, rules))
    )


def _tab_schema(rules: Rules) -> Schema:
    return {
        "type": "object",
        "additionalProperties": False,
        "required": ["spreadsheet_id", "tab_id"],
        "properties": {
            "spreadsheet_id": text_schema(
                f"^{_SPREADSHEET}$", "The ID in the spreadsheet's URL."
            ),
            "tab_id": {
                "type": "integer",
                "minimum": 0,
                "description": "The tab's ID, the number after gid= in its URL. "
                "A rename leaves it as it was.",
            },
            "daily_snapshots": {
                "type": "boolean",
                "description": "Keep one copy of the tab per day, each stamped "
                "with _snapshot_date, instead of replacing the last read. Set it "
                "before the tab's first load, and leave it as it is after.",
            },
            "schedule": schedule_schema(rules),
        },
    }


def _schema(rules: Rules) -> Schema:
    return object_schema(
        {
            "schedule": schedule_schema(rules),
            "tables": {
                "type": "object",
                "minProperties": 1,
                "propertyNames": {"pattern": NAME_PATTERN},
                "additionalProperties": _tab_schema(rules),
                "description": "Each tab to load, by the raw table it loads into.",
            },
        },
        ("tables",),
        empty=False,
    )


SOURCE = SourceDeclaration(
    name="google_sheets",
    connector="google_sheets",
    lane="sub_hourly",
    parse=_parse,
    schema=_schema,
    check_connections=distinct_table_names,
    takes_connections=True,
    legacy_raw_schemas=(LEGACY_CONNECTION_SCHEMA,),
    flat_settings=("tables", "schedule"),
    sample={
        "catalog": {
            "tables": {
                "products": {"spreadsheet_id": "fixture-spreadsheet", "tab_id": 0}
            }
        }
    },
)
