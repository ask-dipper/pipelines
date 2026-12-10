"""Google Sheets named-connection declaration for client.yaml."""

from analytics_client_config.connections import distinct_table_names, sheets_connection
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

LANE = "sub_hourly"

_SHEET: Schema = {
    "type": "object",
    "additionalProperties": False,
    "required": ["spreadsheet_id", "tab_id"],
    "properties": {
        "spreadsheet_id": text_schema(
            r"^[A-Za-z0-9_-]+$", "The ID in the spreadsheet's URL."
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
        "schedule": schedule_schema(LANE),
    },
}

SOURCE = SourceDeclaration(
    name="google_sheets",
    connector="google_sheets",
    lane=LANE,
    parse=lambda reader: sheets_connection(reader, LANE),
    check_connections=distinct_table_names,
    schema=object_schema(
        {
            "schedule": schedule_schema(LANE),
            "tables": {
                "type": "object",
                "minProperties": 1,
                "propertyNames": {"pattern": NAME_PATTERN},
                "additionalProperties": _SHEET,
                "description": "Each tab to load, by the raw table it loads into.",
            },
        },
        ("tables",),
        empty=False,
    ),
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
