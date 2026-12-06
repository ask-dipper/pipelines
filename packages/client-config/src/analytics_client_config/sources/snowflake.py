"""Snowflake named-connection declaration for client.yaml."""

from analytics_client_config.connections import snowflake_connection
from analytics_client_config.schema import (
    SNOWFLAKE_NAME_PATTERN,
    TABLES_SCHEMA,
    day_schema,
    object_schema,
    schedule_schema,
    text_schema,
)
from analytics_client_config.sources import (
    LEGACY_CONNECTION_SCHEMA,
    SAMPLE_WINDOW,
    SourceDeclaration,
)

LANE = "daily"

SOURCE = SourceDeclaration(
    name="snowflake",
    connector="snowflake",
    lane=LANE,
    parse=lambda reader: snowflake_connection(reader, LANE),
    schema=object_schema(
        {
            "database": text_schema(
                SNOWFLAKE_NAME_PATTERN,
                "The database to read, or the database a data share is mounted as.",
            ),
            "schema": text_schema(
                SNOWFLAKE_NAME_PATTERN, "The schema to read tables from."
            ),
            "warehouse": text_schema(
                SNOWFLAKE_NAME_PATTERN, "The warehouse that runs the reads."
            ),
            "history_start": day_schema(
                "The first day windowed tables load, in the reporting time zone."
            ),
            "schedule": schedule_schema(LANE),
            "tables": TABLES_SCHEMA,
        },
        ("database", "schema", "warehouse", "history_start", "tables"),
        empty=False,
    ),
    takes_connections=True,
    legacy_raw_schemas=(LEGACY_CONNECTION_SCHEMA,),
    sample={
        "heap": {
            "database": "HEAP_SHARE",
            "schema": "main",
            "warehouse": "LOADING",
            **SAMPLE_WINDOW,
            "tables": {
                "users": None,
                "all_events": {"window_column": "time", "primary_key": ["event_id"]},
            },
        }
    },
)
