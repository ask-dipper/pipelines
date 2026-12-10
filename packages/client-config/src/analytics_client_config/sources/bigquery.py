"""BigQuery named-connection declaration for client.yaml."""

from analytics_client_config.connections import (
    bigquery_connection,
    distinct_table_names,
)
from analytics_client_config.schedules import allowed_audit_slots
from analytics_client_config.schema import (
    COLUMN_PATTERN,
    day_schema,
    object_schema,
    schedule_schema,
    tables_schema,
    text_schema,
)
from analytics_client_config.sources import (
    LEGACY_CONNECTION_SCHEMA,
    SAMPLE_WINDOW,
    SourceDeclaration,
)

LANE = "hourly"

SOURCE = SourceDeclaration(
    name="bigquery",
    connector="bigquery",
    lane=LANE,
    parse=lambda reader: bigquery_connection(reader, LANE),
    check_connections=distinct_table_names,
    schema=object_schema(
        {
            "project": text_schema(
                r"^[A-Za-z0-9][A-Za-z0-9_-]*$",
                "The project that holds the dataset.",
            ),
            "dataset": text_schema(COLUMN_PATTERN, "The dataset to read tables from."),
            "billing_project": text_schema(
                r"^[A-Za-z0-9][A-Za-z0-9_-]*$",
                "The project queries are billed to.",
            ),
            "location": text_schema(
                r"^[A-Za-z0-9-]+$", "The dataset's location, such as US."
            ),
            "history_start": day_schema(
                "The first day windowed tables load, in the reporting time zone."
            ),
            "schedule": schedule_schema(
                LANE, audits=allowed_audit_slots(LANE, windowed=True, weekly_audit=True)
            ),
            "tables": tables_schema(LANE, weekly_audit=True),
        },
        (
            "project",
            "dataset",
            "billing_project",
            "location",
            "history_start",
            "tables",
        ),
        empty=False,
    ),
    takes_connections=True,
    weekly_audit=True,
    legacy_raw_schemas=(LEGACY_CONNECTION_SCHEMA,),
    sample={
        "goodday": {
            "project": "source-project",
            "dataset": "merchant_fixture",
            "billing_project": "billing-project",
            "location": "US",
            **SAMPLE_WINDOW,
            "tables": {
                "inventory_by_item": None,
                "items": {"window_column": "updated_at", "primary_key": ["id"]},
            },
        }
    },
)
