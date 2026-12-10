"""Klaviyo connector source declarations for client.yaml."""

from analytics_client_config.sources import (
    SourceDeclaration,
    weekly_windowed_source,
    windowed_source,
)

CONNECTOR = "klaviyo"

SOURCE = weekly_windowed_source(
    "klaviyo",
    "hourly",
    "The first day of events and profiles, in the reporting time zone.",
)
FLOW_REPORTS = windowed_source(
    "klaviyo_flow_reports",
    "hourly",
    "The first day of flow figures, in the reporting time zone (each window "
    "reads every day of the Klaviyo account's time zone it touches).",
    connector=CONNECTOR,
)

SOURCES: tuple[SourceDeclaration[object], ...] = (SOURCE, FLOW_REPORTS)
