"""Northbeam source declaration for client.yaml."""

from analytics_client_config.sources import weekly_windowed_source

SOURCE = weekly_windowed_source(
    "northbeam",
    "daily",
    "The first day of attributed ad performance, in the Northbeam account's time zone.",
)
