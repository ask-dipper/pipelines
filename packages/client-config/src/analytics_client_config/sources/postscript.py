"""Postscript source declaration for client.yaml."""

from analytics_client_config.sources import weekly_windowed_source

SOURCE = weekly_windowed_source(
    "postscript",
    "daily",
    "The first day of SMS subscriber changes, in the reporting time zone.",
)
