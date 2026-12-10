"""Postscript source declaration for client.yaml."""

from analytics_client_config.sources import windowed_source

SOURCE = windowed_source(
    "postscript",
    "daily",
    "The first day of SMS subscriber changes, in the reporting time zone.",
    weekly_audit=True,
)
