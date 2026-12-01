"""Fairing source declaration for client.yaml."""

from analytics_client_config.sources import windowed_source

SOURCE = windowed_source(
    "fairing",
    "daily",
    "The first day of survey responses, in the reporting time zone.",
)
