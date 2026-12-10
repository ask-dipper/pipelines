"""Klaviyo source declaration for client.yaml."""

from analytics_client_config.sources import weekly_windowed_source

SOURCE = weekly_windowed_source(
    "klaviyo",
    "hourly",
    "The first day of events, profiles and flow figures, in the reporting time zone.",
)
