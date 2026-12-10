"""Roster source declaration for client.yaml."""

from analytics_client_config.sources import windowed_source

SOURCE = windowed_source(
    "roster",
    "hourly",
    "The first day of attributions, rewards and clicks, in the reporting time zone.",
)
