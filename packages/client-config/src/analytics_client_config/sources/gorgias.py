"""Gorgias source declaration for client.yaml."""

from analytics_client_config.sources import windowed_source

SOURCE = windowed_source(
    "gorgias",
    "hourly",
    "The first day of tickets, messages, customers, events and surveys, "
    "in the reporting time zone.",
)
