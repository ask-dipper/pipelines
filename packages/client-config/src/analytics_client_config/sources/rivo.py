"""Rivo source declaration for client.yaml."""

from analytics_client_config.sources import weekly_windowed_source

SOURCE = weekly_windowed_source(
    "rivo",
    "daily",
    "The first day of loyalty points, redemptions, referrals and widget "
    "events, in the reporting time zone.",
)
