"""GA4 source declaration for client.yaml."""

from analytics_client_config.sources import windowed_source

SOURCE = windowed_source(
    "ga4",
    "daily",
    "The first day of reports, in the reporting time zone.",
)
