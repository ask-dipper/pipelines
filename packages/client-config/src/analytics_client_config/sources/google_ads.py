"""Google Ads source declaration for client.yaml."""

from analytics_client_config.sources import windowed_source

SOURCE = windowed_source(
    "google_ads",
    "hourly",
    "The first day of reports, in the reporting time zone.",
)
