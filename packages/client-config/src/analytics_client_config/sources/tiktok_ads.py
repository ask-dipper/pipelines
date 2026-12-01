"""TikTok Ads source declaration for client.yaml."""

from analytics_client_config.sources import windowed_source

SOURCE = windowed_source(
    "tiktok_ads",
    "daily",
    "The first day of reports, in the reporting time zone.",
)
