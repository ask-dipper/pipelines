"""Meta Ads source declaration for client.yaml."""

from analytics_client_config.sources import windowed_source

SOURCE = windowed_source(
    "meta_ads",
    "daily",
    "The first day of insights, in the ad account's time zone.",
)
