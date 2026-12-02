"""Meta Ads connector source declarations for client.yaml."""

from analytics_client_config.sources import SourceDeclaration, windowed_source

CONNECTOR = "meta_ads"

OBJECTS = windowed_source(
    "meta_ads_objects",
    "daily",
    "The first day of object changes to load, in the ad account's time zone. "
    "Campaigns, ad sets, and ads not changed since then are not loaded.",
    connector=CONNECTOR,
)
INSIGHTS = windowed_source(
    "meta_ads_insights",
    "daily",
    "The first day of daily ad insights, in the ad account's time zone.",
    connector=CONNECTOR,
)
BREAKDOWNS = windowed_source(
    "meta_ads_breakdowns",
    "daily",
    "The first day of breakdown ad insights, in the ad account's time zone.",
    connector=CONNECTOR,
)
HOURLY = windowed_source(
    "meta_ads_hourly",
    "daily",
    "The first day of hourly ad insights, in the ad account's time zone.",
    connector=CONNECTOR,
)

SOURCES: tuple[SourceDeclaration[object], ...] = (
    OBJECTS,
    INSIGHTS,
    BREAKDOWNS,
    HOURLY,
)
