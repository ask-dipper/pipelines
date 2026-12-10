"""Meta Ads connector source declarations for client.yaml."""

from analytics_client_config.sources import (
    SourceDeclaration,
    windowed_source,
)

CONNECTOR = "meta_ads"

OBJECTS = windowed_source(
    "meta_ads_objects",
    "hourly",
    "The first day of object changes to load, starting at midnight in the "
    "client's reporting time zone. Campaigns, ad sets, and ads not changed "
    "since then are not loaded; choose an earlier date if the ad account's "
    "time zone is ahead of the reporting time zone so the full first account "
    "day is covered.",
    connector=CONNECTOR,
    weekly_audit=True,
)
INSIGHTS = windowed_source(
    "meta_ads_insights",
    "hourly",
    "The first day of daily ad insights, partitioned at midnight in the "
    "client's reporting time zone (each window reads every ad-account day it "
    "touches).",
    connector=CONNECTOR,
)
BREAKDOWNS = windowed_source(
    "meta_ads_breakdowns",
    "daily",
    "The first day of breakdown ad insights, partitioned at midnight in the "
    "client's reporting time zone (each window reads every ad-account day it "
    "touches).",
    connector=CONNECTOR,
    weekly_audit=True,
)
HOURLY = windowed_source(
    "meta_ads_hourly",
    "hourly",
    "The first day of hourly ad insights, partitioned at midnight in the "
    "client's reporting time zone (each window reads every ad-account day it "
    "touches, within Meta's 390-day hourly retention window).",
    connector=CONNECTOR,
)

SOURCES: tuple[SourceDeclaration[object], ...] = (
    OBJECTS,
    INSIGHTS,
    BREAKDOWNS,
    HOURLY,
)
