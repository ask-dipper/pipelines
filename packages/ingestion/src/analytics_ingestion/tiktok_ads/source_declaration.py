"""TikTok Ads connector declaration for ingestion."""

from collections.abc import Mapping

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.reads import Reads
from analytics_ingestion.kit.schema import text_columns
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    DIGITS_PATTERN,
    Declared,
    SourceDeclaration,
)

SETTINGS = SettingsFile(
    "tiktok_ads",
    ("business-api.tiktok.com",),
    (
        Field(
            "access_token",
            "Access token",
            "A TikTok for Business access token that may read the advertiser.",
        ),
        Field(
            "advertiser_id",
            "Advertiser ID",
            "The numeric advertiser account ID.",
            secret=False,
            pattern=DIGITS_PATTERN,
            rule="a numeric string",
        ),
    ),
)


def _declared() -> Declared:
    from analytics_ingestion.tiktok_ads.listings import LISTINGS
    from analytics_ingestion.tiktok_ads.reports import REPORTS

    return {
        **{
            name: text_columns(listing.fields, (listing.key,))
            for name, listing in LISTINGS.items()
        },
        **{
            f"{name}__{child}": text_columns({"value": about})
            for name, listing in LISTINGS.items()
            for child, about in listing.lists.items()
        },
        **{
            name: text_columns(report.fields, report.key)
            for name, report in REPORTS.items()
        },
    }


def _loader(
    config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.tiktok_ads.source import windowed

    return windowed(config.reporting_time_zone)


SOURCE = SourceDeclaration(
    name="tiktok_ads",
    connector="tiktok_ads",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=_declared,
    rerun_days=7,
    # The audience reports split every ad's day several ways, so the hourly
    # refresh leaves them to the daily audit.
    reads=(
        Reads(
            frozenset(
                {
                    "ad_age_gender_daily_report",
                    "ad_platform_daily_report",
                    "ad_placement_daily_report",
                }
            ),
            "daily",
        ),
    ),
    rows="TikTok Ads report stats",
)
