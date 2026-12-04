"""TikTok Ads connector declaration for ingestion."""

from collections.abc import Mapping

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.schema import text_columns
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    DIGITS_PATTERN,
    Declared,
    ScheduleDescriptions,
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
    from analytics_ingestion.tiktok_ads import source as tiktok_ads

    return {
        **{
            table: text_columns(fields, (tiktok_ads.ENTITY_KEYS[table],))
            for table, fields in tiktok_ads.ENTITY_FIELDS.items()
        },
        "ad_daily_report": text_columns(
            tiktok_ads.REPORT_FIELDS, ("ad_id", "stat_time_day")
        ),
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
    schedule_descriptions=ScheduleDescriptions(
        narrow_refresh="Read today's TikTok Ads entities and daily report stats.",
        refresh="Reload TikTok Ads entities and reread the last 7 days.",
        daily_audit=(
            "Reload TikTok Ads entities and reread the last 7 days once a day."
        ),
    ),
)
