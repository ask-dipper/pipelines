"""Google Ads connector declaration for ingestion."""

from collections.abc import Mapping

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    GOOGLE_TOKEN_HOST,
    Declared,
    ScheduleDescriptions,
    SourceDeclaration,
    google_service_account,
)

_ADS_ACCOUNT = r"[0-9]{10}"
_ADS_RULE = "the 10-digit account ID without dashes"

SETTINGS = SettingsFile(
    "google_ads",
    ("googleads.googleapis.com", GOOGLE_TOKEN_HOST),
    (
        Field(
            "customer_id",
            "Account ID",
            "The Ads account to load, 10 digits without dashes.",
            secret=False,
            pattern=_ADS_ACCOUNT,
            rule=_ADS_RULE,
        ),
        Field(
            "login_customer_id",
            "Manager account ID",
            "The manager account the service account signs in through, when it "
            "reaches the account that way. 10 digits without dashes.",
            secret=False,
            required=False,
            pattern=_ADS_ACCOUNT,
            rule=_ADS_RULE,
        ),
        google_service_account("the Ads account"),
    ),
)


def _declared() -> Declared:
    from analytics_ingestion.google_ads import source as google_ads

    return {
        name: {**google_ads.CUSTOMER_COLUMN, **google_ads.columns(table)}
        for name, table in {**google_ads.ENTITIES, **google_ads.REPORTS}.items()
    }


def _loader(
    config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.google_ads.source import windowed

    return windowed(config.reporting_time_zone)


SOURCE = SourceDeclaration(
    name="google_ads",
    connector="google_ads",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=_declared,
    rerun_days=30,
    schedule_descriptions=ScheduleDescriptions(
        narrow_refresh="Read today's Google Ads entities and report stats.",
        refresh="Reload Google Ads entities and reread the last 30 days.",
        daily_audit=(
            "Reload Google Ads entities and reread the last 30 days once a day."
        ),
    ),
)
