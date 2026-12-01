"""Google Ads connector declaration for ingestion."""

from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.registry import (
    GOOGLE_TOKEN_HOST,
    Declared,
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


SOURCE = SourceDeclaration(
    name="google_ads",
    connector="google_ads",
    settings=SETTINGS,
    declared_columns=_declared,
)
