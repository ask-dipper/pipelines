"""GA4 connector declaration for ingestion."""

from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.registry import (
    DIGITS_PATTERN,
    GOOGLE_TOKEN_HOST,
    SourceDeclaration,
    google_service_account,
)

SETTINGS = SettingsFile(
    "ga4",
    ("analyticsdata.googleapis.com", GOOGLE_TOKEN_HOST),
    (
        Field(
            "property_id",
            "Property ID",
            "The GA4 property's numeric ID, from Admin > Property details.",
            secret=False,
            pattern=DIGITS_PATTERN,
            rule="the numeric property ID, not a measurement ID such as G-XXXX",
        ),
        google_service_account("the property's reports"),
    ),
)

SOURCE = SourceDeclaration(
    name="ga4",
    connector="ga4",
    settings=SETTINGS,
    declared_columns=None,
)
