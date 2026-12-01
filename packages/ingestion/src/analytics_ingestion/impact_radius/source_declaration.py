"""Impact Radius connector declaration for ingestion."""

from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.registry import DIGITS_PATTERN, SourceDeclaration

SETTINGS = SettingsFile(
    "impact_radius",
    ("api.impact.com",),
    (
        Field(
            "account_sid",
            "Account SID",
            "The advertiser account SID, from Settings > API.",
            secret=False,
        ),
        Field("auth_token", "Auth token", "The account's API auth token."),
        Field(
            "campaign_id",
            "Campaign ID",
            "The numeric ID of the campaign (program) to load actions for.",
            secret=False,
            pattern=DIGITS_PATTERN,
            rule="a numeric string",
        ),
    ),
)

SOURCE = SourceDeclaration(
    name="impact_radius",
    connector="impact_radius",
    settings=SETTINGS,
    declared_columns=None,
)
