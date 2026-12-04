"""Impact Radius connector declaration for ingestion."""

from collections.abc import Mapping

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    DIGITS_PATTERN,
    ScheduleDescriptions,
    SourceDeclaration,
)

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


def _loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.impact_radius.source import windowed

    return windowed()


SOURCE = SourceDeclaration(
    name="impact_radius",
    connector="impact_radius",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=None,
    incremental=True,
    schedule_descriptions=ScheduleDescriptions(
        narrow_refresh="Incrementally load today's action updates since the last read.",
        refresh="Reread today and yesterday of Impact actions.",
        daily_audit="Reread today and yesterday of Impact actions once a day.",
    ),
)
