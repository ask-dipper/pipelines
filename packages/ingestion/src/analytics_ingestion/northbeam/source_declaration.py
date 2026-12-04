"""Northbeam connector declaration for ingestion."""

from collections.abc import Mapping

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    Declared,
    ScheduleDescriptions,
    SourceDeclaration,
)

SETTINGS = SettingsFile(
    "northbeam",
    ("api.northbeam.io", "storage.googleapis.com"),
    (
        Field("api_key", "API key", "A Northbeam API key, from Settings > API Keys."),
        Field(
            "client_id",
            "Client ID",
            "The account's Data-Client-ID, shown beside the API key.",
        ),
    ),
)


def _declared() -> Declared:
    from analytics_ingestion.northbeam import source as northbeam

    return {
        northbeam.SALES: columns(northbeam.SALES_FIELDS, northbeam.SALES_KEY),
    }


def _loader(
    config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.northbeam.source import windowed

    return windowed(config.reporting_time_zone)


SOURCE = SourceDeclaration(
    name="northbeam",
    connector="northbeam",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=_declared,
    rerun_days=7,
    weekly_rereads={"sales": 36},
    schedule_descriptions=ScheduleDescriptions(
        refresh="Read today and the last 7 days of Northbeam attributed sales.",
        weekly_audit="Reread the last 36 days of Northbeam sales every Sunday.",
    ),
)
