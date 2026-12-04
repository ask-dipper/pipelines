"""Gorgias connector declaration for ingestion."""

from collections.abc import Mapping

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    Declared,
    ScheduleDescriptions,
    SourceDeclaration,
)

SETTINGS = SettingsFile(
    "gorgias",
    ("{domain}",),
    (
        Field(
            "domain",
            "Helpdesk domain",
            "The helpdesk's gorgias.com domain, such as example.gorgias.com.",
            secret=False,
            pattern=r"[a-z0-9][a-z0-9-]*\.gorgias\.com",
            rule="<account>.gorgias.com",
        ),
        Field(
            "email",
            "Account email",
            "The email address of the Gorgias user the API key belongs to.",
            secret=False,
        ),
        Field(
            "api_key",
            "API key",
            "A REST API key, from Settings > REST API in Gorgias.",
        ),
    ),
)


def _declared() -> Declared:
    from analytics_ingestion.gorgias import tables as gorgias_tables

    return {name: table.columns() for name, table in gorgias_tables.TABLES.items()}


def _loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.gorgias.source import GORGIAS

    return GORGIAS


SOURCE = SourceDeclaration(
    name="gorgias",
    connector="gorgias",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=_declared,
    incremental=True,
    schedule_descriptions=ScheduleDescriptions(
        narrow_refresh=(
            "Incrementally load today's Gorgias ticket updates since the last read."
        ),
        refresh="Reload Gorgias reference tables and reread today and yesterday.",
        daily_audit=(
            "Reload Gorgias reference tables and reread today and yesterday once a day."
        ),
    ),
)
