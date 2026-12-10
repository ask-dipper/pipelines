"""Roster connector declaration for ingestion."""

from collections.abc import Mapping
from datetime import timedelta

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import Declared, SourceDeclaration

SETTINGS = SettingsFile(
    "roster",
    ("api.getroster.com",),
    (Field("api_token", "API token", "A Roster API token."),),
)


def _declared() -> Declared:
    from analytics_ingestion.roster import tables as roster_tables

    return {
        name: listing.spec.columns() for name, listing in roster_tables.LISTINGS.items()
    }


def _loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.roster.source import ROSTER

    return ROSTER


SOURCE = SourceDeclaration(
    name="roster",
    connector="roster",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=_declared,
    days_per_run=3,
    max_runtime=timedelta(hours=2),
    incremental=True,
)
