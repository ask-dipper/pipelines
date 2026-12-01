"""Roster connector declaration for ingestion."""

from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.registry import Declared, SourceDeclaration

SETTINGS = SettingsFile(
    "roster",
    ("api.getroster.com",),
    (Field("api_token", "API token", "A Roster API token."),),
)


def _declared() -> Declared:
    from analytics_ingestion.roster import tables as roster_tables

    return {name: table.columns() for name, table in roster_tables.TABLES.items()}


SOURCE = SourceDeclaration(
    name="roster",
    connector="roster",
    settings=SETTINGS,
    declared_columns=_declared,
)
