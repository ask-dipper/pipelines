"""Rivo connector declaration for ingestion."""

from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.registry import Declared, SourceDeclaration

SETTINGS = SettingsFile(
    "rivo",
    ("developer-api.rivo.io",),
    (
        Field(
            "api_key",
            "REST API key",
            "The shop's Rivo REST API key, from Rivo's Integrations page.",
        ),
    ),
)


def _declared() -> Declared:
    from analytics_ingestion.rivo import tables as rivo_tables

    return {
        spec.name: columns(spec.fields, rivo_tables.KEY) for spec in rivo_tables.SPECS
    }


SOURCE = SourceDeclaration(
    name="rivo",
    connector="rivo",
    settings=SETTINGS,
    declared_columns=_declared,
)
