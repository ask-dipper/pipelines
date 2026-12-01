"""Northbeam connector declaration for ingestion."""

from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.registry import Declared, SourceDeclaration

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


SOURCE = SourceDeclaration(
    name="northbeam",
    connector="northbeam",
    settings=SETTINGS,
    declared_columns=_declared,
)
