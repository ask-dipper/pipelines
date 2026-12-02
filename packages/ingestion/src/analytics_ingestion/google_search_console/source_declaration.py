"""Google Search Console connector declaration for ingestion."""

from collections.abc import Mapping

from analytics_client_config import ClientConfig

from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import Field, SettingsFile
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    GOOGLE_TOKEN_HOST,
    Declared,
    SourceDeclaration,
    google_service_account,
)

SETTINGS = SettingsFile(
    "google_search_console",
    ("www.googleapis.com", GOOGLE_TOKEN_HOST),
    (
        Field(
            "site_url",
            "Property",
            "The Search Console property: sc-domain:example.com for a domain "
            "property, or a URL prefix ending in /, such as https://www.example.com/.",
            secret=False,
            pattern=r"sc-domain:[a-z0-9.-]+|https?://\S+/",
            rule="sc-domain:<domain> or a URL prefix ending in /",
        ),
        google_service_account("the property, added as a user in Search Console"),
    ),
)


def _declared() -> Declared:
    from analytics_ingestion.google_search_console import source as search_console

    return {
        **{
            table: search_console.column_hints(table)
            for table in search_console.WINDOWED
        },
        search_console.SITEMAPS: columns(
            search_console.SITEMAP, search_console.SITEMAP_KEY
        ),
    }


def _loader(
    _config: ClientConfig, _env: Mapping[str, str], _connection: str | None
) -> WindowedSource:
    from analytics_ingestion.google_search_console.source import windowed

    return windowed()


SOURCE = SourceDeclaration(
    name="google_search_console",
    connector="google_search_console",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=_declared,
    rerun_days=4,
)
