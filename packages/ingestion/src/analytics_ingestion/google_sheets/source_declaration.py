"""Google Sheets connector declaration for ingestion."""

from collections.abc import Mapping
from datetime import date

from analytics_client_config import ClientConfig
from analytics_client_config.sources import google_sheets as google_sheets_config

from analytics_ingestion.kit.settings_file import SettingsFile
from analytics_ingestion.kit.sql import dataset_name as sql_dataset
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    GOOGLE_TOKEN_HOST,
    SourceDeclaration,
    google_service_account,
)

# One file per connection: google_sheets_<connection>.json.
SETTINGS = SettingsFile(
    "google_sheets_<connection>",
    ("sheets.googleapis.com", GOOGLE_TOKEN_HOST),
    (google_service_account("the spreadsheets, shared with its email address"),),
)


def _loader(
    config: ClientConfig, _env: Mapping[str, str], connection: str | None
) -> WindowedSource:
    from analytics_ingestion.google_sheets.source import snapshot

    assert connection is not None
    listed = config.sources.connections_of(google_sheets_config.SOURCE)[connection]
    return snapshot(
        connection, tuple(listed.tables.values()), config.reporting_time_zone
    )


def _dataset(_env: Mapping[str, str], connection: str | None) -> str:
    assert connection is not None
    return sql_dataset(connection)


SOURCE = SourceDeclaration(
    name="google_sheets",
    connector="google_sheets",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=None,
    dataset=_dataset,
    first_day_override=date(1970, 1, 1),
    lists_tables=True,
)
