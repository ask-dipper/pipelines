"""BigQuery connector declaration for ingestion."""

from collections.abc import Mapping

from analytics_client_config import ClientConfig
from analytics_client_config.sources import bigquery as bigquery_config

from analytics_ingestion.kit.settings_file import SettingsFile
from analytics_ingestion.kit.sql import dataset_name as sql_dataset
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    GOOGLE_TOKEN_HOST,
    SourceDeclaration,
    google_service_account,
)

# One file per connection: bigquery_<connection>.json.
SETTINGS = SettingsFile(
    "bigquery_<connection>",
    ("bigquery.googleapis.com", GOOGLE_TOKEN_HOST),
    (google_service_account("the connection's dataset and run query jobs"),),
)


def _loader(
    config: ClientConfig, _env: Mapping[str, str], connection: str | None
) -> WindowedSource:
    from analytics_ingestion.bigquery.source import source

    assert connection is not None
    return source(
        connection, config.sources.connections_of(bigquery_config.SOURCE)[connection]
    )


def _dataset(_env: Mapping[str, str], connection: str | None) -> str:
    assert connection is not None
    return sql_dataset(connection)


SOURCE = SourceDeclaration(
    name="bigquery",
    connector="bigquery",
    settings=SETTINGS,
    loader=_loader,
    declared_columns=None,
    dataset=_dataset,
    lists_tables=True,
)
