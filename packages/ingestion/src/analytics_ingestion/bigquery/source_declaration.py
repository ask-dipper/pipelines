"""BigQuery connector declaration for ingestion."""

from analytics_ingestion.kit.settings_file import SettingsFile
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

SOURCE = SourceDeclaration(
    name="bigquery",
    connector="bigquery",
    settings=SETTINGS,
    declared_columns=None,
)
