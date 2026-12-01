"""Google Sheets connector declaration for ingestion."""

from analytics_ingestion.kit.settings_file import SettingsFile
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

SOURCE = SourceDeclaration(
    name="google_sheets",
    connector="google_sheets",
    settings=SETTINGS,
    declared_columns=None,
)
