"""Google Search Console settings: the dataset and the credentials.

The property and history start come from client.yaml; the service account key
is in google_search_console.json in the source settings folder.
"""

from __future__ import annotations

from collections.abc import Mapping

from google.auth.credentials import Credentials

from analytics_ingestion.kit.google import service_account_credentials
from analytics_ingestion.kit.settings_file import json_value
from analytics_ingestion.settings_forms import GOOGLE_SEARCH_CONSOLE

SOURCE = "google_search_console"
DATASET = "raw_google_search_console"
SCOPE = "https://www.googleapis.com/auth/webmasters.readonly"


def credentials(env: Mapping[str, str]) -> Credentials:
    """Read-only Search Console credentials from the service account key."""
    info = json_value(GOOGLE_SEARCH_CONSOLE.read(env), "service_account")
    return service_account_credentials(info, SCOPE, f"{SOURCE}.json service_account")
