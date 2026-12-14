"""Install a temporary, prefix-scoped secret before dbt-duckdb attaches the lake."""

import os
from typing import override

from analytics_client_config.ducklake_storage import (
    BUCKET_READ_SETTINGS,
    URL_STYLE,
    Bucket,
    storage_location,
)
from dbt.adapters.duckdb.plugins import BasePlugin
from duckdb import DuckDBPyConnection


class Plugin(BasePlugin):
    @override
    def configure_connection(self, conn: DuckDBPyConnection) -> None:
        location = storage_location(os.environ)
        if isinstance(location, Bucket):
            # Use the credential snapshot analytics-dbt registered with dbt's
            # scrubber. A key rotated mid-build takes effect on the next run.
            endpoint = os.environ["DBT_ENV_SECRET_DUCKLAKE_ENDPOINT"]
            scheme, _, host = endpoint.partition("://")
            _ = conn.execute(
                "CREATE OR REPLACE TEMPORARY SECRET pipelines_lake "
                "(TYPE S3, KEY_ID ?, SECRET ?, REGION ?, ENDPOINT ?, "
                f"URL_STYLE '{URL_STYLE}', USE_SSL ?, SCOPE ?)",
                [
                    os.environ["DBT_ENV_SECRET_DUCKLAKE_ACCESS_ID"],
                    os.environ["DBT_ENV_SECRET_DUCKLAKE_KEY"],
                    os.environ["DBT_ENV_SECRET_DUCKLAKE_REGION"],
                    host,
                    scheme == "https",
                    location.uri,
                ],
            )
            for setting, value in BUCKET_READ_SETTINGS:
                _ = conn.execute(f"SET GLOBAL {setting} = {value}")
