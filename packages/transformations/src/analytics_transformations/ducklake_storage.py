"""Install a temporary, prefix-scoped secret before dbt-duckdb attaches the lake."""

import os
from typing import override

from analytics_client_config.ducklake_cache import BucketCache
from analytics_client_config.ducklake_storage import URL_STYLE, Bucket, storage_location
from dbt.adapters.duckdb.plugins import BasePlugin
from duckdb import DuckDBPyConnection, Error


class Plugin(BasePlugin):
    @override
    def configure_connection(self, conn: DuckDBPyConnection) -> None:
        location = storage_location(os.environ)
        if isinstance(location, Bucket):
            # Use the credential snapshot analytics-dbt registered with dbt's
            # scrubber. A key rotated mid-build takes effect on the next run.
            endpoint = os.environ["DBT_ENV_SECRET_DUCKLAKE_ENDPOINT"]
            region = os.environ["DBT_ENV_SECRET_DUCKLAKE_REGION"]
            access_id = os.environ["DBT_ENV_SECRET_DUCKLAKE_ACCESS_ID"]
            scheme, _, host = endpoint.partition("://")
            _ = conn.execute(
                "CREATE OR REPLACE TEMPORARY SECRET pipelines_lake "
                "(TYPE S3, KEY_ID ?, SECRET ?, REGION ?, ENDPOINT ?, "
                f"URL_STYLE '{URL_STYLE}', USE_SSL ?, SCOPE ?)",
                [
                    access_id,
                    os.environ["DBT_ENV_SECRET_DUCKLAKE_KEY"],
                    region,
                    host,
                    scheme == "https",
                    location.uri,
                ],
            )
            cache = BucketCache(location.uri, endpoint, region, access_id)
            cache.configure(conn, Error)
