"""Configure dlt's session-scoped S3 secret before it attaches the catalog."""

from pathlib import Path
from typing import override

import duckdb
from analytics_client_config.ducklake_cache import BucketCache
from analytics_client_config.ducklake_storage import (
    URL_STYLE,
    Bucket,
    read_settings,
)
from dlt.common.configuration.specs.aws_credentials import AwsCredentials
from dlt.common.destination import DestinationCapabilitiesContext
from dlt.common.schema import Schema
from dlt.common.storages.configuration import FilesystemConfiguration
from dlt.destinations import ducklake
from dlt.destinations.impl.ducklake.configuration import DuckLakeClientConfiguration
from dlt.destinations.impl.ducklake.ducklake import DuckLakeClient
from dlt.destinations.impl.ducklake.sql_client import DuckLakeSqlClient


def dlt_storage(location: Path | Bucket) -> str | FilesystemConfiguration:
    if isinstance(location, Path):
        return location.as_uri()
    settings = read_settings(location)
    credentials = AwsCredentials()
    credentials.aws_access_key_id = settings.access_key_id
    credentials.aws_secret_access_key = settings.secret_access_key
    credentials.endpoint_url = settings.endpoint_url
    credentials.region_name = settings.region
    credentials.s3_url_style = URL_STYLE
    return FilesystemConfiguration(
        bucket_url=location.uri, credentials=credentials.resolve()
    )


def _redact_http(error: Exception) -> None:
    """httpfs may echo the endpoint, region and access id from a 403 response."""
    if isinstance(error, duckdb.Error) and (
        isinstance(error, duckdb.HTTPException)
        or "http" in str(error).lower()
        or "Invalid Access Key" in str(error)
    ):
        error.args = (
            "Object storage request failed. Check writer settings and permissions.",
        )


class _BucketSqlClient(DuckLakeSqlClient):
    @classmethod
    @override
    def _make_database_exception(cls, ex: Exception) -> Exception:
        # dlt chains the original exception when classifying a query failure.
        _redact_http(ex)
        return super()._make_database_exception(ex)

    @override
    def open_connection(self) -> duckdb.DuckDBPyConnection:
        try:
            conn = super().open_connection()
            storage = self.credentials.storage
            writer = storage.credentials
            # Use the credentials dlt attached, never reread a rotated settings file.
            if (
                isinstance(writer, AwsCredentials)
                and writer.endpoint_url
                and writer.region_name
            ):
                BucketCache(
                    storage.bucket_url,
                    writer.endpoint_url,
                    writer.region_name,
                    writer.aws_access_key_id,
                ).configure(conn, duckdb.Error)
            return conn
        except duckdb.Error as error:
            _redact_http(error)
            raise


class _BucketClient(DuckLakeClient):
    def __init__(
        self,
        schema: Schema,
        config: DuckLakeClientConfiguration,
        capabilities: DestinationCapabilitiesContext,
    ) -> None:
        super().__init__(schema, config, capabilities)
        self.sql_client = _BucketSqlClient(
            dataset_name=config.normalize_dataset_name(schema),
            staging_dataset_name=config.normalize_staging_dataset_name(schema),
            credentials=config.credentials,
            capabilities=capabilities,
            override_data_path=config.override_data_path,
            automatic_migration=config.automatic_migration,
        )


class BucketDestination(ducklake):
    @property
    @override
    def destination_type(self) -> str:
        # dlt persists this identity with its incremental state.
        return "dlt.destinations.ducklake"

    @property
    @override
    def client_class(self) -> type[DuckLakeClient]:
        return _BucketClient
