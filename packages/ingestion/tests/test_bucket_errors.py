"""A real httpfs failure must stay redacted through dlt's exception chain."""

import json
import traceback
from pathlib import Path

import dlt
import pytest
from analytics_client_config import ducklake_cache
from analytics_client_config.ducklake_storage import Bucket
from dlt.destinations.exceptions import DatabaseException
from dlt.destinations.impl.ducklake.configuration import DuckLakeCredentials

from analytics_ingestion.kit.ducklake_storage import BucketDestination, dlt_storage


def test_unreachable_endpoint_stays_out_of_dlt_errors(tmp_path: Path) -> None:
    settings = {
        "endpoint_url": "http://127.0.0.1:1",
        "region": "region-sentinel",
        "access_key_id": "id-sentinel",
        "secret_access_key": "key-sentinel",
    }
    file = tmp_path / "settings.json"
    _ = file.write_text(json.dumps(settings))
    uri = "s3://fixture/test/"
    credentials = DuckLakeCredentials(
        ducklake_name="lake",
        catalog=f"duckdb:///{tmp_path / 'catalog.db'}",
        storage=dlt_storage(Bucket(uri, file)),
    )
    destination = BucketDestination(credentials=credentials)
    with (
        dlt.dataset(destination, "raw").sql_client as client,
        pytest.raises(DatabaseException) as error,
    ):
        _ = client.execute_sql(
            "select * from read_parquet(%s)", uri + "missing.parquet"
        )
    trace = "".join(traceback.format_exception(error.value))
    assert "Object storage request failed" in trace
    for value in [*settings.values(), settings["endpoint_url"].partition("://")[2]]:
        assert value not in trace


def test_bucket_destination_enables_remote_caches(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    cache = tmp_path / "cache"
    monkeypatch.setattr(ducklake_cache, "CACHE_ROOT", cache)
    settings = {
        "endpoint_url": "http://127.0.0.1:9000",
        "region": "us-east-1",
        "access_key_id": "fixture-id",
        "secret_access_key": "fixture-key",
    }
    file = tmp_path / "settings.json"
    _ = file.write_text(json.dumps(settings))
    credentials = DuckLakeCredentials(
        ducklake_name="lake",
        catalog=f"duckdb:///{tmp_path / 'catalog.db'}",
        storage=dlt_storage(Bucket("s3://fixture/test/", file)),
    )
    destination = BucketDestination(credentials=credentials)
    with dlt.dataset(destination, "raw").sql_client as client:
        rows = client.execute_sql(
            "select current_setting('httpfs_connection_caching'),"
            " current_setting('enable_http_metadata_cache'),"
            " current_setting('parquet_metadata_cache'),"
            " current_setting('validate_external_file_cache')"
        )
        assert client.execute_sql(
            "select current_setting('cache_httpfs_type'),"
            " current_setting('cache_httpfs_enable_glob_cache')"
        ) == [("on_disk", False)]
    assert rows == [(True, True, True, "NO_VALIDATION")]
    (folder,) = cache.iterdir()
    assert folder.is_dir() and not any(
        value in folder.name for value in settings.values()
    )

    # Unavailable local storage must not prevent the writer from attaching.
    monkeypatch.setattr(ducklake_cache, "CACHE_ROOT", file)
    with dlt.dataset(destination, "raw").sql_client as client:
        assert client.execute_sql(
            "select loaded from duckdb_extensions() where extension_name='cache_httpfs'"
        ) == [(False,)]
        assert client.execute_sql("select current_database()") == [("lake",)]
