"""DuckLake bucket connections cache immutable remote Parquet metadata and ranges."""

from pathlib import Path

import duckdb
import pytest

from analytics_transformations.ducklake_storage import Plugin


def test_bucket_connection_enables_remote_caches_for_cursors(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    uri = "s3://fixture/client/lake/"
    for name, value in {
        "DUCKLAKE_DATA_PATH": uri,
        "DUCKLAKE_S3_SETTINGS_PATH": str(tmp_path / "writer.json"),
        "DBT_ENV_SECRET_DUCKLAKE_ENDPOINT": "http://127.0.0.1:9000",
        "DBT_ENV_SECRET_DUCKLAKE_REGION": "us-east-1",
        "DBT_ENV_SECRET_DUCKLAKE_ACCESS_ID": "fixture-id",
        "DBT_ENV_SECRET_DUCKLAKE_KEY": "fixture-key",
    }.items():
        monkeypatch.setenv(name, value)

    conn = duckdb.connect(":memory:")
    try:
        Plugin("ducklake_storage", {}).configure_connection(conn)
        cursor = conn.cursor()
        row = cursor.execute(
            "SELECT current_setting('httpfs_connection_caching'),"
            " current_setting('enable_http_metadata_cache'),"
            " current_setting('parquet_metadata_cache'),"
            " current_setting('validate_external_file_cache')"
        ).fetchone()
    finally:
        conn.close()

    assert row == (True, True, True, "NO_VALIDATION")


def test_disk_connection_leaves_remote_cache_settings_untouched(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("DUCKLAKE_DATA_PATH", str(tmp_path / "lake"))
    monkeypatch.delenv("DUCKLAKE_S3_SETTINGS_PATH", raising=False)

    conn = duckdb.connect(":memory:")
    try:
        Plugin("ducklake_storage", {}).configure_connection(conn)
        row = conn.execute(
            "SELECT current_setting('parquet_metadata_cache'),"
            " current_setting('validate_external_file_cache')"
        ).fetchone()
    finally:
        conn.close()

    assert row == (False, "VALIDATE_ALL")
