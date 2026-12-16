"""DuckLake bucket connections cache immutable remote Parquet metadata and ranges."""

import os
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import duckdb
import pytest
from analytics_client_config import ducklake_cache

from analytics_transformations.ducklake_storage import Plugin


@pytest.fixture
def bucket(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    root = tmp_path / "cache"
    monkeypatch.setattr(ducklake_cache, "CACHE_ROOT", root)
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
    return root


def _directory() -> Path:
    with duckdb.connect() as conn:
        Plugin("ducklake_storage", {}).configure_connection(conn)
        row = (
            conn.cursor()
            .execute("select current_setting('cache_httpfs_cache_directory')")
            .fetchone()
        )
    assert row is not None and isinstance(row[0], str)
    return Path(row[0])


def test_new_connections_share_only_the_same_lakes_blocks(
    bucket: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    first = _directory()
    assert first.parent == bucket and first.is_dir()
    assert _directory() == first
    monkeypatch.setenv("DUCKLAKE_DATA_PATH", "s3://fixture/another/lake/")
    other = _directory()
    monkeypatch.setenv("DBT_ENV_SECRET_DUCKLAKE_ENDPOINT", "http://localhost:9000")
    third = _directory()
    monkeypatch.setenv("DBT_ENV_SECRET_DUCKLAKE_ACCESS_ID", "rotated")
    assert len({first, other, third, _directory()}) == 4
    assert "fixture" not in first.name


@pytest.mark.usefixtures("bucket")
@pytest.mark.parametrize(("used", "available", "floor"), [(55, 40, 37), (93, 2, 10)])
def test_cache_budget_never_spends_the_filesystems_reserved_space(
    used: int, available: int, floor: int
) -> None:
    # A 100 GiB disk reserves 5 GiB for root. cache_httpfs counts that as
    # free space, but the unprivileged dbt process cannot spend it.
    gib = 1024**3
    disk = SimpleNamespace(total=100 * gib, used=used * gib, free=available * gib)
    with patch("shutil.disk_usage", return_value=disk), duckdb.connect() as conn:
        Plugin("ducklake_storage", {}).configure_connection(conn)
        row = conn.execute(
            "SELECT current_setting('cache_httpfs_min_disk_bytes_for_cache')"
        ).fetchone()
        assert row == (floor * gib,)


def test_full_cache_makes_room_for_new_loads(
    bucket: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A rotated key and the current writer share one budget, not one per key.
    cold = _directory() / f"{'a' * 64}-ducklake-deadbeef.parquet-0-8192"
    _ = cold.write_bytes(b"a" * 8192)
    earlier = time.time() - 7200
    os.utime(cold, (earlier, earlier))
    monkeypatch.setenv("DBT_ENV_SECRET_DUCKLAKE_ACCESS_ID", "rotated")
    hot = _directory() / f"{'b' * 64}-ducklake-feedface-delete.parquet-0-8192"
    _ = hot.write_bytes(b"b" * 8192)
    used = (cold.stat().st_blocks + hot.stat().st_blocks) * 512
    monkeypatch.setattr(ducklake_cache, "CACHE_BYTES", used)

    assert _directory().parent == bucket
    assert not cold.exists() and hot.exists()


def test_cache_expires_only_its_own_blocks(bucket: Path) -> None:
    folder = _directory()
    old = folder / f"{'a' * 64}-ducklake-deadbeef.parquet-0-8"
    unrelated = folder / "notes-ducklake-report.parquet-2026-archive"
    for path in (old, unrelated):
        path.touch()
        os.utime(path, (1, 1))
    new = folder / f"{'b' * 64}-ducklake-feedface.parquet-0-8"
    new.touch()
    other = folder / f"{'c' * 64}-ducklake-aaa.parquet-0-8"
    other.mkdir()
    os.utime(other, (1, 1))
    link = folder / f"{'d' * 64}-ducklake-bbb.parquet-0-8"
    link.symlink_to(unrelated)

    assert _directory().parent == bucket
    assert not old.exists() and new.exists() and unrelated.exists()
    assert other.is_dir() and link.is_symlink()


def test_unavailable_cache_does_not_prevent_bucket_access(bucket: Path) -> None:
    _ = bucket.write_text("not a directory")
    with duckdb.connect() as conn:
        Plugin("ducklake_storage", {}).configure_connection(conn)
        row = conn.execute(
            "select loaded from duckdb_extensions() where extension_name='cache_httpfs'"
        ).fetchone()
        assert row == (False,)
        assert conn.execute(
            "select count(*) from duckdb_secrets() where type='s3'"
        ).fetchone() == (1,)


@pytest.mark.usefixtures("bucket")
def test_bucket_connection_enables_remote_caches_for_cursors() -> None:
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
