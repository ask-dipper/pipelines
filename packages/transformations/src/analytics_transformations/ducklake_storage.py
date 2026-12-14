"""Install a temporary, prefix-scoped secret before dbt-duckdb attaches the lake."""

import hashlib
import logging
import os
import re
import shutil
import tempfile
import time
from pathlib import Path
from typing import override

from analytics_client_config.ducklake_storage import (
    BUCKET_READ_SETTINGS,
    URL_STYLE,
    Bucket,
    storage_location,
)
from dbt.adapters.duckdb.plugins import BasePlugin
from duckdb import DuckDBPyConnection, IOException

# The client's working volume is private to this stack, not part of a backup.
CACHE_ROOT = Path("/var/lib/analytics/working/ducklake-cache")
CACHE_BYTES = 8 * 1024**3
DAY = 24 * 60 * 60


def _reserve() -> int:
    """Express the shared budget as cache_httpfs's free-space floor. Count
    all identities, including blocks left by a move or a key rotation."""
    cutoff = time.time() - DAY
    used = 0
    for block in CACHE_ROOT.glob("*/*-ducklake-*.parquet-*-*"):
        if block.parent.is_symlink() or block.is_symlink():
            continue
        try:
            info = block.stat()
            if info.st_mtime < cutoff:
                block.unlink()
            else:
                used += info.st_blocks * 512
        except FileNotFoundError:
            continue  # A concurrent build or check evicted it.
    disk = shutil.disk_usage(CACHE_ROOT)
    # cache_httpfs uses all free blocks (f_bfree). Our allowance must come
    # only from space available to this unprivileged user (f_bavail).
    allowance = min(CACHE_BYTES - used, disk.free - disk.total // 20)
    return disk.total - disk.used - allowance


def _cache_folder(uri: str, endpoint: str) -> Path:
    identity = "\0".join(
        (
            os.environ.get("ANALYTICS_ENVIRONMENT", ""),
            endpoint,
            os.environ["DBT_ENV_SECRET_DUCKLAKE_REGION"],
            os.environ["DBT_ENV_SECRET_DUCKLAKE_ACCESS_ID"],
            uri,
        )
    )
    return CACHE_ROOT / hashlib.sha256(identity.encode()).hexdigest()


def _cache(conn: DuckDBPyConnection, uri: str, endpoint: str) -> None:
    """Reuse immutable DuckLake blocks across processes, never the catalog,
    directory listings, or arbitrary URLs a client model might also read."""
    folder = _cache_folder(uri, endpoint)
    try:
        if (
            not CACHE_ROOT.parent.is_dir()
            or CACHE_ROOT.is_symlink()
            or folder.is_symlink()
        ):
            return
        CACHE_ROOT.mkdir(mode=0o700, exist_ok=True)
        folder.mkdir(mode=0o700, exist_ok=True)
        with tempfile.TemporaryFile(dir=folder):
            reserve = _reserve()
        _ = conn.execute("LOAD cache_httpfs")
        _ = conn.execute("SET GLOBAL cache_httpfs_type = 'noop'")
        _ = conn.execute("SET GLOBAL cache_httpfs_cache_directory = ?", [str(folder)])
        _ = conn.execute(
            "SET GLOBAL cache_httpfs_min_disk_bytes_for_cache = ?", [reserve]
        )
        # Use the OS page cache rather than another 128 MiB outside DuckDB's limit.
        _ = conn.execute(
            "SET GLOBAL cache_httpfs_disk_cache_reader_enable_memory_cache = false"
        )
        _ = conn.execute("SET GLOBAL cache_httpfs_enable_glob_cache = false")
        _ = conn.execute("SET GLOBAL cache_httpfs_enable_cache_validation = true")
        _ = conn.execute("SET GLOBAL cache_httpfs_max_fanout_subrequest = 4")
        parquet = (
            re.escape(uri) + r"(?:[^/?#]+/)*ducklake-[0-9a-f-]+(?:-delete)?\.parquet$"
        )
        _ = conn.execute(
            "SELECT cache_httpfs_add_exclusion_regex(?)", [f"^(?!{parquet}).*"]
        )
        _ = conn.execute("SET GLOBAL cache_httpfs_type = 'on_disk'")
    except (OSError, IOException):
        logging.getLogger(__name__).warning(
            "Local DuckLake cache unavailable; reading from the bucket"
        )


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
            _cache(conn, location.uri, endpoint)
