"""One disposable DuckLake block cache for the stack's loaders and dbt."""

import hashlib
import logging
import os
import re
import shutil
import tempfile
import time
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from analytics_client_config.ducklake_storage import BUCKET_READ_SETTINGS

# The client's working volume is private to this stack, not part of a backup.
CACHE_ROOT = Path("/var/lib/analytics/working/ducklake-cache")
CACHE_BYTES = 8 * 1024**3
DAY = 24 * 60 * 60


_BLOCK = re.compile(
    r"[0-9a-f]{64}-ducklake-[0-9a-f-]+(?:-delete)?\.parquet-[0-9]+-[0-9]+"
)


def _blocks(folder: str, cutoff: float) -> Iterator[tuple[float, str, int]]:
    # dlt opens many connections per load. Directory entries let us check file
    # types without another stat for each block or following directory links.
    with os.scandir(folder) as blocks:
        for block in blocks:
            if not block.is_file(follow_symlinks=False) or not _BLOCK.fullmatch(
                block.name
            ):
                continue
            try:
                info = block.stat(follow_symlinks=False)
                if info.st_mtime < cutoff:
                    os.unlink(block.path)
                else:
                    yield info.st_mtime, block.path, info.st_blocks * 512
            except FileNotFoundError:
                continue  # Another connection evicted it.


def _reserve() -> int:
    """Express the shared budget as cache_httpfs's free-space floor. Count
    all identities, including blocks left by a move or a key rotation."""
    cutoff = time.time() - DAY
    with os.scandir(CACHE_ROOT) as folders:
        blocks = [
            block
            for folder in folders
            if folder.is_dir(follow_symlinks=False)
            for block in _blocks(folder.path, cutoff)
        ]
    used = sum(size for _, _, size in blocks)
    if used >= CACHE_BYTES:
        # Free a batch so each new connection need not evict one more block.
        for _, path, size in sorted(blocks):
            Path(path).unlink(missing_ok=True)
            used -= size
            if used <= CACHE_BYTES * 9 // 10:
                break
    disk = shutil.disk_usage(CACHE_ROOT)
    # cache_httpfs uses all free blocks (f_bfree). Our allowance must come
    # only from space available to this unprivileged user (f_bavail).
    allowance = min(CACHE_BYTES - used, disk.free - disk.total // 20)
    return disk.total - disk.used - allowance


class _Connection(Protocol):
    def execute(self, query: str, parameters: object = None, /) -> object: ...


@dataclass(frozen=True, repr=False)
class BucketCache:
    """Identify the bucket with the same credentials snapshot as the connection."""

    uri: str
    endpoint: str
    region: str
    access_id: str

    def _folder(self) -> Path:
        identity = "\0".join(
            (
                os.environ.get("ANALYTICS_ENVIRONMENT", ""),
                self.endpoint,
                self.region,
                self.access_id,
                self.uri,
            )
        )
        return CACHE_ROOT / hashlib.sha256(identity.encode()).hexdigest()

    def configure(self, conn: _Connection, db_error: type[Exception]) -> None:
        """Cache immutable Parquet blocks, never listings or arbitrary URLs.
        Only the two adapters depend on DuckDB and supply its exception type."""
        for setting, value in BUCKET_READ_SETTINGS:
            _ = conn.execute(f"SET GLOBAL {setting} = {value}")
        folder = self._folder()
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
            _ = conn.execute(
                "SET GLOBAL cache_httpfs_cache_directory = ?", [str(folder)]
            )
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
                re.escape(self.uri)
                + r"(?:[^/?#]+/)*ducklake-[0-9a-f-]+(?:-delete)?\.parquet$"
            )
            _ = conn.execute(
                "SELECT cache_httpfs_add_exclusion_regex(?)", [f"^(?!{parquet}).*"]
            )
            _ = conn.execute("SET GLOBAL cache_httpfs_type = 'on_disk'")
        except (OSError, db_error):
            logging.getLogger(__name__).warning(
                "Local DuckLake cache unavailable; reading from the bucket"
            )
