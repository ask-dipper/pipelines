"""Keep a DuckLake's history to its time-travel window (ADR 0078, ADR 0090).

Every commit to a DuckLake adds a snapshot, and DuckLake keeps every snapshot,
and every file one reads, until it is told to expire them. ``maintain`` runs
DuckLake's own maintenance, in this order:

1. ``ducklake_expire_snapshots``: forget the snapshots older than the window in
   bounded batches, keeping the newest one at or before its start, which a read
   of the lake as it was then resolves to; the current snapshot is always newer.
   Batching keeps each Postgres transaction well below
   ``max_locks_per_transaction`` even after a backlog of thousands of
   inlined-data tables.
2. ``ducklake_cleanup_old_files``: delete the files scheduled for deletion
   more than the settle period ago, so no run still reading an expired
   snapshot loses a file under it.
3. ``ducklake_delete_orphaned_files``: delete files under the data path that
   no snapshot lists and that are older than the settle period, such as a
   failed write's. A younger file may be one a running load is about to
   commit.

On a Postgres catalog, ``vacuum_ducklake`` follows expiry with
``VACUUM (FULL, ANALYZE)`` (bounded by ``VACUUM_LOCK_TIMEOUT``, falling back to
non-blocking ``VACUUM ANALYZE``) on the core ``lake.ducklake_*`` tables so
sequential metadata scans stay small.
"""

import os
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Protocol

import dlt
import sqlalchemy as sa
from dlt.common.destination import TDestinationReferenceArg
from sqlalchemy.exc import OperationalError

from analytics_ingestion.kit.runtime import IDENTIFIER, LAKE, DuckLake

# Beyond the longest run limit: run monitoring stops a run past its limit
# within a minute, and a stopped run may still commit what it wrote.
MARGIN = timedelta(hours=1)
# Cap each expiry call so dropping inlined-data tables stays within Postgres's
# lock table budget even when expiring a large backlog.
EXPIRY_BATCH = 500
# Below this many expired snapshots, plain VACUUM ANALYZE is enough; above it,
# rewrite core catalog tables to reclaim heap bloat from sequential scans.
VACUUM_FULL_MIN_SNAPSHOTS = 100
VACUUM_LOCK_TIMEOUT = "15s"
# Core DuckLake catalog tables whose unindexed sequential scans suffer most
# from historical row bloat after large snapshot expirations.
CATALOG_TABLES: tuple[str, ...] = (
    "ducklake_view",
    "ducklake_file_column_stats",
    "ducklake_table_column_stats",
    "ducklake_column",
    "ducklake_snapshot",
    "ducklake_snapshot_changes",
    "ducklake_tag",
    "ducklake_data_file",
    "ducklake_delete_file",
    "ducklake_table",
    "ducklake_inlined_data_tables",
    "ducklake_files_scheduled_for_deletion",
)


class _SqlClient(Protocol):
    def execute_sql(self, sql: str) -> Sequence[Sequence[object]] | None: ...


class _DriverResult(Protocol):
    def fetchall(self) -> Sequence[Sequence[object]]: ...


class _DriverConnection(Protocol):
    def exec_driver_sql(self, statement: str) -> _DriverResult: ...


@dataclass(frozen=True)
class Maintained:
    """How many snapshots expired, and how many files each deletion removed."""

    snapshots: int
    files: int
    orphans: int


@dataclass(frozen=True)
class Vacuumed:
    """How many Postgres catalog tables were vacuumed full vs analyzed."""

    full: int
    analyzed: int


def _timestamp(moment: datetime) -> str:
    return f"TIMESTAMPTZ '{moment.isoformat()}'"


def settle_period(limits: Iterable[timedelta]) -> timedelta:
    """How old a file must be before maintenance deletes it: the longest of
    ``limits``, every limit a run may run under, plus ``MARGIN`` (ADR 0078)."""
    return max(limits) + MARGIN


def _batch_cutoffs(times: Sequence[datetime], batch_size: int) -> list[datetime]:
    if batch_size < 1:
        raise ValueError("batch_size must be at least 1")
    if len(times) <= 1:
        return []
    cutoffs = list(times[batch_size::batch_size])
    if not cutoffs or cutoffs[-1] != times[-1]:
        cutoffs.append(times[-1])
    return cutoffs


def expire_snapshots(
    client: _SqlClient,
    window: datetime,
    batch_size: int = EXPIRY_BATCH,
) -> int:
    """Expire every snapshot strictly older than the newest snapshot at or
    before ``window``, committing at most ``batch_size`` distinct timestamps
    per call."""
    rows = client.execute_sql(
        f"SELECT DISTINCT snapshot_time FROM ducklake_snapshots('{LAKE}') "
        f"WHERE snapshot_time <= {_timestamp(window)} ORDER BY snapshot_time"
    )
    times = [row[0] for row in rows or [] if isinstance(row[0], datetime)]
    expired = 0
    for cutoff in _batch_cutoffs(times, batch_size):
        done = client.execute_sql(
            f"CALL ducklake_expire_snapshots('{LAKE}', "
            f"older_than => {_timestamp(cutoff)})"
        )
        expired += len(done or [])
    return expired


def maintain(
    destination: TDestinationReferenceArg,
    time_travel_days: int,
    now: datetime,
    settle: timedelta,
) -> Maintained:
    """Expire the snapshots of the lake at ``destination`` older than
    ``time_travel_days`` before ``now``, then delete the files nothing has
    read or listed for ``settle``. ``now`` is timezone-aware."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    window = now - timedelta(days=time_travel_days)
    settled = _timestamp(now - settle)
    # The dataset is only where the client would make tables; this makes none.
    client = dlt.dataset(destination, "pipelines").sql_client
    with client:

        def call(function: str, older_than: str) -> int:
            rows: Sequence[Sequence[object]] | None = client.execute_sql(
                f"CALL {function}('{LAKE}', older_than => {older_than})"
            )
            return len(rows or [])

        return Maintained(
            snapshots=expire_snapshots(client, window),
            files=call("ducklake_cleanup_old_files", settled),
            orphans=call("ducklake_delete_orphaned_files", settled),
        )


def _vacuum_full_or_analyze(conn: _DriverConnection, table: str) -> bool:
    """Run ``VACUUM (FULL, ANALYZE)`` bounded by ``VACUUM_LOCK_TIMEOUT``; fall
    back to non-blocking ``VACUUM ANALYZE`` if another session holds the table."""
    _ = conn.exec_driver_sql(f"SET lock_timeout = '{VACUUM_LOCK_TIMEOUT}'")
    try:
        _ = conn.exec_driver_sql(f"VACUUM (FULL, ANALYZE) {LAKE}.{table}")
        return True
    except OperationalError:
        _ = conn.exec_driver_sql("RESET lock_timeout")
        _ = conn.exec_driver_sql(f"VACUUM ANALYZE {LAKE}.{table}")
        return False
    finally:
        _ = conn.exec_driver_sql("RESET lock_timeout")


def _existing_lake_tables(conn: _DriverConnection) -> list[str]:
    rows = conn.exec_driver_sql(
        f"SELECT tablename FROM pg_tables WHERE schemaname = '{LAKE}' "
        "ORDER BY tablename"
    ).fetchall()
    return [
        name
        for row in rows
        if isinstance((name := row[0]), str) and IDENTIFIER.fullmatch(name)
    ]


def vacuum_catalog(conn: _DriverConnection, *, full: bool = True) -> Vacuumed:
    """Vacuum existing tables in the ``lake`` schema on an autocommit Postgres
    connection. Core catalog tables run ``VACUUM (FULL, ANALYZE)`` when
    ``full`` is true; other tables run plain ``VACUUM ANALYZE``."""
    present = _existing_lake_tables(conn)
    present_set = set(present)
    core = [name for name in CATALOG_TABLES if name in present_set]
    core_set = set(core)
    full_count = 0
    analyzed_count = 0
    for table in core:
        if full and _vacuum_full_or_analyze(conn, table):
            full_count += 1
        elif full:
            analyzed_count += 1
        else:
            _ = conn.exec_driver_sql(f"VACUUM ANALYZE {LAKE}.{table}")
            analyzed_count += 1
    for table in present:
        if table not in core_set:
            _ = conn.exec_driver_sql(f"VACUUM ANALYZE {LAKE}.{table}")
            analyzed_count += 1
    return Vacuumed(full=full_count, analyzed=analyzed_count)


def vacuum_ducklake(warehouse: DuckLake, *, full: bool = True) -> Vacuumed:
    """Connect to the DuckLake Postgres catalog using ``PGPASSWORD`` (never a
    password in the URL) and vacuum its ``lake`` schema tables."""
    os.environ["PGPASSWORD"] = warehouse.password()
    url = sa.URL.create(
        "postgresql+psycopg2",
        username=warehouse.user,
        host=warehouse.host,
        port=warehouse.port,
        database=warehouse.database,
    )
    engine = sa.create_engine(
        url, poolclass=sa.pool.NullPool, isolation_level="AUTOCOMMIT"
    )
    try:
        with engine.connect() as conn:
            return vacuum_catalog(conn, full=full)
    finally:
        engine.dispose()
