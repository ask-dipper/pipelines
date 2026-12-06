"""Keep a DuckLake's history to its time-travel window (ADR 0078).

Every commit to a DuckLake adds a snapshot, and DuckLake keeps every snapshot,
and every file one reads, until it is told to expire them. ``maintain`` runs
DuckLake's own maintenance, in this order:

1. ``ducklake_expire_snapshots``: forget the snapshots older than the window,
   but the newest one at or before its start, which a read of the lake as it
   was then resolves to; the current snapshot is always newer. Catalog rows
   only expired snapshots used, such as replaced views and inlined tables,
   go with them, and the files only they read are scheduled for deletion.
2. ``ducklake_cleanup_old_files``: delete the files scheduled for deletion
   more than ``SETTLE`` ago, so no run still reading an expired snapshot
   loses a file under it.
3. ``ducklake_delete_orphaned_files``: delete files under the data path that
   no snapshot lists and that are older than ``SETTLE``, such as a failed
   write's. A younger file may be one a running load is about to commit.

``SETTLE`` is longer than any run's maximum runtime. The job holds the dbt
project's exclusive tag, so no build runs beside it; a load that commits
meanwhile wins or retries the race for the next snapshot as it does against
any writer (``DUCKLAKE_RETRIES``).
"""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timedelta

import dlt
from dlt.common.destination import TDestinationReferenceArg

from analytics_ingestion.kit.runtime import LAKE

# Longer than any run's maximum runtime, the longest of which is four hours.
SETTLE = timedelta(days=1)


@dataclass(frozen=True)
class Maintained:
    """How many snapshots expired, and how many files each deletion removed."""

    snapshots: int
    files: int
    orphans: int


def _timestamp(moment: datetime) -> str:
    return f"TIMESTAMPTZ '{moment.isoformat()}'"


def maintain(
    destination: TDestinationReferenceArg, time_travel_days: int, now: datetime
) -> Maintained:
    """Expire the snapshots of the lake at ``destination`` older than
    ``time_travel_days`` before ``now``, then delete the files nothing can
    read any more. ``now`` is timezone-aware."""
    if now.tzinfo is None:
        raise ValueError("now must be timezone-aware")
    window = _timestamp(now - timedelta(days=time_travel_days))
    settled = _timestamp(now - SETTLE)
    # The dataset is only where the client would make tables; this makes none.
    client = dlt.dataset(destination, "pipelines").sql_client
    with client:

        def call(function: str, older_than: str) -> int:
            rows: Sequence[Sequence[object]] | None = client.execute_sql(
                f"CALL {function}('{LAKE}', older_than => {older_than})"
            )
            return len(rows or [])

        # DuckLake expires the snapshots strictly older than ``older_than``.
        oldest_kept: Sequence[Sequence[object]] | None = client.execute_sql(
            f"SELECT max(snapshot_time) FROM ducklake_snapshots('{LAKE}') "
            f"WHERE snapshot_time <= {window}"
        )
        kept = oldest_kept[0][0] if oldest_kept else None
        return Maintained(
            snapshots=(
                call("ducklake_expire_snapshots", _timestamp(kept))
                if isinstance(kept, datetime)
                else 0
            ),
            files=call("ducklake_cleanup_old_files", settled),
            orphans=call("ducklake_delete_orphaned_files", settled),
        )
