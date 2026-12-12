import os
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from dlt.pipeline.pipeline import Pipeline
from sqlalchemy.exc import OperationalError

from analytics_ingestion.kit.lake_maintenance import (
    CATALOG_TABLES,
    Maintained,
    Vacuumed,
    expire_snapshots,
    maintain,
    vacuum_catalog,
)
from tests.test_kit_coverage import ducklake

SETTLE = timedelta(days=1)
# More rows than DuckLake inlines into its catalog, so each load writes a file.
ROWS = [{"id": n, "name": f"person {n}"} for n in range(100)]


def _grown(root: Path, loads: int = 4) -> Pipeline:
    """A file-catalog DuckLake whose table was replaced ``loads`` times, so
    earlier snapshots alone read the earlier files."""
    pipeline = ducklake(root)
    for _ in range(loads):
        _ = pipeline.run(ROWS, table_name="people", write_disposition="replace")
    return pipeline


def _snapshots(pipeline: Pipeline) -> int:
    with pipeline.sql_client() as client:
        rows: Sequence[Sequence[object]] | None = client.execute_sql(
            "select count(*) from ducklake_snapshots('lake')"
        )
    assert rows
    return int(str(rows[0][0]))


def _snapshot_times(pipeline: Pipeline) -> list[datetime]:
    with pipeline.sql_client() as client:
        rows: Sequence[Sequence[object]] | None = client.execute_sql(
            "select snapshot_time from ducklake_snapshots('lake') order by 1"
        )
    times = [row[0] for row in rows or []]
    assert all(isinstance(time, datetime) for time in times)
    return [time for time in times if isinstance(time, datetime)]


def _people(pipeline: Pipeline) -> int:
    with pipeline.sql_client() as client:
        rows: Sequence[Sequence[object]] | None = client.execute_sql(
            "select count(*) from people"
        )
    assert rows
    return int(str(rows[0][0]))


def _files(root: Path) -> set[Path]:
    return set((root / "lake").rglob("*.parquet"))


def test_snapshots_inside_the_time_travel_window_stay(tmp_path: Path) -> None:
    pipeline = _grown(tmp_path)
    before, files = _snapshots(pipeline), _files(tmp_path)

    done = maintain(
        pipeline.destination, 7, datetime.now(UTC) + timedelta(days=6), SETTLE
    )

    assert done == Maintained(snapshots=0, files=0, orphans=0)
    assert _snapshots(pipeline) == before
    assert _files(tmp_path) == files


def test_older_snapshots_expire_and_their_files_are_deleted(tmp_path: Path) -> None:
    pipeline = _grown(tmp_path)
    before, files = _snapshots(pipeline), _files(tmp_path)

    done = maintain(
        pipeline.destination, 7, datetime.now(UTC) + timedelta(days=8), SETTLE
    )

    assert _snapshots(pipeline) == 1, "the current snapshot always stays"
    assert done.snapshots == before - 1
    assert done.files > 0
    assert len(_files(tmp_path)) == len(files) - done.files
    assert _people(pipeline) == len(ROWS), "the current data still reads"


def test_the_lake_as_it_was_a_window_ago_still_reads(tmp_path: Path) -> None:
    pipeline = _grown(tmp_path)
    times = _snapshot_times(pipeline)
    middle = len(times) // 2
    # The window starts between two commits.
    start = times[middle] + (times[middle + 1] - times[middle]) / 2

    done = maintain(pipeline.destination, 7, start + timedelta(days=7), SETTLE)

    assert _snapshot_times(pipeline) == times[middle:], (
        "the newest snapshot at or before the window's start stays"
    )
    assert done.snapshots == middle


def test_a_file_no_snapshot_lists_is_deleted_once_no_run_can_be_writing_it(
    tmp_path: Path,
) -> None:
    pipeline = _grown(tmp_path, loads=1)
    folder = next(iter(_files(tmp_path))).parent
    old, new = folder / "failed-write.parquet", folder / "being-written.parquet"
    for orphan in (old, new):
        _ = orphan.write_bytes(b"PAR1")
    an_hour_past_settling = (
        datetime.now(UTC) - SETTLE - timedelta(hours=1)
    ).timestamp()
    os.utime(old, (an_hour_past_settling, an_hour_past_settling))

    done = maintain(pipeline.destination, 7, datetime.now(UTC), SETTLE)

    assert done.orphans == 1
    assert not old.exists()
    assert new.exists(), "a load may still commit a file younger than a day"


def test_expiry_batches_snapshots_without_changing_the_retained_boundary(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    pipeline = _grown(tmp_path, loads=6)
    times = _snapshot_times(pipeline)
    cutoff = times[-2] + (times[-1] - times[-2]) / 2

    calls: list[str] = []
    with pipeline.sql_client() as client:
        real_execute = client.execute_sql

        def spy(
            sql: str, *args: object, **kwargs: object
        ) -> Sequence[Sequence[object]] | None:
            if "ducklake_expire_snapshots" in sql:
                calls.append(sql)
            return real_execute(sql, *args, **kwargs)

        monkeypatch.setattr(client, "execute_sql", spy)
        expired = expire_snapshots(client, cutoff, batch_size=2)

    assert len(calls) >= 2
    assert expired == len(times) - 2
    assert _snapshot_times(pipeline) == times[-2:]


class _FakeResult:
    def __init__(self, rows: list[tuple[str]]) -> None:
        self._rows = rows

    def fetchall(self) -> list[tuple[str]]:
        return self._rows


class _FakeConnection:
    def __init__(self, tables: list[str], fail_full: set[str] | None = None) -> None:
        self._tables = tables
        self._fail_full = fail_full or set()
        self.executed: list[str] = []

    def exec_driver_sql(self, statement: str) -> _FakeResult:
        self.executed.append(statement)
        if "FROM pg_tables" in statement:
            return _FakeResult([(name,) for name in self._tables])
        if statement.startswith("VACUUM (FULL, ANALYZE)"):
            table = statement.rsplit(".", 1)[-1]
            if table in self._fail_full:
                raise OperationalError(statement, {}, Exception("lock timeout"))
        return _FakeResult([])


def test_vacuum_catalog_vacuums_existing_tables_and_falls_back_on_lock_timeout() -> (
    None
):
    present = [CATALOG_TABLES[0], CATALOG_TABLES[1], "ducklake_inlined_delete_9"]
    conn = _FakeConnection(present, fail_full={CATALOG_TABLES[1]})

    done = vacuum_catalog(conn, full=True)

    assert done == Vacuumed(full=1, analyzed=2)
    assert f"VACUUM (FULL, ANALYZE) lake.{CATALOG_TABLES[0]}" in conn.executed
    assert f"VACUUM (FULL, ANALYZE) lake.{CATALOG_TABLES[1]}" in conn.executed
    assert f"VACUUM ANALYZE lake.{CATALOG_TABLES[1]}" in conn.executed
    assert "VACUUM ANALYZE lake.ducklake_inlined_delete_9" in conn.executed
    assert not any(CATALOG_TABLES[2] in sql for sql in conn.executed)


def test_vacuum_catalog_runs_plain_analyze_when_full_is_false() -> None:
    present = [CATALOG_TABLES[0], CATALOG_TABLES[1]]
    conn = _FakeConnection(present)

    done = vacuum_catalog(conn, full=False)

    assert done == Vacuumed(full=0, analyzed=2)
    assert not any("FULL" in sql for sql in conn.executed)
    assert conn.executed[-2:] == [
        f"VACUUM ANALYZE lake.{CATALOG_TABLES[0]}",
        f"VACUUM ANALYZE lake.{CATALOG_TABLES[1]}",
    ]
