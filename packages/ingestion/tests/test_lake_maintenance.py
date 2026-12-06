import os
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path

from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.lake_maintenance import Maintained, maintain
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
