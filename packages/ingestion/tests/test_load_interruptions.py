"""Crash a real local writer at dlt package boundaries, then reopen it."""

import logging
import os
import subprocess
import sys
from collections.abc import Sequence
from datetime import timedelta
from decimal import Decimal
from pathlib import Path

import dlt
import pytest
from dlt.common.storages.load_storage import LoadStorage
from dlt.extract.storage import ExtractStorage
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.coverage import publish
from analytics_ingestion.kit.writes import open_writes
from tests.test_kit_coverage import NOON, coverage, duckdb

ONE = timedelta(hours=1)
Row = dict[str, object]
SEED: list[Row] = [
    {
        "id": 1,
        "amount": Decimal("2.00"),
        "items": [{"sku": "a"}, {"sku": "b"}],
        "at": NOON - ONE,
    }
]
A: list[Row] = [
    {"id": 1, "amount": Decimal("2.50"), "items": [{"sku": "a"}], "at": NOON},
    {"id": 2, "amount": Decimal("7.25"), "items": [{"sku": "c"}], "at": NOON + ONE},
]
B: list[Row] = [
    {**A[1], "amount": Decimal("6.50")},
    {"id": 3, "amount": Decimal("1.20"), "items": [{"sku": "d"}], "at": NOON + 2 * ONE},
]


def write(opened: Pipeline, batch: list[Row]) -> None:
    writes = open_writes(opened)
    assert not opened.has_pending_data
    _ = writes.run(
        [
            dlt.resource(
                batch, name="orders", primary_key="id", write_disposition="merge"
            ),
            dlt.resource(
                [{"id": r["id"]} for r in batch],
                name="snapshot",
                write_disposition="replace",
            ),
        ]
    )


def contents(opened: Pipeline) -> list[list[Sequence[object]]]:
    with opened.sql_client() as client:
        return [
            list(client.execute_sql(sql) or [])
            for sql in (
                "select id, amount from raw.orders order by 1",
                (
                    "select o.id, i.sku from raw.orders o join raw.orders__items i "
                    "on o._dlt_id=i._dlt_parent_id order by 1, 2"
                ),
                "select id from raw.snapshot order by 1",
            )
        ]


def inventory(opened: Pipeline) -> dict[str, tuple[int, int]]:
    """Files containing actual jobs, not schemas, traces or package metadata."""
    root = Path(opened.working_dir)
    sizes: dict[str, list[int]] = {}
    for file in root.rglob("*"):
        if file.parent.name.endswith("_jobs") and file.is_file():
            top, stage, *_ = file.relative_to(root).parts
            if top == "normalize" and stage != "extracted":
                stage = "scratch"
            sizes.setdefault(stage, []).append(file.stat().st_size)
    return {name: (len(items), sum(items)) for name, items in sizes.items()}


def test_unrecognized_files_and_links_survive_opening(tmp_path: Path) -> None:
    opened = duckdb(tmp_path)
    write(opened, SEED)
    root = Path(opened.working_dir) / "normalize"
    unknown = root / "1234567812345678"
    unknown.mkdir()
    note = unknown / "unrecognized"
    _ = note.write_text("keep")
    # A similar path does not establish that this is unpublished extract data.
    other = root / "abcdefabcdefabc0" / "123.01"
    (other / "new_jobs").mkdir(parents=True)
    failed = other / "failed_jobs" / "failed"
    for name in (
        "started_jobs",
        "completed_jobs",
        "failed_jobs",
        ".exceptions",
        ".pending_transitions",
    ):
        (other / name).mkdir()
    _ = (other / "load_package_state.json").write_text("{}")
    _ = failed.write_text("do not discard")
    (root / "abcdefabcdefabcd").symlink_to(unknown)
    _ = open_writes(opened)
    assert note.read_text() == "keep"
    assert failed.read_text() == "do not discard"


def crash(root: Path, stage: str) -> None:
    def stop(*_: object, **__: object) -> None:
        os._exit(73)

    with pytest.MonkeyPatch.context() as patch:
        if stage == "scratch":
            patch.setattr(ExtractStorage, "commit_new_load_package", stop)
        if stage == "new":
            patch.setattr(LoadStorage, "commit_new_load_package", stop)
        opened = duckdb(root)
        if stage == "loaded":
            _ = opened.run(
                [
                    dlt.resource(
                        A, name="orders", primary_key="id", write_disposition="merge"
                    ),
                    dlt.resource(
                        [{"id": 1}, {"id": 2}],
                        name="snapshot",
                        write_disposition="replace",
                    ),
                ]
            )
            stop()
        write(opened, A)


@pytest.mark.parametrize("stage", ["scratch", "new", "loaded"])
def test_interrupted_packages_are_not_progress(tmp_path: Path, stage: str) -> None:
    root = tmp_path / "interrupted"
    root.mkdir()
    control = tmp_path / "control"
    control.mkdir()
    for folder in (root, control):
        opened = duckdb(folder)
        write(opened, SEED)
        publish(opened, "fixture", NOON)
        assert not inventory(opened)
    before = contents(duckdb(control))
    write(duckdb(control), A)
    after_a = contents(duckdb(control))
    assert before != after_a
    for _attempt in range(2 if stage == "scratch" else 1):
        worker = subprocess.run(
            [sys.executable, "-m", "tests.test_load_interruptions", str(root), stage],
            timeout=40,
            check=False,
        )
        assert worker.returncode == 73
        reopened = duckdb(root)
        files = inventory(reopened)
        assert files[stage][0] > 0 and files[stage][1] > 0
        if stage == "new":
            assert files["extracted"][1] > 0
        assert reopened.has_pending_data == (stage == "new")
        assert coverage(reopened) == {"fixture": NOON}
        assert contents(reopened) == (after_a if stage == "loaded" else before)
        _ = open_writes(reopened)
        assert contents(reopened) == (before if stage == "scratch" else after_a)
        assert coverage(reopened) == {"fixture": NOON}
        remaining = inventory(reopened)
        logging.getLogger(__name__).info(
            "interruption=%s before=%s after=%s", stage, files, remaining
        )
        assert not remaining

    reopened = duckdb(root)
    write(reopened, A)
    assert contents(reopened) == after_a
    publish(reopened, "fixture", NOON + 2 * ONE)
    write(duckdb(control), B)
    for _attempt in range(2):
        write(reopened, B)
        assert (
            contents(reopened)
            == contents(duckdb(control))
            == [
                [(1, Decimal("2.50")), (2, Decimal("6.50")), (3, Decimal("1.20"))],
                [(1, "a"), (2, "c"), (3, "d")],
                [(2,), (3,)],
            ]
        )
        assert not inventory(reopened)
    publish(reopened, "fixture", NOON + 3 * ONE)
    assert coverage(reopened) == {"fixture": NOON + 3 * ONE}


if __name__ == "__main__":
    crash(Path(sys.argv[1]), sys.argv[2])
