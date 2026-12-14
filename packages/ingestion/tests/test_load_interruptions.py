"""Crash a real local writer at dlt package boundaries, then reopen it."""

import logging
import os
import shutil
import subprocess
import sys
from collections.abc import Sequence
from datetime import timedelta
from decimal import Decimal
from os import replace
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
    alone = root / ("a" * 16) / ("b" * 16)
    alone.parent.mkdir()
    _ = alone.write_text("keep too")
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
    assert alone.read_text() == "keep too"
    assert failed.read_text() == "do not discard"


def interrupt_schema_save(src: str, dst: str) -> None:
    target = Path(dst)
    if (
        target.name == "schema.json"
        and target.exists()
        and target.parents[2].name == "normalize"
        and any((target.parent / "new_jobs").iterdir())
    ):
        os._exit(73)
    replace(src, dst)


def interrupt_cleanup(path: Path) -> None:
    next(path.rglob("load_package_state.json")).unlink()
    os._exit(73)


def crash_empty(root: Path, entry: str) -> None:
    opened = duckdb(root)
    _ = opened.extract(
        dlt.resource([], name="orders", primary_key="id", write_disposition="merge")
    )

    def deleting(path: str, **_: object) -> None:
        package = Path(path)
        assert package.parent.name == "extracted"
        assert not any((package / "new_jobs").iterdir())
        if entry == "schema.json":
            (package / entry).unlink()
        else:
            (package / entry).rmdir()
        os._exit(73)

    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(shutil, "rmtree", deleting)
        _ = opened.normalize()


def crash(root: Path, stage: str) -> None:
    def stop(*_: object, **__: object) -> None:
        os._exit(73)

    def publish_then_stop(storage: LoadStorage, load_id: str) -> None:
        commit(storage, load_id)
        if stage == "deleting":
            package = Path(opened.working_dir) / "normalize" / "extracted" / load_id
            (package / "started_jobs").rmdir()
        stop()

    commit = LoadStorage.commit_new_load_package
    with pytest.MonkeyPatch.context() as patch:
        if stage == "retiring":
            patch.setattr(shutil, "rmtree", interrupt_cleanup)
            _ = open_writes(duckdb(root))
            return
        if stage == "schema":
            patch.setattr(os, "replace", interrupt_schema_save)
        if stage in ("normalized", "deleting"):
            patch.setattr(LoadStorage, "commit_new_load_package", publish_then_stop)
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


def interrupt(root: Path, stage: str) -> Pipeline:
    worker = subprocess.run(
        [sys.executable, "-m", "tests.test_load_interruptions", str(root), stage],
        timeout=40,
        check=False,
    )
    assert worker.returncode == 73
    return duckdb(root)


@pytest.mark.parametrize("entry", ["schema.json", "new_jobs"])
def test_interrupted_empty_merge_allows_next_window(tmp_path: Path, entry: str) -> None:
    opened = duckdb(tmp_path)
    write(opened, SEED)
    publish(opened, "fixture", NOON)
    before = contents(opened)
    reopened = interrupt(tmp_path, entry)
    assert reopened.list_extracted_load_packages()
    assert not reopened.list_normalized_load_packages()
    _ = open_writes(reopened)
    assert not reopened.has_pending_data
    assert contents(reopened) == before
    assert coverage(reopened) == {"fixture": NOON}
    write(reopened, A)
    assert contents(reopened)[0] == [(1, Decimal("2.50")), (2, Decimal("7.25"))]
    assert not inventory(reopened)


@pytest.mark.parametrize("pending", ["jobs", "truncate"])
def test_missing_schema_keeps_pending_work(tmp_path: Path, pending: str) -> None:
    opened = duckdb(tmp_path)
    write(opened, SEED)
    rows = A if pending == "jobs" else []
    _ = opened.extract(
        dlt.resource(rows, name="orders", primary_key="id", write_disposition="merge")
    )
    (load_id,) = opened.list_extracted_load_packages()
    extract = Path(opened.working_dir) / "normalize" / "extracted" / load_id
    (extract / "schema.json").unlink()
    before = inventory(opened)
    if pending == "jobs":
        assert before["extracted"][0] > 0
    else:
        assert not before
        _ = (extract / "load_package_state.json").write_text(
            '{"truncated_tables":[{"name":"orders"}]}'
        )
    with pytest.raises(ValueError, match="Cannot verify empty"):
        _ = open_writes(opened)
    assert extract.is_dir()
    assert inventory(opened) == before


def test_interrupted_scratch_cleanup_preserves_unknown_files(tmp_path: Path) -> None:
    write(duckdb(tmp_path), SEED)
    interrupted = interrupt(tmp_path, "scratch")
    payload = inventory(interrupted)
    assert payload["scratch"][1] > 0
    reopened = interrupt(tmp_path, "retiring")
    assert inventory(reopened) == payload
    # A partial layout outside a verified cleanup is not safe to discard.
    unknown = Path(reopened.working_dir) / "normalize" / ("c" * 16) / "123.01"
    (unknown / "new_jobs").mkdir(parents=True)
    _ = open_writes(reopened)
    assert not inventory(reopened)
    assert unknown.is_dir()


@pytest.mark.parametrize(
    "entry",
    ["failed_jobs/failed", "new_jobs/note", ".restore/other", "link", "no_jobs"],
)
def test_uncertain_duplicates_retain_both_packages(tmp_path: Path, entry: str) -> None:
    write(duckdb(tmp_path), SEED)
    opened = interrupt(tmp_path, "normalized")
    (load_id,) = opened.list_normalized_load_packages()
    root = Path(opened.working_dir)
    extracted = root / "normalize" / "extracted" / load_id
    normalized = root / "load" / "normalized" / load_id
    if entry == "link":
        job = next((extracted / "new_jobs").iterdir())
        job.unlink()
        job.symlink_to(normalized / "schema.json")
    elif entry == "no_jobs":
        _ = (normalized / "new_jobs").rename(tmp_path / "missing")
    else:
        _ = (extracted / entry).write_text("keep")
    before = inventory(opened)
    with pytest.raises(ValueError, match="Cannot verify duplicate"):
        _ = open_writes(opened)
    assert extracted.is_dir() and normalized.is_dir()
    assert inventory(opened) == before


@pytest.mark.parametrize(
    "stage", ["scratch", "schema", "new", "normalized", "deleting", "loaded"]
)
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
        reopened = interrupt(root, stage)
        files = inventory(reopened)
        location = {"schema": "scratch", "deleting": "normalized"}.get(stage, stage)
        assert files[location][0] > 0 and files[location][1] > 0
        if location in ("new", "normalized"):
            assert files["extracted"][1] > 0
        assert reopened.has_pending_data == (location in ("new", "normalized"))
        assert coverage(reopened) == {"fixture": NOON}
        assert contents(reopened) == (after_a if stage == "loaded" else before)
        if stage == "deleting":
            reopened = interrupt(root, "retiring")
            assert not reopened.list_extracted_load_packages()
            retired = inventory(reopened)
            assert retired["scratch"] == files["extracted"]
            assert retired["normalized"] == files["normalized"]
            assert coverage(reopened) == {"fixture": NOON}
            assert contents(reopened) == before
        _ = open_writes(reopened)
        assert contents(reopened) == (before if location == "scratch" else after_a)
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
    if sys.argv[2] in ("schema.json", "new_jobs"):
        crash_empty(Path(sys.argv[1]), sys.argv[2])
    else:
        crash(Path(sys.argv[1]), sys.argv[2])
