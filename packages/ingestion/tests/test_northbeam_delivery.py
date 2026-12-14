"""Synthetic CSV delivery experiment, separate from Northbeam sales."""

import csv
import logging
import resource
import shutil
from collections.abc import Iterable
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import pytest

DB = duckdb.DuckDBPyConnection
HEADER = ["visitor", "happened_at", "campaign"]
POINT = ("v1", "2026-11-02T04:30:00Z", "Fall, café\nsecond line")
FOLLOWING = ("v2", "2026-11-02T05:30:00Z", "Morning")


@dataclass(frozen=True)
class Part:
    day: str
    slot: str
    file: Path
    count: int


def deliver(path: Path, rows: Iterable[tuple[str, str, str]]) -> None:
    with path.open("w", newline="", encoding="utf-8") as out:
        writer = csv.writer(out)
        writer.writerows([HEADER])
        writer.writerows(rows)


def replace(db: DB, listing: list[Part], first: str, last: str) -> None:
    """Only a trusted inventory supplies a logical file slot and exact row count."""
    chosen = [part for part in listing if first <= part.day <= last]
    if not chosen or len({(part.day, part.slot) for part in chosen}) != len(chosen):
        raise ValueError("Missing or ambiguous delivery")
    _ = db.execute("""create table if not exists points(
        day date,slot varchar,visitor varchar not null,
        happened_at timestamptz not null,campaign varchar)""")
    _ = db.execute("begin")
    try:
        with TemporaryDirectory() as directory:
            copy = Path(directory) / "part.csv"
            for part in chosen:
                with part.file.open("rb") as source, copy.open("wb") as out:
                    shutil.copyfileobj(source, out, length=65536)
                with copy.open(newline="", encoding="utf-8") as stream:
                    if next(csv.reader(stream), None) != HEADER:
                        raise ValueError("Missing columns")
                key = [part.day, part.slot]
                _ = db.execute("delete from points where day=? and slot=?", key)
                _ = db.execute(
                    """insert into points select ?,?,* from read_csv(
                    ?, header=true, auto_detect=false, strict_mode=true,
                    columns={'visitor':'varchar','happened_at':'timestamptz',
                             'campaign':'varchar'})""",
                    [*key, str(copy)],
                )
                if db.execute(
                    "select count(*) from points where day=? and slot=?", key
                ).fetchone() != (part.count,):
                    raise ValueError("Incomplete object")
        _ = db.execute("commit")
    except (ValueError, OSError, duckdb.Error, csv.Error):
        _ = db.execute("rollback")
        raise


def loaded(db: DB) -> list[tuple[object, ...]]:
    return db.execute("""select slot,visitor,
        strftime(happened_at at time zone 'UTC','%Y-%m-%dT%H:%M:%SZ'),
        campaign, (happened_at at time zone 'America/New_York')::date = day
        from points order by slot,visitor""").fetchall()


def test_northbeam_corrects_one_complete_part_without_losing_multiplicity(
    tmp_path: Path,
) -> None:
    a = Part("2026-11-01", "a", tmp_path / "one.csv", 2)
    b = Part(a.day, "b", tmp_path / "two.csv", 1)
    c = Part("2026-11-02", "c", tmp_path / "three.csv", 1)
    unrelated = Part("2026-11-03", "late", tmp_path / "unrelated.csv", 1)
    deliver(a.file, [POINT, POINT])
    deliver(b.file, [POINT])
    deliver(c.file, [FOLLOWING])
    before = [("a", *POINT, True)] * 2 + [
        ("b", *POINT, True),
        ("c", *FOLLOWING, True),
    ]
    with duckdb.connect() as db:
        for _attempt in range(2):
            replace(db, [a, b, c, unrelated], a.day, c.day)
            assert loaded(db) == before
        fixed = Part(a.day, a.slot, tmp_path / "renamed.csv", 1)
        deliver(fixed.file, [POINT])
        saved = b.file.rename(tmp_path / "saved.csv")
        for fault in ("missing", "header", "truncated", "corrupt"):
            if fault == "header":
                _ = b.file.write_text("broken\n")
            if fault == "truncated":
                deliver(b.file, [])
            if fault == "corrupt":
                deliver(b.file, [("v", "not a timestamp", "test")])
            with pytest.raises((ValueError, FileNotFoundError, duckdb.Error)):
                replace(db, [fixed, b], a.day, a.day)
            assert loaded(db) == before
        _ = saved.replace(b.file)
        replace(db, [fixed, b], a.day, a.day)
        assert loaded(db) == before[1:]
        with pytest.raises(ValueError):
            replace(db, [], a.day, a.day)
        assert loaded(db) == before[1:]
        deliver(fixed.file, [])
        replace(db, [Part(a.day, "a", fixed.file, 0)], a.day, a.day)
        assert loaded(db) == before[2:]


@pytest.mark.parametrize("size", [100000, 200000])
def test_northbeam_measured_file(tmp_path: Path, size: int) -> None:
    part = Part("2026-11-01", "day", tmp_path / "points.csv", size)
    deliver(part.file, (POINT for _ in range(size)))
    with duckdb.connect(config={"threads": 1, "memory_limit": "256MB"}) as db:
        replace(db, [part], part.day, part.day)
        assert db.execute("select count(*) from points").fetchone() == (size,)
    logging.getLogger(__name__).info(
        "points=%d file=%d rss_kib=%d",
        size,
        part.file.stat().st_size,
        resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    )
