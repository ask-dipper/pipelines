"""Synthetic Data Warehouse Push experiment. Not Postscript's file contract."""

import json
import logging
import re
import resource
import shutil
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import cast

import duckdb
import pytest

from analytics_ingestion.kit.parse import json_object

DB = duckdb.DuckDBPyConnection


def delivery(store: Path, batch: str, hour: int, actions: int) -> Path:
    folder = store / "shop" / batch
    folder.mkdir(parents=True)
    manifest = folder / "complete.json"
    names = [f"shop/{batch}/{name}.parquet" for name in ("updates", "actions")]
    with duckdb.connect(config={"threads": 1}) as db:
        _ = db.execute(
            """copy (select kind, 1 as id,
            timestamp '2026-01-01' + interval '1 hour' * $1 as updated,
            $1 = 11 as opted_out, cast($1 + 0.25 as decimal(12,2)) as amount
            from (values ('definition'),('message'),('subscriber')) t(kind))
            to $2 (format parquet)""",
            [hour, str(store / names[0])],
        )
        _ = db.execute(
            """copy (select 'action' as kind, i as id,
            timestamp '2026-01-01 10:00:00' as updated, false as opted_out,
            0.01::decimal(12,2) as amount from range($1) t(i))
            to $2 (format parquet)""",
            [actions, str(store / names[1])],
        )
    _ = manifest.write_text(
        json.dumps(
            {
                "batch": batch,
                "format": "parquet",
                "complete": True,
                "files": [*names, names[0]],
            }
        )
    )
    return manifest


def parts(store: Path, batch: str) -> list[Path]:
    if not re.fullmatch("[a-z]+", batch):
        raise ValueError("Invalid identity")
    path = store / "shop" / batch / "complete.json"
    if path.stat().st_size > 65536:
        raise ValueError("Oversized manifest")
    record = json_object(cast(object, json.loads(path.read_text())))
    if (
        not record
        or record.get("batch") != batch
        or record.get("format") != "parquet"
        or record.get("complete") is not True
    ):
        raise ValueError("Unverified delivery")
    files = record.get("files")
    if not isinstance(files, list):
        raise ValueError("No file list")
    paths: list[Path] = []
    for name in cast(list[object], files):
        if not isinstance(name, str) or not re.fullmatch(
            rf"shop/{batch}/[a-z]+\.parquet", name
        ):
            raise ValueError("Unexpected object")
        paths.append(store / name)
    return list(dict.fromkeys(paths))


def apply(db: DB, store: Path, batch: str) -> int:
    """Store historical versions, not just the latest version in one delivery."""
    files = parts(store, batch)
    _ = db.execute("""create table if not exists versions(
        kind varchar, id bigint, updated timestamp,
        opted_out boolean,amount decimal(12,2),primary key(kind,id,updated));
        create table if not exists confirmed(batch varchar primary key)""")
    high = 0
    _ = db.execute("begin")
    try:
        with TemporaryDirectory() as directory:
            local = Path(directory) / "one.parquet"
            for key in files:
                with key.open("rb") as source, local.open("wb") as copy:
                    shutil.copyfileobj(source, copy, length=65536)
                high = max(high, local.stat().st_size)
                _ = db.execute(
                    """create or replace temp table incoming as
                    select distinct kind,id,updated,opted_out,amount
                    from read_parquet(?)""",
                    [str(local)],
                )
                if db.execute("""
                    select 1 from incoming i join versions v using(kind,id,updated)
                    where (i.opted_out,i.amount) is distinct from (v.opted_out,v.amount)
                    union all select 1 from incoming
                    group by kind,id,updated having count(*)>1 limit 1
                """).fetchone():
                    raise ValueError("Version conflict")
                _ = db.execute("insert or ignore into versions from incoming")
        _ = db.execute("insert or ignore into confirmed values (?)", [batch])
        _ = db.execute("commit")
    except (OSError, duckdb.Error, ValueError):
        _ = db.execute("rollback")
        raise
    return high


def published(db: DB) -> list[tuple[object, ...]]:
    return db.execute("""select kind, count(*),count(distinct id),sum(amount),
        bool_or(opted_out),max(hour(updated))
        from (select * from versions qualify row_number() over(
              partition by kind,id order by updated desc)=1)
        group by kind order by kind""").fetchall()


def test_postscript_late_delivery_and_interruption(tmp_path: Path) -> None:
    old = delivery(tmp_path, "old", 10, 4097)
    _ = delivery(tmp_path, "new", 11, 4098)
    with duckdb.connect(str(tmp_path / "control.db")) as db:
        apply(db, tmp_path, "old")
        apply(db, tmp_path, "new")
        expected = published(db)
        assert expected == [
            ("action", 4098, 4098, Decimal("40.98"), False, 10),
            ("definition", 1, 1, Decimal("11.25"), True, 11),
            ("message", 1, 1, Decimal("11.25"), True, 11),
            ("subscriber", 1, 1, Decimal("11.25"), True, 11),
        ]

    path = str(tmp_path / "retry.db")
    with duckdb.connect(path) as db:
        apply(db, tmp_path, "new")
    file = old.parent / "actions.parquet"
    original = file.rename(file.with_suffix(".saved"))
    for broken in ("missing", "corrupt"):
        if broken == "corrupt":
            _ = file.write_bytes(b"incomplete")
        with duckdb.connect(path) as db:
            with pytest.raises((FileNotFoundError, duckdb.Error)):
                apply(db, tmp_path, "old")
            assert db.execute("select * from confirmed").fetchall() == [("new",)]
            assert db.execute("select count(*) from versions").fetchone() == (4101,)
    _ = original.replace(file)
    for batch in ("new", "new", "old", "old"):
        with duckdb.connect(path) as db:
            apply(db, tmp_path, batch)
            assert published(db) == expected


def test_postscript_checks_identity_and_conflicts(tmp_path: Path) -> None:
    manifest = delivery(tmp_path, "first", 10, 1)
    with duckdb.connect() as db:
        apply(db, tmp_path, "first")
        with pytest.raises(FileNotFoundError):
            apply(db, tmp_path, "absent")
        for bad in (
            {"format": "csv"},
            {"complete": False},
            {"batch": "later"},
            {"files": ["shop/first/../stolen.parquet"]},
            {"files": None},
        ):
            _ = manifest.write_text(
                json.dumps(
                    {
                        "batch": "first",
                        "format": "parquet",
                        "complete": True,
                        "files": [],
                        **bad,
                    }
                )
            )
            with pytest.raises(ValueError):
                apply(db, tmp_path, "first")
        empty = delivery(tmp_path, "empty", 10, 2)
        _ = empty.write_text(
            '{"batch":"empty","format":"parquet","complete":true,"files":[]}'
        )
        apply(db, tmp_path, "empty")
        assert db.execute("select count(*) from confirmed").fetchone() == (2,)
        _ = db.execute("update versions set amount=0 where kind='message'")
        _ = delivery(tmp_path, "conflict", 10, 2)
        with pytest.raises(ValueError, match="conflict"):
            apply(db, tmp_path, "conflict")
        assert db.execute("select count(*) from confirmed").fetchone() == (2,)


@pytest.mark.parametrize("size", [100000, 200000])
def test_postscript_measured_file(tmp_path: Path, size: int) -> None:
    _ = delivery(tmp_path, "large", 11, size)
    with duckdb.connect(config={"threads": 1, "memory_limit": "256MB"}) as db:
        peak = apply(db, tmp_path, "large")
        assert peak > 65536
        assert published(db)[0][1:3] == (size, size)
    logging.getLogger(__name__).info(
        "actions=%d scratch=%d rss_kib=%d",
        size,
        peak,
        resource.getrusage(resource.RUSAGE_SELF).ru_maxrss,
    )
