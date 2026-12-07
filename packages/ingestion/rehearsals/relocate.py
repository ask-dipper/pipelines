"""Exercise the migration control operations on the same catalog in fresh processes."""

import logging
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path

from dlt.destinations.sql_client import SqlClientBase

from analytics_ingestion.kit.lake_relocation.state import Move, Settings, control, save
from analytics_ingestion.kit.migration_gates import sql_client
from analytics_ingestion.kit.runtime import target

WORK = Path("/fixture")
CLI = [sys.executable, "-m", "analytics_ingestion.kit.lake_relocation"]


def writer(env: dict[str, str]) -> SqlClientBase[object]:
    return sql_client(target(env, "drill").destination(), "main")


def call(env: dict[str, str], *args: str) -> Move:
    return Move.model_validate_json(subprocess.check_output([*CLI, *args], env=env))


def seed(env: dict[str, str]) -> None:
    amount = int(env["MOVE_DRILL_BYTES"])
    if shutil.disk_usage(WORK).free < 2 * amount + 128_000_000:
        raise RuntimeError(
            "insufficient capacity for source and bucket "
            "fixture; use a larger test disk"
        )
    settings = Settings(env)
    with writer(env) as lake:
        lake.execute_sql("create table main.orders(id bigint)")
        lake.execute_sql("insert into main.orders select i from range(5001) t(i)")
        snapshot = lake.execute_sql(
            "select max(snapshot_id) from ducklake_snapshots('lake')"
        )[0][0]
        lake.execute_sql("delete from main.orders where id=0")
        lake.execute_sql(
            "create table main.payload(a ubigint, b ubigint, c ubigint, d ubigint)"
        )
        files = {}
        start = 0
        while sum(files.values()) < amount:
            lake.execute_sql(
                "insert into main.payload select "
                "hash(i),hash(i+1),hash(i+2),hash(i+3) "
                f"from range({start}, {start + 1048576}) t(i)"
            )
            start += 1048576
            _, files = settings.catalog.inventory(settings.disk.root)
    (WORK / "history").write_text(str(snapshot))


def read(env: dict[str, str], count: int) -> None:
    with writer(env) as lake:
        snapshot = int((WORK / "history").read_text())
        assert lake.execute_sql("select count(*), min(id) from main.orders") == [
            (count, 1)
        ]
        assert lake.execute_sql(
            f"select count(*),min(id) from main.orders at (version => {snapshot})"
        ) == [(5001, 0)]


def inject_conflict(env: dict[str, str], owner: str) -> None:
    settings = Settings(env)
    _, files = settings.catalog.inventory(settings.disk.root)
    key = min(files, key=files.__getitem__)
    # A same-size conflicting object must block activation; source stays
    # authoritative.
    bad = WORK / "broken"
    bad.write_bytes(b"x" * files[key])
    settings.bucket.write(key, bad)
    result = subprocess.run([*CLI, "switch", owner], env=env, capture_output=True)
    assert result.returncode and b"destination file conflict" in result.stderr
    assert settings.active().root == settings.disk.root
    settings.bucket.remove(key)
    bad.unlink()

    file = settings.disk.path(key)
    parked = file.with_suffix(".missing")
    file.rename(parked)
    try:
        failed = subprocess.run([*CLI, "switch", owner], env=env, capture_output=True)
        assert failed.returncode and settings.active().root == settings.disk.root
    finally:
        parked.rename(file)


def cutover(env: dict[str, str], direction: str, broken: bool) -> None:
    started = time.monotonic()
    operation = call(env, "prepare", direction)
    owner = str(operation.id)
    logging.getLogger(__name__).info("prepare_seconds=%.2f", time.monotonic() - started)
    call(env, "pause", owner, "yes")
    (WORK / "paused").write_text(str(time.monotonic()))
    if broken:
        inject_conflict(env, owner)
    switched = call(env, "switch", owner)
    active = dict(env, DUCKLAKE_DATA_PATH=switched.destination)
    assert call(active, "status").stage == "deploying"
    assert call(active, "switch", owner).stage == "deploying"
    if broken:
        wrong = subprocess.run(
            [*CLI, "prepare", direction, "another-host"],
            env=active,
            capture_output=True,
        )
        assert wrong.returncode and b"host selection differs" in wrong.stderr
        # Simulate a process killed after re-fencing a failed writer smoke but
        # before the state update. The same finish command must recover once.
        with control(Settings(active)) as (admin, _):
            switched.stage = "testing"
            save(admin, switched)
    (WORK / "root").write_text(switched.destination)
    (WORK / "restore-start").write_text(str(time.time()))


def finish(env: dict[str, str], count: int) -> None:
    switched = call(env, "status")
    owner = str(switched.id)
    assert switched.stage in ("deploying", "testing")
    call(env, "finish", owner)
    call(env, "complete", owner)
    logging.getLogger(__name__).info(
        "direction=%s files=%d bytes=%d fenced_seconds=%.2f",
        switched.desired,
        switched.files,
        switched.bytes,
        time.monotonic() - float((WORK / "paused").read_text()),
    )
    read(env, count)


def main() -> None:
    env = dict(os.environ)
    if (WORK / "root").exists():
        env["DUCKLAKE_DATA_PATH"] = (WORK / "root").read_text()
    mode = sys.argv[1]
    if mode == "seed":
        seed(env)
        read(env, 5000)
        (WORK / "database").write_text(env["DUCKLAKE_CATALOG_DATABASE"])
    elif mode == "switch":
        cutover(env, sys.argv[2], "conflict" in sys.argv)
    elif mode == "finish":
        finish(env, int(sys.argv[2]))
    elif mode == "commit":
        with writer(env) as lake:
            lake.execute_sql("call lake.set_option('data_inlining_row_limit', 0)")
            lake.execute_sql("insert into main.orders values (9000)")
    elif mode == "load":
        loaded = (
            target(env, "drill")
            .pipeline("after_move", "raw_drill")
            .run([{"id": 1}], table_name="resumed")
        )
        assert loaded.loads_ids and not loaded.has_failed_jobs
    else:
        raise ValueError("unknown rehearsal phase")


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    main()
