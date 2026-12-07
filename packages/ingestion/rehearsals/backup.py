"""Executed inside the synthetic, isolated lake-backup Compose project."""

import logging
import os
import time
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import uuid4
from analytics_ingestion.backup.archive import Manifest

from sqlalchemy.exc import DBAPIError
from analytics_ingestion.backup.catalog import (
    Catalog,
    exclusive,
    fenced,
    release,
    verify_hold,
)
from analytics_ingestion.backup.store import backup_store
from analytics_ingestion.backup.operations import backup, restore
from analytics_ingestion.kit.migration_gates import sql_client
from analytics_ingestion.kit.runtime import target


def writer(env: dict[str, str]):
    destination = target(env, "drill").destination()
    return sql_client(destination, "main")


def lost_session(env: dict[str, str]) -> None:
    catalog = Catalog(env)
    owner = uuid4()
    try:
        with exclusive(catalog) as admin, fenced(admin, owner):
            pid = int(admin.exec_driver_sql("select pg_backend_pid()").scalar_one())
            with catalog.connect("postgres") as other:
                other.exec_driver_sql(f"select pg_terminate_backend({pid}, 5000)")
            verify_hold(admin, owner)
    except DBAPIError:
        pass
    else:
        raise AssertionError("lost session retained its hold")
    with exclusive(catalog) as replacement:
        assert not replacement.exec_driver_sql(
            "select rolcanlogin from pg_roles where rolname='ducklake'"
        ).scalar_one()
        try:
            release(replacement, uuid4())
        except RuntimeError:
            pass
        else:
            raise AssertionError("wrong owner released hold")
        release(replacement, owner)


def damaged_files(env: dict[str, str], manifest: Manifest) -> None:
    archive = backup_store(env)
    key = f"{manifest.generation}/data/{manifest.files[0].key}"
    with TemporaryDirectory() as folder:
        saved = Path(folder) / "saved"
        archive.read(key, saved)
        broken = Path(folder) / "broken"
        broken.write_bytes(b"corrupt")
        archive.write(key, broken)
        for error in (ValueError, OSError):
            try:
                restore(env, manifest.generation, env["DRILL_RECOVERY_PARENT"])
            except error:
                pass
            else:
                raise AssertionError("damaged recovery point accepted")
            archive.remove(key)
        archive.write(key, saved)


def main() -> None:
    logging.basicConfig(level=logging.WARNING)
    logging.getLogger("analytics_ingestion.backup").setLevel(logging.INFO)
    env = dict(os.environ)
    lost_session(env)
    with writer(env) as lake:
        lake.execute_sql("create table main.orders (id bigint, label varchar)")
        lake.execute_sql(
            "insert into main.orders select i, 'before' from range(5000) t(i)"
        )
        history = lake.execute_sql(
            "select max(snapshot_id) from ducklake_snapshots('lake')"
        )
        assert history
        snapshot = int(history[0][0])
        lake.execute_sql("call lake.set_option('data_inlining_row_limit', 0)")
        lake.execute_sql("delete from main.orders where id = 0")
        lake.execute_sql("update main.orders set label='updated' where id=1")
        lake.execute_sql("call lake.set_option('data_inlining_row_limit', 10)")
        lake.execute_sql("create table main.inlined(id bigint)")
        lake.execute_sql("insert into main.inlined values (42)")
    catalog = Catalog(env)
    with catalog.connect() as db:
        assert db.exec_driver_sql(
            "select count(*) from lake.ducklake_delete_file"
        ).scalar_one()
        db.exec_driver_sql(
            "insert into lake.ducklake_files_scheduled_for_deletion "
            "(data_file_id, path, path_is_relative, schedule_start) "
            "values (999999, '/never-delete-source.parquet', false, current_timestamp)"
        )
        db.commit()
    started = time.monotonic()
    manifest = backup(env, uuid4())
    elapsed = time.monotonic() - started
    assert manifest.files
    with writer(env) as lake:
        lake.execute_sql("insert into main.orders values (-1, 'after backup')")
    damaged_files(env, manifest)
    started = time.time()
    database, root = restore(env, manifest.generation, env["DRILL_RECOVERY_PARENT"])
    restored = dict(env, DUCKLAKE_CATALOG_DATABASE=database, DUCKLAKE_DATA_PATH=root)
    with Catalog(restored).connect() as db:
        assert (
            db.exec_driver_sql(
                "select count(*) from lake.ducklake_files_scheduled_for_deletion"
            ).scalar_one()
            == 0
        )
    with writer(restored) as lake:
        assert lake.execute_sql("select count(*), min(id) from main.orders") == [
            (4999, 1)
        ]
        assert lake.execute_sql("select label from main.orders where id=1") == [
            ("updated",)
        ]
        assert lake.execute_sql("select * from main.inlined") == [(42,)]
        assert lake.execute_sql(
            f"select count(*), min(id) from main.orders at (version => {snapshot})"
        ) == [(5000, 0)]
        lake.execute_sql("insert into main.orders values (6000, 'new load')")
    resumed = target(restored, "drill").pipeline("resumed", "raw_drill")
    result = resumed.run([{"id": 7}], table_name="resumed_orders")
    assert result.loads_ids and not result.has_failed_jobs
    with writer(env) as lake:
        assert lake.execute_sql("select count(*) from main.orders where id=-1") == [
            (1,)
        ]
    work = Path("/fixture")
    (work / "database").write_text(database)
    (work / "root").write_text(root)
    (work / "restore-start").write_text(str(started))
    print(
        f"backup_seconds={elapsed:.2f} generation={manifest.generation} files={len(manifest.files)}",
        flush=True,
    )


if __name__ == "__main__":
    main()
