"""Prepare while the source serves. Fence, verify, then change the persisted data
path."""

import logging
from collections.abc import Mapping
from typing import cast
from uuid import UUID, uuid4

import sqlalchemy as sa
from sqlalchemy.engine import Connection

from analytics_ingestion.backup.catalog import (
    HOLD,
    ROOT,
    acquire,
    drain,
    verify_hold,
)
from analytics_ingestion.kit.lake_relocation.probe import (
    probe,
    read_location,
    snapshots,
    verify_access,
    writer_smoke,
)
from analytics_ingestion.kit.lake_relocation.state import (
    Move,
    Settings,
    Side,
    control,
    previous,
    require,
    save,
)
from analytics_ingestion.kit.lake_relocation.transfer import copy_inventory

LOG = logging.getLogger(__name__)


def selection(
    settings: Settings, old: Move | None, desired: Side, recover: bool
) -> Move:
    if old:
        settings.check(old)
        if old.desired == desired:
            return old
        if old.stage != "complete":
            if desired != "disk" or (old.resume_daemon is not None and not recover):
                raise ValueError("complete the outstanding rollback first")
            # The same owner can recover an interrupted move in either direction.
            old.origin = (
                "disk" if settings.active().root == settings.disk.root else "bucket"
            )
            old.desired = "disk"
            old.stage = "copying"
            return old
    elif desired != "bucket" or next(settings.bucket.list_keys(), None) is not None:
        raise ValueError("first move requires an empty dedicated destination prefix")
    active = settings.active()
    if active.root == (
        settings.bucket.root if desired == "bucket" else settings.disk.root
    ):
        raise ValueError("requested data root is already active")
    return Move(
        id=uuid4(),
        database=settings.database,
        disk=settings.disk.root,
        bucket=settings.bucket.root,
        endpoint=settings.endpoint,
        deployment=old.deployment if old else None,
        origin="disk" if active.root == settings.disk.root else "bucket",
        desired=desired,
    )


def compare(settings: Settings, move: Move) -> None:
    active = settings.active()
    source = settings.disk if move.origin == "disk" else settings.bucket
    target = settings.bucket if move.desired == "bucket" else settings.disk
    versions = snapshots(settings)
    snapshot, paths = settings.catalog.inventory(active.root)
    expected = probe(settings, source, versions)
    if source.root != target.root:
        copied = copy_inventory(source, target, paths, read_location(settings, target))
        LOG.info(
            "Copied %d files; verified %d existing files", copied.copied, copied.reused
        )
    verify_access(settings, target, paths)
    if probe(settings, target, versions) != expected:
        raise ValueError("source and destination counts or row hashes differ")
    move.snapshot, move.bytes, move.files = snapshot, sum(paths.values()), len(paths)


def prepare(
    env: Mapping[str, str],
    desired: Side,
    *,
    recover: bool = False,
    deployment: str | None = None,
) -> Move:
    settings = Settings(env)
    with control(settings) as (admin, _):
        old = previous(admin)
        if old:
            old.check_deployment(deployment)
        move = selection(settings, old, desired, recover)
        if move.stage in (
            "prepared",
            "switching",
            "deploying",
            "testing",
            "released",
            "complete",
        ):
            return move
        save(admin, move)
        LOG.info("Preparing %s migration %s", desired, move.id)
        compare(settings, move)
        move.stage = "prepared"
        save(admin, move)
        return move


def plan_pause(
    env: Mapping[str, str], owner: UUID, services: tuple[bool, bool], deployment: str
) -> Move:
    settings = Settings(env)
    with control(settings) as (admin, _):
        move = require(admin, settings, owner)
        if move.stage == "copying":
            raise ValueError("prepare the migration before cutover")
        move.check_deployment(deployment)
        if move.resume_daemon is None:
            move.resume_daemon, move.resume_webserver = services
            move.deployment = deployment
            save(admin, move)
        return move


def hold(admin: Connection, owner: UUID) -> None:
    login = cast(
        bool,
        admin.exec_driver_sql(
            "SELECT rolcanlogin FROM pg_roles WHERE rolname='ducklake'"
        ).scalar_one(),
    )
    if login:
        acquire(admin, owner, "relocation")
    else:
        verify_hold(admin, owner)
        purpose = cast(
            str, admin.exec_driver_sql(f"SELECT purpose FROM {HOLD}").scalar_one()
        )
        if purpose != "relocation":
            raise RuntimeError("writer is fenced by a different operation")
    drain(admin)


def switch(env: Mapping[str, str], owner: UUID) -> Move:
    settings = Settings(env)
    with control(settings) as (admin, db):
        move = require(admin, settings, owner)
        if move.resume_daemon is None or move.stage in ("copying", "complete"):
            raise ValueError(
                "cutover requires a prepared operation and a recorded daemon state"
            )
        if move.stage in ("deploying", "testing", "released"):
            if settings.active().root != move.destination:
                raise RuntimeError("catalog moved after cutover")
            if move.stage == "deploying":
                verify_hold(admin, owner)
            return move
        hold(admin, owner)
        move.stage = "switching"
        save(admin, move)
        before = settings.active().root
        compare(settings, move)
        verify_hold(admin, owner)
        if before != move.destination:
            result = db.execute(
                sa.text(
                    "UPDATE lake.ducklake_metadata SET value=:new "
                    f"WHERE {ROOT} AND rtrim(value,'/')=:old"
                ),
                {
                    "new": move.destination.rstrip("/") + "/",
                    "old": before.rstrip("/"),
                },
            )
            if result.rowcount != 1:
                raise ValueError("catalog root changed during cutover")
            # These are expired files from the old root. Never apply its cleanup queue
            # to the new location.
            db.exec_driver_sql("DELETE FROM lake.ducklake_files_scheduled_for_deletion")
            db.commit()
        move.stage = "deploying"
        save(admin, move)
        return move


def finish(env: Mapping[str, str], owner: UUID) -> Move:
    settings = Settings(env)
    with control(settings) as (admin, _):
        move = require(admin, settings, owner)
        if move.stage in ("complete", "released"):
            return move
        active = settings.active()
        if (
            move.stage not in ("deploying", "testing")
            or move.destination != active.root
            or env["DUCKLAKE_DATA_PATH"].rstrip("/") != active.root.rstrip("/")
        ):
            raise ValueError(
                "running configuration and catalog must "
                "agree with the verified destination"
            )
        if (
            move.stage == "testing"
            and admin.execute(
                sa.text(
                    f"SELECT 1 FROM {HOLD} WHERE owner=:id AND purpose='relocation'"
                ),
                {"id": str(owner)},
            ).scalar_one_or_none()
        ):
            drain(admin)
            move.stage = "deploying"
            save(admin, move)
        if move.stage == "deploying":
            verify_hold(admin, owner)
            probe(settings, active, snapshots(settings), override=False)
            _, paths = settings.catalog.inventory(active.root)
            verify_access(settings, active, paths)
            released = admin.execute(
                sa.text(
                    f"DELETE FROM {HOLD} WHERE owner=:owner AND purpose='relocation'"
                ),
                {"owner": str(owner)},
            )
            if released.rowcount != 1:
                raise ValueError("relocation does not own this writer hold")
            admin.exec_driver_sql("ALTER ROLE ducklake LOGIN")
            move.stage = "testing"
            save(admin, move)
        try:
            writer_smoke(settings)
        except BaseException:
            hold(admin, owner)
            move.stage = "deploying"
            save(admin, move)
            raise
        move.stage = "released"
        save(admin, move)
        return move
