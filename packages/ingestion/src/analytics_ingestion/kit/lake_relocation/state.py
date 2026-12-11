"""A client stack retains the operation, original root and restart stage in Postgres."""

from collections.abc import Generator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import Literal, cast
from uuid import UUID

import sqlalchemy as sa
from analytics_client_config.ducklake_storage import (
    DATA_PATH,
    Bucket,
    read_settings,
    storage_location,
)
from pydantic import BaseModel
from sqlalchemy.engine import Connection

from analytics_ingestion.backup.catalog import LOCK, ROOT, Catalog, exclusive
from analytics_ingestion.backup.store import ARCHIVE_URI, Disk, Objects, backup_store

type Side = Literal["disk", "bucket"]
type Stage = Literal[
    "copying", "prepared", "switching", "deploying", "testing", "released", "complete"
]
TABLE = "public.ducklake_relocation"
# contract.json names it under ducklake_relocation.
MOVE_BUCKET = "DUCKLAKE_MOVE_BUCKET"


class Move(BaseModel):
    id: UUID
    database: str
    disk: str
    bucket: str
    endpoint: str
    origin: Side
    desired: Side
    stage: Stage = "copying"
    deployment: str | None = None
    resume_daemon: bool | None = None
    resume_webserver: bool | None = None
    files: int = 0
    bytes: int = 0
    snapshot: int = 0

    def check_deployment(self, deployment: str | None) -> None:
        if deployment and self.deployment and deployment != self.deployment:
            raise ValueError("host selection differs from the recorded deployment")

    @property
    def destination(self) -> str:
        return self.bucket if self.desired == "bucket" else self.disk


class Settings:
    def __init__(self, env: Mapping[str, str]) -> None:
        self.env = env
        self.catalog = Catalog(env)
        disk = storage_location(dict(env, DUCKLAKE_DATA_PATH=env["DUCKLAKE_MOVE_DISK"]))
        bucket = storage_location(dict(env, DUCKLAKE_DATA_PATH=env[MOVE_BUCKET]))
        if not isinstance(disk, Path) or not isinstance(bucket, Bucket):
            raise ValueError(
                "configure the original disk root and a dedicated bucket prefix"
            )
        self.disk = Disk(disk)
        self.bucket = Objects(bucket)
        self.endpoint = read_settings(bucket).endpoint_url
        if env.get(ARCHIVE_URI):
            archive = backup_store(env)
            if (
                self.bucket.bucket == archive.bucket
                or self.bucket.identity == archive.identity
            ):
                raise ValueError(
                    "relocation must retain separate live "
                    "and archive buckets and identities"
                )
        self.database = env["DUCKLAKE_CATALOG_DATABASE"]
        if env[DATA_PATH].rstrip("/") not in (
            self.disk.root,
            self.bucket.root.rstrip("/"),
        ):
            raise ValueError(
                "running location differs from the configured migration roots"
            )

    def check(self, move: Move) -> None:
        if (move.database, move.disk, move.bucket, move.endpoint) != (
            self.database,
            self.disk.root,
            self.bucket.root,
            self.endpoint,
        ):
            raise ValueError("migration settings differ from the recorded operation")

    def active(self) -> Disk | Objects:
        with self.catalog.connect() as db:
            root = str(
                cast(
                    object,
                    db.exec_driver_sql(
                        f"SELECT value FROM lake.ducklake_metadata WHERE {ROOT}"
                    ).scalar_one(),
                )
            ).rstrip("/")
        if root == self.disk.root:
            return self.disk
        if root == self.bucket.root.rstrip("/"):
            return self.bucket
        raise ValueError("catalog root is outside the configured migration pair")


def previous(admin: Connection) -> Move | None:
    admin.exec_driver_sql(
        f"CREATE TABLE IF NOT EXISTS {TABLE} (singleton boolean "
        "PRIMARY KEY CHECK(singleton), record text NOT NULL)"
    )
    record = cast(
        str | None,
        admin.exec_driver_sql(f"SELECT record FROM {TABLE}").scalar_one_or_none(),
    )
    return Move.model_validate_json(record) if record else None


def save(admin: Connection, move: Move) -> None:
    admin.execute(
        sa.text(
            f"INSERT INTO {TABLE} VALUES (true, :record) ON CONFLICT "
            "(singleton) DO UPDATE SET record=excluded.record"
        ),
        {"record": move.model_dump_json()},
    )
    admin.commit()


def require(admin: Connection, settings: Settings, owner: UUID) -> Move:
    move = previous(admin)
    if move is None or move.id != owner:
        raise ValueError("operation ID does not match the current lake migration")
    settings.check(move)
    return move


@contextmanager
def control(settings: Settings) -> Generator[tuple[Connection, Connection], None, None]:
    # The cluster lock serializes changes to the writer role with backup. All
    # relocation commands also lock the catalog on the backend that changes its
    # data path. Losing either session cannot leave a stale process free to switch.
    with exclusive(settings.catalog) as admin, settings.catalog.connect() as catalog:
        locked = cast(
            bool,
            catalog.execute(
                sa.text("SELECT pg_try_advisory_lock(:key)"), {"key": LOCK}
            ).scalar_one(),
        )
        if not locked:
            raise RuntimeError("another relocation is using this catalog")
        yield admin, catalog
