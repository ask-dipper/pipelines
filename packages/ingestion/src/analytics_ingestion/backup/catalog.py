"""Postgres catalog capture and a crash-durable maintenance window for the writer."""

import os
import subprocess
import time
from collections.abc import Generator, Iterator, Mapping
from contextlib import contextmanager
from pathlib import Path
from typing import cast
from uuid import UUID

import sqlalchemy as sa
from sqlalchemy.engine import Connection

from analytics_ingestion.backup.archive import relative_key

LOCK = 0x4455424B
HOLD = "public.ducklake_backup_hold"
ROOT = "key='data_path' AND scope IS NULL"
FILES = """
WITH files AS (
    SELECT table_id, path, path_is_relative, file_size_bytes
    FROM lake.ducklake_data_file
    UNION ALL
    SELECT table_id, path, path_is_relative, file_size_bytes
    FROM lake.ducklake_delete_file
)
SELECT DISTINCT s.path, t.path, f.path, f.file_size_bytes,
       (s.path_is_relative AND t.path_is_relative AND f.path_is_relative)
FROM files f
JOIN lake.ducklake_table t USING (table_id)
JOIN lake.ducklake_schema s USING (schema_id)
"""


class Catalog:
    def __init__(self, env: Mapping[str, str]) -> None:
        if env["DUCKLAKE_CATALOG_USER"] != "ducklake":
            raise ValueError("maintenance requires the standard ducklake writer role")
        self.url = sa.URL.create(
            "postgresql+psycopg2",
            username="dagster",
            password=env["DAGSTER_POSTGRES_PASSWORD"],
            host=env["DUCKLAKE_CATALOG_HOST"],
            port=int(env["DUCKLAKE_CATALOG_PORT"]),
            database=env["DUCKLAKE_CATALOG_DATABASE"],
        )
        self.tools = Path(env.get("DUCKLAKE_PG_TOOLS", "/opt/catalog-tools"))

    @contextmanager
    def connect(self, database: str | None = None) -> Generator[Connection, None, None]:
        engine = sa.create_engine(
            self.url.set(database=database), poolclass=sa.pool.NullPool
        )
        with engine.connect() as conn:
            yield conn

    def command(self, command: str, database: str, args: list[str]) -> None:
        env = dict(
            os.environ,
            PGHOST=str(self.url.host),
            PGPORT=str(self.url.port),
            PGUSER="dagster",
            PGPASSWORD=str(self.url.password),
            PGDATABASE=database,
        )
        subprocess.run(
            [
                self.tools / "loader",
                "--library-path",
                self.tools,
                self.tools / command,
                *args,
            ],
            env=env,
            check=True,
        )

    def dump(self, path: Path) -> None:
        self.command(
            "pg_dump", str(self.url.database), ["--format=custom", "--file", str(path)]
        )

    def create(self, name: str) -> None:
        # Names are generated internally and interpolated as SQL identifiers.
        if name != "lake_restore_" + UUID(hex=name.removeprefix("lake_restore_")).hex:
            raise ValueError("invalid restore database")
        with self.connect("postgres") as admin:
            admin.execution_options(isolation_level="AUTOCOMMIT")
            admin.exec_driver_sql(
                f"CREATE DATABASE {name} OWNER ducklake TEMPLATE template0 "
                "CONNECTION LIMIT 0"
            )
            admin.exec_driver_sql(f"REVOKE ALL ON DATABASE {name} FROM PUBLIC")
            admin.exec_driver_sql(
                f"GRANT CONNECT ON DATABASE {name} TO ducklake_reader"
            )

    def restore(self, name: str, dump: Path, root: str) -> None:
        self.command(
            "pg_restore",
            name,
            ["--dbname", name, "--single-transaction", "--exit-on-error", str(dump)],
        )
        with self.connect(name) as conn:
            result = conn.execute(
                sa.text(f"UPDATE lake.ducklake_metadata SET value=:root WHERE {ROOT}"),
                {"root": root.rstrip("/") + "/"},
            )
            if result.rowcount != 1:
                raise ValueError("missing global catalog data path")
            # No expired files were copied. The source queue can include absolute
            # paths to externally added files and must never execute after recovery.
            conn.exec_driver_sql(
                "DELETE FROM lake.ducklake_files_scheduled_for_deletion"
            )
            conn.exec_driver_sql(f"ALTER DATABASE {name} CONNECTION LIMIT -1")
            conn.commit()

    def inventory(self, root: str) -> tuple[int, dict[str, int]]:
        with self.connect() as conn:
            value = cast(
                str,
                conn.execute(
                    sa.text(f"SELECT value FROM lake.ducklake_metadata WHERE {ROOT}")
                ).scalar_one(),
            )
            if value.rstrip("/") != root.rstrip("/"):
                raise ValueError("configured lake root differs from catalog")
            boundary = cast(
                int,
                conn.exec_driver_sql(
                    "SELECT max(snapshot_id) FROM lake.ducklake_snapshot"
                ).scalar_one(),
            )
            for path, relative in cast(
                Iterator[tuple[str, bool]],
                iter(
                    conn.exec_driver_sql(
                        "SELECT path, path_is_relative FROM lake.ducklake_schema UNION "
                        "SELECT path, path_is_relative FROM lake.ducklake_table"
                    )
                ),
            ):
                if not relative:
                    raise ValueError(
                        "backup requires lake-relative catalog directories"
                    )
                if path:
                    relative_key(path.removesuffix("/"))
            paths: dict[str, int] = {}
            for schema, table, file, size, relative in cast(
                Iterator[tuple[str, str, str, int, bool]],
                iter(conn.exec_driver_sql(FILES)),
            ):
                if not relative:
                    raise ValueError("backup requires lake-relative catalog paths")
                key = relative_key(
                    "/".join(p.rstrip("/") for p in (schema, table, file) if p)
                )
                if paths.setdefault(key, size) != size:
                    raise ValueError("catalog assigns conflicting sizes to a file")
            return boundary, paths


@contextmanager
def exclusive(catalog: Catalog) -> Generator[Connection, None, None]:
    with catalog.connect("postgres") as admin:
        acquired = cast(
            bool,
            admin.execute(
                sa.text("SELECT pg_try_advisory_lock(:key)"), {"key": LOCK}
            ).scalar_one(),
        )
        if not acquired:
            raise RuntimeError("another backup or hold recovery is active")
        yield admin


def verify_hold(admin: Connection, owner: UUID) -> None:
    # This transaction uses the original advisory-lock session. A lost session or
    # recovered hold invalidates the capture before its marker can be published.
    recorded = cast(
        object, admin.exec_driver_sql(f"SELECT owner FROM {HOLD}").scalar_one()
    )
    if str(recorded) != str(owner):
        raise RuntimeError("backup hold lost during capture")


def release(admin: Connection, owner: UUID, purpose: str = "backup") -> None:
    admin.rollback()
    with admin.begin():
        admin.exec_driver_sql(
            f"ALTER TABLE {HOLD} ADD COLUMN IF NOT EXISTS "
            "purpose text NOT NULL DEFAULT 'backup'"
        )
        deleted = admin.execute(
            sa.text(f"DELETE FROM {HOLD} WHERE owner=:owner AND purpose=:purpose"),
            {"owner": str(owner), "purpose": purpose},
        )
        if deleted.rowcount != 1:
            raise RuntimeError("hold owner differs; writer state preserved")
        admin.exec_driver_sql("ALTER ROLE ducklake LOGIN")


def acquire(admin: Connection, owner: UUID, purpose: str) -> None:
    admin.exec_driver_sql(
        f"CREATE TABLE IF NOT EXISTS {HOLD} "
        "(singleton boolean PRIMARY KEY CHECK(singleton), owner uuid NOT NULL)"
    )
    admin.exec_driver_sql(
        f"ALTER TABLE {HOLD} ADD COLUMN IF NOT EXISTS "
        "purpose text NOT NULL DEFAULT 'backup'"
    )
    if not admin.exec_driver_sql(
        "SELECT rolcanlogin FROM pg_roles WHERE rolname='ducklake'"
    ).scalar_one():
        existing = admin.exec_driver_sql(
            f"SELECT owner FROM {HOLD}"
        ).scalar_one_or_none()
        raise RuntimeError(
            f"writer login already disabled; recorded hold owner {existing}"
        )
    admin.execute(
        sa.text(
            f"INSERT INTO {HOLD} (singleton,owner,purpose) "
            "VALUES (true, :owner, :purpose)"
        ),
        {"owner": str(owner), "purpose": purpose},
    )
    admin.exec_driver_sql("ALTER ROLE ducklake NOLOGIN")
    admin.commit()


def drain(admin: Connection) -> None:
    until = time.monotonic() + 300
    while admin.exec_driver_sql(
        "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE usename='ducklake')"
    ).scalar_one():
        admin.commit()
        if time.monotonic() >= until:
            raise TimeoutError("writer sessions did not drain within five minutes")
        time.sleep(1)


@contextmanager
def fenced(admin: Connection, owner: UUID) -> Generator[None, None, None]:
    acquire(admin, owner, "backup")
    try:
        drain(admin)
        yield
    finally:
        if not admin.invalidated:
            release(admin, owner)
