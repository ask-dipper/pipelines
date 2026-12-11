"""Read current and retained versions with a fresh connection and the reader
identity."""

from collections.abc import Mapping
from pathlib import Path
from typing import cast
from urllib.parse import urlsplit
from uuid import uuid4

import duckdb
import sqlalchemy as sa
from analytics_client_config.ducklake_storage import URL_STYLE, Bucket, read_settings

from analytics_ingestion.backup.archive import relative_key
from analytics_ingestion.backup.store import Disk, Objects, request
from analytics_ingestion.kit.lake_relocation.state import Settings
from analytics_ingestion.kit.lake_relocation.transfer import Location
from analytics_ingestion.kit.migration_gates import sql_client
from analytics_ingestion.kit.runtime import target


def quote(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def snapshots(settings: Settings) -> list[int]:
    env = settings.env
    with settings.catalog.connect() as db:
        # Only versioned rows within the lifetime of this named schema and table.
        rows = cast(
            list[int],
            list(
                db.execute(
                    sa.text(
                        "SELECT DISTINCT v.snapshot_id FROM lake.ducklake_snapshot v "
                        "JOIN lake.ducklake_table t ON "
                        "v.snapshot_id >= t.begin_snapshot "
                        "AND (t.end_snapshot IS NULL OR "
                        "v.snapshot_id < t.end_snapshot) "
                        "JOIN lake.ducklake_schema s ON s.schema_id=t.schema_id "
                        "AND v.snapshot_id >= s.begin_snapshot "
                        "AND (s.end_snapshot IS NULL OR "
                        "v.snapshot_id < s.end_snapshot) "
                        "WHERE s.schema_name=:schema AND t.table_name=:name ORDER BY 1"
                    ),
                    {
                        "schema": env["DUCKLAKE_MOVE_PROBE_SCHEMA"],
                        "name": env["DUCKLAKE_MOVE_PROBE_TABLE"],
                    },
                ).scalars()
            ),
        )
        latest = cast(
            int,
            db.exec_driver_sql(
                "SELECT max(snapshot_id) FROM lake.ducklake_snapshot"
            ).scalar_one(),
        )
        if not rows or rows[-1] != latest:
            raise ValueError("select an existing table for the reader verification")
        # The old cleanup queue may contain paths outside even an otherwise relative
        # lake.
        for path, relative in cast(
            list[tuple[str, bool]],
            db.exec_driver_sql(
                "SELECT path, path_is_relative FROM "
                "lake.ducklake_files_scheduled_for_deletion"
            ).fetchall(),
        ):
            if not relative:
                raise ValueError("cannot relocate an absolute pending deletion")
            relative_key(path)
        return sorted({rows[0], latest})


def attach(
    db: duckdb.DuckDBPyConnection,
    settings: Settings,
    location: Location,
    override: bool,
) -> None:
    env = settings.env
    password = Path(env["DUCKLAKE_MOVE_READER_PASSWORD_PATH"]).read_text().strip()
    db.execute("LOAD postgres")
    db.execute(
        "CREATE SECRET (TYPE POSTGRES, HOST ?, PORT ?, "
        "DATABASE ?, USER 'ducklake_reader', PASSWORD ?)",
        [
            env["DUCKLAKE_CATALOG_HOST"],
            int(env["DUCKLAKE_CATALOG_PORT"]),
            settings.database,
            password,
        ],
    )
    if isinstance(location, Objects):
        secret = read_settings(
            Bucket(location.root, Path(env["DUCKLAKE_MOVE_READER_SETTINGS_PATH"]))
        )
        endpoint = urlsplit(secret.endpoint_url)
        if secret.access_key_id == location.identity:
            raise ValueError("configure a separate reader on the same object store")
        db.execute(
            "CREATE SECRET (TYPE S3, KEY_ID ?, SECRET ?, REGION ?, "
            f"ENDPOINT ?, URL_STYLE '{URL_STYLE}', USE_SSL ?, SCOPE ?)",
            [
                secret.access_key_id,
                secret.secret_access_key,
                secret.region,
                endpoint.netloc,
                endpoint.scheme == "https",
                location.root,
            ],
        )
    option = ", OVERRIDE_DATA_PATH true" if override else ""
    literal = location.root.replace("'", "''")
    db.execute(
        "ATTACH 'ducklake:postgres:' AS lake (DATA_PATH "
        f"'{literal}'{option}, METADATA_SCHEMA 'lake', READ_ONLY)"
    )


def probe(
    settings: Settings,
    location: Location,
    versions: list[int],
    *,
    override: bool = True,
) -> list[tuple[int, int | None]]:
    env = settings.env
    table = ".".join(
        quote(env[name])
        for name in ("DUCKLAKE_MOVE_PROBE_SCHEMA", "DUCKLAKE_MOVE_PROBE_TABLE")
    )
    try:
        with duckdb.connect(config={"threads": 2}) as db:
            attach(db, settings, location, override)
            result: list[tuple[int, int | None]] = []
            for version in versions:
                row = db.execute(
                    "SELECT count(*), bit_xor(hash(t)) FROM (SELECT * "
                    f"FROM lake.{table} AT (VERSION => {version})) t"
                ).fetchone()
                result.append(cast(tuple[int, int | None], row))
            return result
    except duckdb.Error:
        raise RuntimeError(
            "reader could not verify the selected table "
            "and snapshot at the migration root"
        ) from None


def read_location(settings: Settings, location: Location) -> Location:
    if isinstance(location, Disk):
        return location
    return Objects(
        Bucket(location.root, Path(settings.env["DUCKLAKE_MOVE_READER_SETTINGS_PATH"]))
    )


def verify_access(
    settings: Settings, location: Location, paths: Mapping[str, int]
) -> None:
    reader = read_location(settings, location)
    if isinstance(reader, Disk):
        for key, size in paths.items():
            if reader.path(key).stat().st_size != size:
                raise ValueError(f"referenced file has an incorrect size: {key}")
        return
    for key, size in paths.items():
        with request("verify reader access"):
            head = reader.client.head_object(
                Bucket=reader.bucket, Key=reader.prefix + key
            )
            if head["ContentLength"] != size:
                raise ValueError(f"referenced object has an incorrect size: {key}")
    if paths:
        key = next(iter(paths))
        with request("read retained object"):
            stream = reader.client.get_object(
                Bucket=reader.bucket, Key=reader.prefix + key, Range="bytes=0-0"
            )["Body"]
            try:
                if not stream.read(1):
                    raise ValueError("empty retained object")
            finally:
                stream.close()


def writer_smoke(settings: Settings) -> None:
    name = "__lake_move_probe_" + uuid4().hex
    with sql_client(target(settings.env, "lake_move").destination(), "main") as client:
        client.execute_sql("BEGIN")
        try:
            client.execute_sql(
                f"CREATE TABLE main.{name} AS SELECT i FROM range(65536) t(i)"
            )
            if client.execute_sql(f"SELECT count(*) FROM main.{name}") != [(65536,)]:
                raise RuntimeError("writer could not read its test rows")
        finally:
            client.execute_sql("ROLLBACK")
