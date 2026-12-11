"""Capture one quiescent catalog and restore only into newly allocated targets."""

import logging
import time
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

from analytics_client_config.ducklake_storage import DATA_PATH

from analytics_ingestion.backup.archive import Entry, Manifest, digest
from analytics_ingestion.backup.catalog import Catalog, exclusive, fenced, verify_hold
from analytics_ingestion.backup.generations import (
    checked_upload,
    load_manifest,
    prune,
    publish,
)
from analytics_ingestion.backup.store import (
    RETENTION_DAYS,
    Disk,
    Objects,
    Store,
    backup_store,
    lake_store,
)


def days(env: Mapping[str, str], key: str) -> int:
    number = int(env[key])
    if number < 1:
        raise ValueError(f"{key} must be positive")
    return number


def capture_files(
    lake: Store,
    archive: Objects,
    manifest: Manifest,
    paths: Mapping[str, int],
) -> None:
    with TemporaryDirectory() as temp:
        scratch = Path(temp) / "part"
        for key, expected in sorted(paths.items()):
            lake.read(key, scratch)
            entry = Entry(key=key, **digest(scratch))
            if entry.size != expected:
                raise ValueError(f"catalog size mismatch for {key}")
            checked_upload(archive, f"{manifest.generation}/data/{key}", scratch, entry)
            manifest.files.append(entry)


def backup(env: Mapping[str, str], owner: UUID) -> Manifest:
    archive = backup_store(env)
    lake = lake_store(env, archive)
    catalog = Catalog(env)
    retention = timedelta(days=days(env, RETENTION_DAYS))
    with TemporaryDirectory() as directory, exclusive(catalog) as admin:
        work = Path(directory)
        pause = time.monotonic()
        with fenced(admin, owner):
            captured = datetime.now(UTC)
            boundary, paths = catalog.inventory(lake.root)
            path = work / "catalog"
            catalog.dump(path)
            entry = Entry(key="catalog.dump", **digest(path))
            archive_id = uuid4()
            checked_upload(archive, f"{archive_id}/{entry.key}", path, entry)
            manifest = Manifest(
                generation=archive_id,
                captured=captured,
                snapshot=boundary,
                source=lake.root,
                versions={
                    name: version(name)
                    for name in ("analytics_ingestion", "duckdb", "dlt")
                }
                | {"toolkit": Path("/opt/analytics/VERSION").read_text().strip()},
                catalog=entry,
                files=[],
            )
            capture_files(lake, archive, manifest, paths)
            verify_hold(admin, owner)
            publish(archive, manifest, work)
        logging.getLogger(__name__).info(
            "writer_hold_seconds=%.2f", time.monotonic() - pause
        )
        prune(archive, retention, work)
        return manifest


def overlaps(first: str, second: str) -> bool:
    a = first.rstrip("/") + "/"
    b = second.rstrip("/") + "/"
    return a.startswith(b) or b.startswith(a)


def check_restore_root(target: str, live: str, source: str) -> None:
    if live.startswith("/"):
        live = str(Path(live).resolve())
    if any(overlaps(target, root) for root in (source, live)):
        raise ValueError(
            "restore requires a data root outside the active and backed-up lakes"
        )


def restore(env: Mapping[str, str], generation: UUID, parent: str) -> tuple[str, str]:
    archive = backup_store(env)
    catalog = Catalog(env)
    with TemporaryDirectory() as directory:
        work = Path(directory)
        manifest = load_manifest(archive, generation, work)
        ident = uuid4().hex
        name = "lake_restore_" + ident
        location = parent.rstrip("/") + "/" + name + "/"
        target = lake_store(dict(env, DUCKLAKE_DATA_PATH=location), archive)
        check_restore_root(target.root, env[DATA_PATH], manifest.source)
        if isinstance(target, Disk):
            target.folder.mkdir(parents=True, exist_ok=False)
        elif next(target.list_keys(), None) is not None:
            raise ValueError("restore destination already exists")
        prefix = str(generation) + "/"
        dump = work / "catalog"
        archive.read(prefix + manifest.catalog.key, dump)
        manifest.catalog.verify(dump)
        part = work / "part"
        for file in manifest.files:
            archive.read(prefix + "data/" + file.key, part)
            file.verify(part)
            checked_upload(target, file.key, part, file)
        catalog.create(name)
        catalog.restore(name, dump, target.root)
        return name, target.root
