"""Restore accepts only complete, intact generations and safe lake-relative paths."""

import json
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import cast
from uuid import uuid4

import pytest
from analytics_client_config import parse

from analytics_ingestion.backup import store
from analytics_ingestion.backup.archive import Entry, Manifest, digest, relative_key
from analytics_ingestion.backup.catalog import Catalog
from analytics_ingestion.backup.generations import (
    checked_upload,
    fresh,
    load_manifest,
    prune,
    publish,
)
from analytics_ingestion.backup.operations import check_restore_root
from analytics_ingestion.backup.store import request
from analytics_ingestion.defs.lake_backup import (
    build_definitions,
    lake_backup,
    lake_backup_freshness,
)
from tests.test_lake_maintenance_job import LAKE


def test_backup_hash_verifies_size_and_contents(tmp_path: Path) -> None:
    part = tmp_path / "part"
    part.write_bytes(b"parquet fixture")
    checked = Entry(key="data/orders.parquet", **digest(part))
    checked.verify(part)
    part.write_bytes(b"parquet changed")
    with pytest.raises(ValueError, match="checksum"):
        checked.verify(part)


@pytest.mark.parametrize("name", ["../lake", "/data/file", "x//y", "x/../file", "x\\y"])
def test_reject_paths_outside_generation(name: str) -> None:
    with pytest.raises(ValueError):
        relative_key(name)


class MemoryArchive:
    root = "s3://fixture/backup/"

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.fail_removal = ""

    def read(self, key: str, to: Path) -> None:
        to.write_bytes(self.objects[key])

    def write(self, key: str, source: Path) -> None:
        self.objects[key] = source.read_bytes()

    def list_keys(self, prefix: str = "") -> Iterator[str]:
        yield from [k for k in self.objects if k.startswith(prefix)]

    def remove(self, key: str) -> None:
        if key == self.fail_removal:
            raise OSError("interrupted deletion")
        self.objects.pop(key, None)


def generation(archive: MemoryArchive, age: int, work: Path) -> Manifest:
    catalog = work / "dump"
    catalog.write_bytes(b"synthetic catalog")
    record = Manifest(
        generation=uuid4(),
        captured=datetime.now(UTC) - timedelta(days=age),
        source="/warehouse",
        snapshot=1,
        versions={"toolkit": "test"},
        catalog=Entry(key="catalog.dump", **digest(catalog)),
        files=[],
    )
    checked_upload(
        archive, f"{record.generation}/catalog.dump", catalog, record.catalog
    )
    publish(archive, record, work)
    return record


def test_partial_stale_and_corrupt_generations(tmp_path: Path) -> None:
    archive = MemoryArchive()
    partial = uuid4()
    archive.objects[f"{partial}/catalog.dump"] = b"unfinished"
    with pytest.raises(ValueError, match="completion"):
        load_manifest(archive, partial, tmp_path)
    record = generation(archive, 8, tmp_path)
    with pytest.raises(RuntimeError, match="recovery interval"):
        fresh(archive, timedelta(days=1), tmp_path)
    assert fresh(archive, timedelta(days=10), tmp_path) == record
    key = f"{record.generation}/manifest.json"
    archive.objects[key] = b"broken"
    with pytest.raises(ValueError, match="checksum"):
        load_manifest(archive, record.generation, tmp_path)
    del archive.objects[key]
    with pytest.raises(KeyError):
        load_manifest(archive, record.generation, tmp_path)


def test_retention_resumes_without_removing_partial_uploads(tmp_path: Path) -> None:
    archive = MemoryArchive()
    old = generation(archive, 20, tmp_path)
    newest = generation(archive, 10, tmp_path)
    archive.objects["unknown/partial"] = b"partial"
    archive.fail_removal = f"{old.generation}/catalog.dump"
    with pytest.raises(OSError):
        prune(archive, timedelta(days=1), tmp_path)
    assert list(archive.list_keys("retiring/"))
    assert fresh(archive, timedelta(days=11), tmp_path) == newest
    archive.fail_removal = ""
    prune(archive, timedelta(days=1), tmp_path)
    assert not list(archive.list_keys(str(old.generation)))
    assert not list(archive.list_keys("retiring/"))
    assert "unknown/partial" in archive.objects


def test_redacts_provider_exception() -> None:
    with (
        pytest.raises(OSError, match="download failed") as failure,
        request("download"),
    ):
        raise OSError("synthetic-credential-in-provider-message")
    assert "synthetic-credential" not in str(failure.value)
    assert failure.value.__suppress_context__


def test_schedules_only_for_configured_lake() -> None:
    env = {
        "ANALYTICS_ENVIRONMENT": "production",
        "DUCKLAKE_BACKUP_URI": "s3://archive/client/",
        "DUCKLAKE_BACKUP_CRON": "0 2 * * *",
        "DUCKLAKE_BACKUP_RETENTION_DAYS": "7",
        "DUCKLAKE_BACKUP_MAX_AGE_HOURS": "26",
    }
    config = parse(LAKE)
    definitions = build_definitions(config, env)
    assert (
        definitions.resolve_schedule_def("lake_backup_schedule").cron_schedule
        == "0 2 * * *"
    )
    assert (
        definitions.resolve_schedule_def("lake_backup_freshness_schedule").cron_schedule
        == "15 * * * *"
    )
    assert not build_definitions(config, {}).jobs
    assert not build_definitions(parse(LAKE.replace("ducklake", "snowflake")), env).jobs


def test_archived_settings_are_declared_in_contract() -> None:
    record = Path(__file__).parent / "fixtures" / "lake_backup.json"
    fields = cast(dict[str, str], json.loads(record.read_text()))
    assert fields["backup_job"] == lake_backup.name
    assert fields["freshness_job"] == lake_backup_freshness.name
    # scripts/test_lake_contract.py holds archive_credentials_host_env to the
    # Compose file, which this package's check cannot see.
    assert fields.pop("archive_credentials_host_env")
    assert fields == {
        "backup_job": lake_backup.name,
        "freshness_job": lake_backup_freshness.name,
        "archive_uri_env": store.ARCHIVE_URI,
        "archive_credentials_env": store.ARCHIVE_SETTINGS_PATH,
        "schedule_utc_env": store.SCHEDULE,
        "retention_days_env": store.RETENTION_DAYS,
        "freshness_hours_env": store.MAX_AGE_HOURS,
    }


def test_future_recovery_point_fails_freshness(tmp_path: Path) -> None:
    archive = MemoryArchive()
    generation(archive, -2, tmp_path)
    with pytest.raises(RuntimeError, match="in the future"):
        fresh(archive, timedelta(days=1), tmp_path)


def test_recovery_cannot_write_under_aliased_live_root(tmp_path: Path) -> None:
    live = tmp_path / "live"
    live.mkdir()
    alias = tmp_path / "renamed"
    alias.symlink_to(live, target_is_directory=True)
    with pytest.raises(ValueError, match="outside the active"):
        check_restore_root(str(live / "recovered"), str(alias), "/other/lake")


def test_nonstandard_catalog_writer_cannot_bypass_fence() -> None:
    with pytest.raises(ValueError, match="standard ducklake writer"):
        Catalog({"DUCKLAKE_CATALOG_USER": "another_writer"})
