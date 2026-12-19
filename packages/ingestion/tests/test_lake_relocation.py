"""A retry must verify existing destination files before the catalog can switch."""

import json
from pathlib import Path
from typing import cast

import pytest
from analytics_client_config import parse
from analytics_client_config.run_tags import JOB_ROLE, STARTABLE

from analytics_ingestion.backup.store import Disk
from analytics_ingestion.defs.lake_relocation import Approval, build_definitions
from analytics_ingestion.kit.lake_relocation.state import MOVE_BUCKET
from analytics_ingestion.kit.lake_relocation.transfer import copy_inventory
from tests.test_contract import describe
from tests.test_lake_maintenance_job import LAKE


def test_resume_preserves_existing_objects_and_rejects_conflict(tmp_path: Path) -> None:
    source = Disk(tmp_path / "disk")
    destination = Disk(tmp_path / "copy")
    for store in (source, destination):
        store.folder.mkdir()
        store.path("old.parquet").write_bytes(b"retained")
    source.path("new.parquet").write_bytes(b"snapshot")
    files = {"old.parquet": 8, "new.parquet": 8}
    result = copy_inventory(source, destination, files)
    assert (result.copied, result.reused, result.bytes) == (1, 1, 16)
    destination.path("old.parquet").write_bytes(b"conflict")
    with pytest.raises(ValueError, match="conflict"):
        copy_inventory(source, destination, files)
    assert destination.path("old.parquet").read_bytes() == b"conflict"


def test_only_configured_ducklake_clients_offer_the_confirmed_jobs() -> None:
    record = Path(__file__).parent / "fixtures" / "lake_relocation.json"
    contract = cast(dict[str, str], json.loads(record.read_text()))
    env = {"ANALYTICS_ENVIRONMENT": "development", contract["bucket_env"]: "s3://a/b/"}
    assert contract["bucket_env"] == MOVE_BUCKET
    # scripts/test_lake_contract.py holds host_command to scripts/platform,
    # which this package's check cannot see. Nothing else may be listed.
    assert set(contract) == {
        "move_job",
        "rollback_job",
        "confirmation_setting",
        "bucket_env",
        "host_command",
    }
    config = parse(LAKE)
    defs = build_definitions(config, env)
    for key in ("move_job", "rollback_job"):
        job = defs.resolve_job_def(contract[key])
        assert STARTABLE.items() <= job.tags.items()
        assert job.tags.get(JOB_ROLE) == "maintenance"
        assert Approval.model_fields[contract["confirmation_setting"]].is_required()
        # The tag promises a description and described run settings, and
        # the shared contract test loads a client without a move bucket.
        described = describe(defs, contract[key])
        assert str(described["description"] or "").strip()
        settings = [
            declared
            for fields in described["settings"].values()
            for declared in fields.values()
        ]
        assert settings
        assert all(str(found["description"] or "").strip() for found in settings)
    assert not build_definitions(config, {}).jobs
    assert not build_definitions(config, dict(env, ANALYTICS_ENVIRONMENT="ci")).jobs
    assert not build_definitions(parse(LAKE.replace("ducklake", "snowflake")), env).jobs


def test_bad_catalog_size_preserves_target(tmp_path: Path) -> None:
    origin, target = Disk(tmp_path / "source"), Disk(tmp_path / "target")
    origin.folder.mkdir()
    target.folder.mkdir()
    origin.path("part").write_bytes(b"data")
    with pytest.raises(ValueError, match="catalog size"):
        copy_inventory(origin, target, {"part": 8})
    assert not target.path("part").exists()


def test_verifies_the_bytes_visible_to_the_reader(tmp_path: Path) -> None:
    source, writer, reader = (
        Disk(tmp_path / name) for name in ("src", "writer", "reader")
    )
    for store, data in ((source, b"data"), (writer, b"data"), (reader, b"old!")):
        store.folder.mkdir()
        store.path("part").write_bytes(data)
    with pytest.raises(ValueError, match="destination file conflict"):
        copy_inventory(source, writer, {"part": 4}, reader)


def test_a_copied_file_is_as_readable_as_one_the_writer_made(tmp_path: Path) -> None:
    # A reader outside the stack, such as Cube, reads the lake volume as
    # another user: a file rolled back to disk must not be private to ours.
    origin, target = Disk(tmp_path / "source"), Disk(tmp_path / "target")
    origin.folder.mkdir()
    target.folder.mkdir()
    origin.path("part").write_bytes(b"data")
    copy_inventory(origin, target, {"part": 4})
    written = origin.path("part").stat().st_mode & 0o777
    assert target.path("part").stat().st_mode & 0o777 == written
    assert [path.name for path in target.folder.iterdir()] == ["part"]
