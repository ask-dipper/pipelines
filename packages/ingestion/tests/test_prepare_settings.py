"""Verify an encrypted replacement before a directory switch or a key rotation."""

import json
from pathlib import Path

import pytest
from pydantic import TypeAdapter

from analytics_ingestion.kit.prepare_settings import main
from analytics_ingestion.kit.runtime import read_settings


def _read(folder: Path, key: Path, name: str) -> dict[str, object]:
    return read_settings(
        {
            "ANALYTICS_SOURCE_SECRETS_ROOT": str(folder),
            "ANALYTICS_SOURCE_KEY_PATH": str(key),
        },
        name,
    )


@pytest.fixture(scope="module")
def recipient(tmp_path_factory: pytest.TempPathFactory) -> Path:
    key = tmp_path_factory.mktemp("ingestion") / "key.pem"
    main(["create-key", str(key)])
    assert key.stat().st_mode & 0o777 == 0o600
    return key


def _folders(root: Path) -> tuple[Path, Path]:
    before, after = root / "old", root / "new"
    before.mkdir(mode=0o700)
    after.mkdir(mode=0o700)
    return before, after


def test_prepares_empty_directory_and_never_replaces_a_key(
    tmp_path: Path, recipient: Path
) -> None:
    before, after = _folders(tmp_path)
    main(["prepare", str(before), str(after), str(recipient)])
    assert [p.name for p in after.iterdir()] == ["source-settings.pub"]
    marker = after / "source-settings.pub"
    assert marker.read_bytes().startswith(b"-----BEGIN PUBLIC KEY-----")
    original = recipient.stat()
    with pytest.raises(SystemExit, match="already exists"):
        main(["create-key", str(recipient)])
    assert recipient.stat().st_ino == original.st_ino
    assert recipient.stat().st_mtime_ns == original.st_mtime_ns


def test_preserves_originals_verifies_and_rotates(
    tmp_path: Path, recipient: Path
) -> None:
    before, after = _folders(tmp_path)
    original = before / "bigquery_vendor.json"
    data = {"service_account": {"private_key": "fixture-value", "nested": [1, "é"]}}
    text = json.dumps(data)
    _ = original.write_text(text)
    notes = before / ".dipper"
    notes.mkdir(mode=0o700)
    _ = (notes / original.name).write_text("separate owner")
    action = ["prepare", str(before), str(after), str(recipient)]
    main(action)
    sealed = after / original.name
    assert sealed.stat().st_mode & 0o777 == 0o600
    envelope = TypeAdapter(dict[str, str]).validate_json(sealed.read_bytes())
    assert set(envelope) == {"$jwe"}
    assert b"fixture-value" not in sealed.read_bytes()
    assert not (after / ".dipper").exists()
    assert original.read_text() == text
    assert _read(after, recipient, "bigquery_vendor") == data
    contents = sealed.read_bytes()
    main(action)
    assert sealed.read_bytes() == contents
    rotated, other = tmp_path / "rotated", tmp_path / "other.pem"
    rotated.mkdir(mode=0o700)
    main(["create-key", str(other)])
    main(["prepare", str(after), str(rotated), str(other), str(recipient)])
    assert _read(rotated, other, "bigquery_vendor") == data
    assert sealed.read_bytes() == contents
    with pytest.raises(ValueError, match="must match"):
        _ = _read(rotated, recipient, "bigquery_vendor")


def test_interrupted_copy_never_publishes_a_marker_or_replaces_a_mismatch(
    tmp_path: Path, recipient: Path
) -> None:
    before, after = _folders(tmp_path)
    first, last = before / "alpha.json", before / "omega.json"
    _ = first.write_text('{"secret":"original"}')
    _ = last.write_text("private-fixture")
    action = ["prepare", str(before), str(after), str(recipient)]
    with pytest.raises(SystemExit, match="JSON object") as error:
        main(action)
    assert "private-fixture" not in str(error.value)
    assert not (after / "source-settings.pub").exists()
    sealed = after / first.name
    contents = sealed.read_bytes()
    _ = last.write_text('{"token":"another"}')
    _ = first.write_text('{"secret":"changed"}')
    with pytest.raises(SystemExit, match="differs"):
        main(action)
    assert sealed.read_bytes() == contents
    assert not (after / "source-settings.pub").exists()
    _ = first.write_text('{"secret":"original"}')
    main(action)
    assert sealed.read_bytes() == contents
    assert _read(after, recipient, "omega") == {"token": "another"}


def test_refuses_unsafe_paths_and_unexpected_outputs(
    tmp_path: Path, recipient: Path
) -> None:
    before, after = _folders(tmp_path)
    with pytest.raises(SystemExit, match="separate"):
        main(["prepare", str(before), str(before), str(recipient)])
    action = ["prepare", str(before), str(after), str(recipient)]
    after.chmod(0o755)
    with pytest.raises(SystemExit, match="0700"):
        main(action)
    after.chmod(0o700)
    (before / "link.json").symlink_to(recipient)
    with pytest.raises(SystemExit, match="regular"):
        main(action)
    (before / "link.json").unlink()
    _ = (after / "extra.json").write_text('{"secret":"stale"}')
    with pytest.raises(SystemExit, match="unexpected"):
        main(action)
    assert not (after / "source-settings.pub").exists()


def test_rejects_oversized_payloads_before_publication(
    tmp_path: Path, recipient: Path
) -> None:
    before, after = _folders(tmp_path)
    _ = (before / "big.json").write_text(json.dumps({"s": "é" * 25_000}))
    with pytest.raises(SystemExit, match="48 KiB"):
        main(["prepare", str(before), str(after), str(recipient)])
    assert not list(after.iterdir())


def test_unreadable_directory_is_never_treated_as_empty(
    tmp_path: Path, recipient: Path
) -> None:
    before, after = _folders(tmp_path)
    _ = (before / "shopify.json").write_text('{"secret":"fixture"}')
    before.chmod(0o100)
    try:
        with pytest.raises(SystemExit, match="mounts"):
            main(["prepare", str(before), str(after), str(recipient)])
        assert not list(after.iterdir())
    finally:
        before.chmod(0o700)
