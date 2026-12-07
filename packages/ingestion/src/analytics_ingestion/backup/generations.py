"""Publish complete generations last. Retention and freshness use the same index."""

from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID

from analytics_ingestion.backup.archive import Completed, Entry, Manifest, digest
from analytics_ingestion.backup.store import ArchiveStore, Store


def checked_upload(store: Store, key: str, path: Path, entry: Entry) -> None:
    store.write(key, path)
    check = path.with_suffix(".verify")
    try:
        store.read(key, check)
        entry.verify(check)
    finally:
        check.unlink(missing_ok=True)


def publish(store: ArchiveStore, manifest: Manifest, work: Path) -> None:
    prefix = str(manifest.generation) + "/"
    document = work / "manifest"
    document.write_text(manifest.model_dump_json())
    entry = Entry(key="manifest.json", **digest(document))
    checked_upload(store, prefix + entry.key, document, entry)
    marker = Completed(
        generation=manifest.generation, captured=manifest.captured, manifest=entry
    )
    document.write_text(marker.model_dump_json())
    store.write(marker_key(manifest), document)


def marker_key(manifest: Manifest) -> str:
    stamp = manifest.captured.astimezone(UTC).strftime("%Y%m%dT%H%M%S%fZ")
    return f"complete/{stamp}_{manifest.generation}"


def load_manifest(store: ArchiveStore, generation: UUID, work: Path) -> Manifest:
    markers = [
        key
        for key in store.list_keys("complete/")
        if key.endswith("_" + str(generation))
    ]
    if len(markers) != 1:
        raise ValueError("generation has no unique completion marker")
    return read_marked(store, markers[0], work)


def read_marked(store: ArchiveStore, key: str, work: Path) -> Manifest:
    generation = UUID(key.rsplit("_", 1)[1])
    prefix = str(generation) + "/"
    path = work / "metadata"
    store.read(key, path)
    completed = Completed.model_validate_json(path.read_bytes())
    if completed.generation != generation or completed.manifest.key != "manifest.json":
        raise ValueError("completion marker does not identify this generation")
    store.read(prefix + "manifest.json", path)
    completed.manifest.verify(path)
    manifest = Manifest.model_validate_json(path.read_bytes())
    if (
        marker_key(manifest) != key
        or manifest.generation != generation
        or manifest.captured != completed.captured
        or manifest.catalog.key != "catalog.dump"
    ):
        raise ValueError("inconsistent generation manifest")
    return manifest


def fresh(store: ArchiveStore, max_age: timedelta, work: Path) -> Manifest:
    key = max(store.list_keys("complete/"), default=None)
    if key is not None:
        manifest = read_marked(store, key, work)
        age = datetime.now(UTC) - manifest.captured
        if age < timedelta(0):
            raise RuntimeError(
                "backup capture time is in the future; check host clocks"
            )
        if age <= max_age:
            return manifest
    raise RuntimeError(
        "no completed lake backup within the configured recovery interval"
    )


def finish_retirement(store: ArchiveStore, marker: str) -> None:
    complete = marker.removeprefix("retiring/")
    generation = UUID(complete.rsplit("_", 1)[1])
    store.remove("complete/" + complete)
    for key in store.list_keys(str(generation) + "/"):
        store.remove(key)
    store.remove(marker)


def prune(store: ArchiveStore, retention: timedelta, work: Path) -> None:
    for marker in store.list_keys("retiring/"):
        finish_retirement(store, marker)
    markers = sorted(store.list_keys("complete/"))
    cutoff = datetime.now(UTC) - retention
    for key in markers[:-1]:
        stamp = key.removeprefix("complete/").split("_", 1)[0]
        captured = datetime.strptime(stamp, "%Y%m%dT%H%M%S%fZ").replace(tzinfo=UTC)
        if captured >= cutoff:
            break
        # First validate the completion record. Unpublished uploads never expire here.
        read_marked(store, key, work)
        retiring = key.replace("complete/", "retiring/", 1)
        path = work / "retire"
        path.touch()
        store.write(retiring, path)
        finish_retirement(store, retiring)
