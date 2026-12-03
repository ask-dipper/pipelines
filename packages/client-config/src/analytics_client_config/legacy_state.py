"""Payload-free legacy dlt load package detection and migration status sharing."""

from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, cast

from analytics_client_config.environments import RUNTIME_ENVIRONMENTS
from analytics_client_config.migrations import (
    SchemaRename,
    raw_target_name,
    renames_for_source,
)

if TYPE_CHECKING:
    from analytics_client_config import ClientConfig

MIGRATION_STATUS_VARIABLE = "ANALYTICS_MIGRATION_STATUS_FILE"

__all__ = [
    "MIGRATION_STATUS_VARIABLE",
    "pending_legacy_roots",
    "pending_migration_sources",
    "read_pending_status",
    "write_pending_status",
]


def _has_pending_in_dir(entry: Path) -> bool:
    for stage in (
        entry / "normalize" / "extracted",
        entry / "load" / "new",
        entry / "load" / "normalized",
    ):
        if stage.is_dir() and any(
            item for item in stage.iterdir() if not item.name.startswith(".")
        ):
            return True
    return False


def _is_legacy_pipeline(entry: Path, old_schemas: frozenset[str]) -> bool:
    state_file = entry / "state.json"
    try:
        raw = cast(object, json.loads(state_file.read_text(encoding="utf-8")))
    except (OSError, ValueError):
        return True
    if not isinstance(raw, dict):
        return True
    obj = cast(dict[object, object], raw)
    dataset = obj.get("dataset_name")
    if not isinstance(dataset, str) or not dataset.strip():
        return True
    return dataset.strip().lower() in old_schemas


def _pending_in_root(root: Path, old_schemas: frozenset[str] | None) -> bool:
    if not root.is_dir():
        return False
    for entry in root.iterdir():
        if not entry.is_dir() or not _has_pending_in_dir(entry):
            continue
        if old_schemas is None or _is_legacy_pipeline(entry, old_schemas):
            return True
    return False


def _selected_environments(environment: str | None) -> tuple[str, ...]:
    if environment is None:
        return RUNTIME_ENVIRONMENTS
    if environment not in RUNTIME_ENVIRONMENTS:
        raise ValueError(f"Unknown environment: {environment}")
    return (environment,)


def pending_legacy_roots(
    state_root: Path,
    source: str,
    renames: Sequence[SchemaRename],
    environment: str | None = None,
) -> list[Path]:
    """Legacy state folders with uncompleted dlt packages for ``source``."""
    old_schemas = frozenset(rename.old_schema.lower() for rename in renames)
    roots: list[Path] = []
    seen: set[Path] = set()
    target_stem = raw_target_name(source)
    for env_name in _selected_environments(environment):
        canonical_root = state_root / target_stem / env_name
        if canonical_root not in seen and _pending_in_root(canonical_root, old_schemas):
            roots.append(canonical_root)
            seen.add(canonical_root)
        for rename in renames:
            if rename.old_target is None:
                continue
            old_root = state_root / rename.old_target / env_name
            if old_root not in seen and _pending_in_root(old_root, None):
                roots.append(old_root)
                seen.add(old_root)
    return roots


def pending_migration_sources(
    state_root: Path,
    config: ClientConfig,
    environment: str | None = None,
) -> tuple[str, ...]:
    """Sorted enabled sources with pending legacy dlt load packages."""
    found: list[str] = []
    for source in config.sources.enabled:
        renames = renames_for_source(source, config)
        if renames and pending_legacy_roots(
            state_root, source, renames, environment=environment
        ):
            found.append(source)
    return tuple(sorted(found))


def write_pending_status(path: Path, sources: Sequence[str]) -> None:
    """Atomically write payload-free pending migration source names to ``path``."""
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps({"pending_sources": sorted(set(sources))})
    fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=f".{path.name}.")
    tmp = Path(tmp_name)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            _ = handle.write(payload)
        os.replace(tmp, path)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise


def read_pending_status(path: Path) -> tuple[str, ...]:
    """Read pending migration source names from ``path``, or ``()`` if absent."""
    if not path.is_file():
        return ()
    try:
        raw = cast(object, json.loads(path.read_text(encoding="utf-8")))
    except (OSError, ValueError) as error:
        raise ValueError(f"Invalid migration status file {path}: {error}") from error
    if not isinstance(raw, dict):
        raise ValueError(f"Invalid migration status file {path}: expected JSON object")
    obj = cast(dict[object, object], raw)
    sources = obj.get("pending_sources")
    if not isinstance(sources, list):
        raise ValueError(
            f"Invalid migration status file {path}: pending_sources must be a list"
        )
    items = cast(list[object], sources)
    if not all(isinstance(item, str) and bool(item.strip()) for item in items):
        raise ValueError(
            f"Invalid migration status file {path}: "
            "pending_sources must be text strings"
        )
    return tuple(sorted(set(cast(list[str], items))))
