"""Declared breaking raw schema renames and canonical raw naming helpers.

Ingestion and dbt resolve the same source declarations before migrating or
checking for unmigrated data.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

from analytics_client_config.sources import (
    DEFAULT_REGISTRY,
    MIGRATION_UNIFY_RAW_SCHEMAS,
)

if TYPE_CHECKING:
    from analytics_client_config import ClientConfig
    from analytics_client_config.sources import SourceRegistry

__all__ = [
    "MIGRATION_UNIFY_RAW_SCHEMAS",
    "SchemaRename",
    "migration_fingerprint",
    "raw_dataset_name",
    "raw_target_name",
    "renames_for_config",
    "renames_for_source",
]


@dataclass(frozen=True)
class SchemaRename:
    """One declared rename of a source's legacy raw schema (and local file)."""

    id: str
    source: str
    old_schema: str
    new_schema: str
    old_target: str | None = None


def raw_target_name(source: str) -> str:
    """State folder and local DuckDB file stem for ``source``."""
    return source.replace(".", "_")


def raw_dataset_name(source: str) -> str:
    """Canonical raw warehouse schema for ``source``."""
    return f"raw_{raw_target_name(source)}"


def _declared_renames(source: str, registry: SourceRegistry) -> Iterator[SchemaRename]:
    listed, _, conn = source.partition(".")
    declaration = registry.declarations.get(listed)
    if declaration is None or declaration.takes_connections != bool(conn):
        return

    target = raw_dataset_name(source)
    for migration_id, schema in declaration.legacy_raw_schemas:
        old_target = None
        if "<connection>" in schema:
            if not conn:
                continue
            schema = schema.replace("<connection>", conn)
            old_target = schema.removeprefix("raw_")
        yield SchemaRename(migration_id, source, schema, target, old_target)


def _collides(rename: SchemaRename, config: ClientConfig) -> bool:
    old_target = rename.old_target
    if old_target in config.pipes:
        return True
    for other in config.sources.enabled:
        if other == rename.source:
            continue
        if old_target is not None and (
            other.partition(".")[2] == rename.source.partition(".")[2]
            or raw_target_name(other) == old_target
        ):
            return True
        for claim in _declared_renames(other, config.sources.registry):
            if claim.old_schema == rename.old_schema or (
                old_target is not None and claim.old_target == old_target
            ):
                return True
    return old_target is not None and config.was_published_pipe(old_target)


def renames_for_source(
    source: str, config: ClientConfig | None = None
) -> tuple[SchemaRename, ...]:
    """Ordered schema renames declared for ``source`` with no competing owner."""
    registry = config.sources.registry if config is not None else DEFAULT_REGISTRY
    return tuple(
        rename
        for rename in _declared_renames(source, registry)
        if rename.old_target not in registry.source_names
        and (config is None or not _collides(rename, config))
    )


def renames_for_config(config: ClientConfig) -> tuple[SchemaRename, ...]:
    """Every declared schema rename across ``config``'s enabled sources."""
    return tuple(
        rename
        for source in config.sources.enabled
        for rename in renames_for_source(source, config)
    )


def migration_fingerprint(renames: Sequence[SchemaRename]) -> str:
    """Deterministic fingerprint of a source's declared schema renames."""
    shape = sorted(
        (
            rename.id,
            rename.source,
            rename.old_schema,
            rename.new_schema,
            rename.old_target,
        )
        for rename in renames
    )
    return hashlib.sha256(json.dumps(shape).encode()).hexdigest()[:16]
