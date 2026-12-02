"""Declared breaking raw schema renames and canonical raw naming helpers.

Every breaking raw schema rename lives here once so ingestion can execute
and fingerprint migrations and dbt/ingestion checks can refuse unmigrated
schemas consistently.
"""

from __future__ import annotations

import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass
from typing import TYPE_CHECKING

from analytics_client_config.sources import (
    DEFAULT_REGISTRY,
    MIGRATION_UNIFY_RAW_SCHEMAS,
)

if TYPE_CHECKING:
    from analytics_client_config import ClientConfig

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


def _collides_with_enabled(source: str, conn: str, config: ClientConfig) -> bool:
    if conn in config.pipes:
        return True
    if sum(1 for _, name in config.sources.connections if name == conn) > 1:
        return True
    return any(
        raw_target_name(other) == conn
        for other in config.sources.enabled
        if other != source
    )


def _connection_rename(
    source: str, config: ClientConfig | None
) -> tuple[SchemaRename, ...]:
    listed, _, conn = source.partition(".")
    if listed not in DEFAULT_REGISTRY.connection_sources or not conn:
        return ()
    if conn in DEFAULT_REGISTRY.source_names:
        return ()
    if config is not None and _collides_with_enabled(source, conn, config):
        return ()
    return (
        SchemaRename(
            id=MIGRATION_UNIFY_RAW_SCHEMAS,
            source=source,
            old_schema=f"raw_{conn}",
            new_schema=raw_dataset_name(source),
            old_target=conn,
        ),
    )


def renames_for_source(
    source: str, config: ClientConfig | None = None
) -> tuple[SchemaRename, ...]:
    """Ordered schema renames declared for ``source``."""
    declaration = DEFAULT_REGISTRY.declarations.get(source)
    if declaration is not None and declaration.legacy_raw_schemas:
        target = raw_dataset_name(source)
        return tuple(
            SchemaRename(migration_id, source, old_schema, target)
            for migration_id, old_schema in declaration.legacy_raw_schemas
        )
    if "." in source:
        return _connection_rename(source, config)
    return ()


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
