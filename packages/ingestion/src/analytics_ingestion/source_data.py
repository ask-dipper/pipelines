"""What a source owns in the warehouse and on disk, its deletion (ADR 0061),
the declared columns its raw tables lack (ADR 0066) and what an upgrade of
its raw data would do (ADR 0075).

``source_drop`` deletes what a source turned off left behind. It finds what
the source owns from the toolkit's registry of sources and the client
repository's pipes, not from loaded jobs, so it works once the source is
off: client.yaml no longer lists it, and its jobs are gone.
"""

import re
import shutil
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

import dlt
from analytics_client_config import (
    CONNECTION_SOURCES,
    SOURCE_NAMES,
    load,
    renames_for_source,
)

from analytics_ingestion.client_pipes.check import dataset_name as check_dataset
from analytics_ingestion.client_pipes.load import dataset_name as pipe_dataset
from analytics_ingestion.client_pipes.pipe import NAME as PIPE_NAME
from analytics_ingestion.client_pipes.repository import ever_published
from analytics_ingestion.declared_columns import declared
from analytics_ingestion.kit.add_columns import add_columns, missing_columns
from analytics_ingestion.kit.drop import drop_coverage, drop_dataset, drop_staging
from analytics_ingestion.kit.migration_gates import sync_pending_status
from analytics_ingestion.kit.migration_plan import (
    CONFLICT,
    REFUSE,
    RenamePlan,
    legacy_home,
    plan_target,
)
from analytics_ingestion.kit.migrations import MigrationResult, migrate_target
from analytics_ingestion.kit.runtime import (
    Target,
    dataset_name,
    resource_tag,
    target,
    target_name,
)
from analytics_ingestion.registry import default_registry

CONNECTION = re.compile(r"([a-z][a-z_]*)\.([a-z][a-z0-9_]*)")
# Connection sources whose toolkit staging reads every connection at once,
# stg_<source>__<entity> (ADR 0067). Other connection sources have no toolkit
# staging.
SHARED_STAGING = default_registry().shared_staging


@dataclass(frozen=True)
class Owned:
    """What source ``source`` owns, as its jobs name it."""

    source: str
    # Its kit target: the state folder, and on the local target its DuckDB file.
    target: str
    # Its raw dataset, and for a pipe the scratch its checks load.
    datasets: tuple[str, ...]
    # The toolkit's staging views are stg_<staging>__<entity>; None for a pipe.
    staging: str | None
    # The exclusive-resource tag of its loads and reconciliations.
    resource: str
    # Its assets' keys start with this.
    assets: tuple[str, ...]
    pipe: bool


@dataclass(frozen=True)
class Dropped:
    """What a drop deleted, by kind."""

    datasets: list[str]
    staging: list[str]
    coverage: int
    state: bool


def owned(env: Mapping[str, str], source: str) -> Owned | None:
    """What ``source`` owns: a source of the toolkit's, a named connection,
    or a pipe the client repository has or once had.
    None for a name the toolkit doesn't know."""
    resource = resource_tag(source)
    assets = ("raw", *source.split("."))
    if source in SOURCE_NAMES and source not in CONNECTION_SOURCES:
        return Owned(
            source,
            target_name(source),
            (dataset_name(source),),
            source,
            resource,
            assets,
            pipe=False,
        )
    connection = CONNECTION.fullmatch(source)
    if connection is not None and connection[1] in CONNECTION_SOURCES:
        name = connection[2]
        datasets = (dataset_name(source),)
        staging = _connection_staging(env, connection[1], name)
        return Owned(
            source,
            target_name(source),
            datasets,
            staging,
            resource,
            assets,
            pipe=False,
        )
    if PIPE_NAME.fullmatch(source) and ever_published(env, source):
        return pipe_owned(source)
    return None


def _connection_staging(env: Mapping[str, str], listed: str, name: str) -> str | None:
    """The staging a connection's drop deletes: for a source whose staging is
    shared, the source's once no other connection is left; None otherwise."""
    if listed not in SHARED_STAGING:
        return None
    others = [
        found
        for found in load(env).sources.enabled
        if found.startswith(f"{listed}.") and found != f"{listed}.{name}"
    ]
    return None if others else listed


def pipe_owned(pipe: str) -> Owned:
    """What client pipe ``pipe`` owns."""
    datasets = (pipe_dataset(pipe), check_dataset(pipe))
    resource = f"pipe-{pipe.replace('_', '-')}"
    return Owned(pipe, pipe, datasets, None, resource, ("raw", pipe), pipe=True)


def local_warehouse(env: Mapping[str, str]) -> Path:
    return Path(env.get("DUCKDB_PATH", "/var/lib/analytics/working/warehouse.duckdb"))


def _drop_staging(env: Mapping[str, str], where: Target, key: str | None) -> list[str]:
    if key is None:
        return []
    schema = f"{where.environment}_staging"
    if where.warehouse is not None:
        return drop_staging(where.destination(), schema, key)
    # Local dbt builds in a separate file. It can outlive the raw file.
    database = local_warehouse(env)
    if not database.is_file():
        return []
    return drop_staging(dlt.destinations.duckdb(str(database)), schema, key)


def drop_source(env: Mapping[str, str], what: Owned) -> Dropped:
    """Delete what ``what`` owns in the warehouse and its state folder.
    Raises ``DropFailed`` when the warehouse refuses."""
    where = target(env, what.target)
    datasets: list[str] = []
    staging = _drop_staging(env, where, what.staging)
    coverage = 0
    destination = where.existing()
    if destination is not None:
        datasets = [d for d in what.datasets if drop_dataset(destination, d)]
        coverage = drop_coverage(destination, what.source)
    state = where.root.is_dir()
    if state:
        shutil.rmtree(where.root)
    return Dropped(datasets, staging, coverage, state)


def conflicted(env: Mapping[str, str], source: str) -> bool:
    """Whether ``source`` has data under both a legacy and its current name."""
    plans = plan_target(env, source, renames_for_source(source, load(env)))
    return any(plan.action == CONFLICT for plan in plans)


def migrate_source(
    env: Mapping[str, str], source: str, *, replace_current: bool = False
) -> list[MigrationResult]:
    """Execute declared raw schema migrations for ``source``.
    ``replace_current`` keeps the legacy copy where the source has data under
    both its legacy and its current name, and deletes the source's coverage
    records, which may claim days only the dropped copy held (ADR 0041)."""
    config = load(env)
    renames = renames_for_source(source, config)
    _ = sync_pending_status(env, config)
    what = owned(env, source)
    if replace_current and what is not None and conflicted(env, source):
        # First, so a run that stops halfway claims too little, not too much.
        destination = target(env, what.target).existing()
        if destination is not None:
            _ = drop_coverage(destination, what.source)
    try:
        return migrate_target(env, source, renames, replace_current=replace_current)
    finally:
        _ = sync_pending_status(env, config)


def add_declared_columns(env: Mapping[str, str], source: str) -> dict[str, list[str]]:
    """Add to ``source``'s existing raw tables the columns it declares that
    they lack (``kit.add_columns``); the names added, by table. The caller
    migrates the source's legacy raw schemas first (``defs.raw_upgrade``)."""
    what = owned(env, source)
    columns = declared(source)
    if what is None or columns is None:
        raise ValueError(f"{source} declares no columns")
    destination = target(env, what.target).existing()
    if destination is None:
        return {}
    return add_columns(destination, what.datasets[0], columns)


@dataclass(frozen=True)
class UpgradePlan:
    """What ``raw_upgrade`` would do for a source, and whether it would stop."""

    migrations: list[RenamePlan]
    # The declared columns it would add, by table. Empty while a migration
    # would stop the run, which adds nothing then.
    add: dict[str, list[str]]

    @property
    def blocked(self) -> bool:
        return any(plan.action in (CONFLICT, REFUSE) for plan in self.migrations)


def plan_upgrade(env: Mapping[str, str], source: str) -> UpgradePlan:
    """What migrating ``source``'s legacy raw schemas and adding its declared
    columns would do. Changes nothing."""
    what = owned(env, source)
    if what is None:
        raise ValueError(f"{source} is not a source the toolkit knows")
    renames = renames_for_source(source, load(env))
    plans = plan_target(env, source, renames)
    columns = declared(source)
    plan = UpgradePlan(plans, {})
    if columns is None or plan.blocked:
        return plan
    # The columns go on the tables a migration moves or has yet to move, so
    # read them where they are now.
    where, dataset = target(env, what.target), what.datasets[0]
    for rename, found in zip(renames, plans, strict=True):
        if found.legacy_rows:
            where, dataset = legacy_home(env, source, rename), found.old_schema
    destination = where.existing()
    if destination is None:
        return plan
    return UpgradePlan(plans, missing_columns(destination, dataset, columns))
