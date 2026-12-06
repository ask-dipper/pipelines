"""Build every source's Dagster definitions from its declaration (ADR 0070).

One ``@dg.definitions`` module replaces the per-source ``defs/<source>.py``
files. Each connector declares its ``WindowedSource`` loader and plain-data
scheduling defaults in ``<connector>/source_declaration.py``; this module maps
them onto ``Load``, ``Plan``, and ``partitioned_capture`` in the reference
Dagster consumer.
"""

import os
from collections.abc import Callable, Iterable, Mapping
from datetime import date
from typing import Protocol, cast, runtime_checkable

import dagster as dg
from analytics_client_config import Refresh, Windowed

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.defs.retention import guard_load
from analytics_ingestion.kit.dagster import DEFAULT_MAX_RUNTIME, Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.kit.runtime import dataset_name
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.registry import (
    IngestionRegistry,
    SourceDeclaration,
    default_registry,
)


@runtime_checkable
class _Scheduled(Protocol):
    """Settings with a refresh cadence: every source's, and a Sheets tab's."""

    @property
    def schedule(self) -> Refresh | None: ...


@runtime_checkable
class _Dated(Protocol):
    """A source's settings that name the first day of its history."""

    @property
    def history_start(self) -> date: ...


@runtime_checkable
class _Listed(Protocol):
    """A connection's settings that list its tables by name."""

    @property
    def tables(self) -> Mapping[str, object]: ...


def _schedule(settings: object) -> Refresh | None:
    return settings.schedule if isinstance(settings, _Scheduled) else None


def _plan(
    declaration: SourceDeclaration,
    options: object,
    job: Load,
    *,
    settings: str | None,
) -> Plan:
    first_day = options.history_start if isinstance(options, _Dated) else None
    schedule = _schedule(options)
    table_schedules: Mapping[str, Refresh | None] | None = None
    if declaration.job_per_table and isinstance(options, _Listed):
        table_schedules = {
            name: _schedule(tab) or schedule for name, tab in options.tables.items()
        }
    return Plan(
        first_day,
        job,
        schedule,
        rerun_days=declaration.rerun_days,
        days_per_run=declaration.days_per_run,
        max_runtime=(
            declaration.max_runtime
            if declaration.max_runtime is not None
            else DEFAULT_MAX_RUNTIME
        ),
        settings=settings,
        incremental=declaration.incremental,
        weekly=declaration.weekly,
        weekly_rereads=declaration.weekly_rereads,
        api_budget=declaration.api_budget,
        table_schedules=table_schedules,
        rows=declaration.rows,
    )


def _guarded(
    declaration: SourceDeclaration,
    options: object,
    config: ClientConfig,
    source: WindowedSource,
) -> WindowedSource:
    """``source``, refusing stale loads when it supports a history trim."""
    if declaration.history_trim is None or not isinstance(options, Windowed):
        return source
    return guard_load(source, options, config)


def build_source_definitions(
    config: ClientConfig,
    env: Mapping[str, str],
    declaration: SourceDeclaration,
) -> dg.Definitions:
    """Build Dagster definitions for one declared source (or all its connections)."""
    if declaration.name in config.sources.registry.connection_sources:
        listed = cast(Mapping[str, object], config.sources.raw(declaration.name) or {})
        found: list[dg.Definitions] = []
        settings_override = (
            declaration.connector if declaration.connector != declaration.name else None
        )
        for conn_name, options in listed.items():
            dataset = dataset_name(f"{declaration.name}.{conn_name}")
            job = Load(f"{declaration.name}_{conn_name}_load", dataset)
            plan = _plan(declaration, options, job, settings=settings_override)
            source = declaration.loader(config, env, conn_name)
            source = _guarded(declaration, options, config, source)
            found.append(partitioned_capture(config, env, source, plan))
        return dg.Definitions.merge(*found)

    options = config.sources.raw(declaration.name)
    if options is None:
        return dg.Definitions()
    dataset = dataset_name(declaration.name)
    job = Load(f"{declaration.name}_load", dataset)
    settings_override = (
        declaration.connector if declaration.connector != declaration.name else None
    )
    plan = _plan(declaration, options, job, settings=settings_override)
    source = _guarded(
        declaration, options, config, declaration.loader(config, env, None)
    )
    return partitioned_capture(config, env, source, plan)


def build_definitions(
    config: ClientConfig,
    env: Mapping[str, str],
    *,
    sources: Iterable[str] | None = None,
    registry: IngestionRegistry | None = None,
) -> dg.Definitions:
    """Build Dagster definitions for all (or selected) declared sources."""
    active = registry or default_registry()
    selected = (
        active.declarations.values()
        if sources is None
        else [active.declarations[name] for name in sources]
    )
    built = [build_source_definitions(config, env, decl) for decl in selected]
    if len(built) == 1:
        return built[0]
    return dg.Definitions.merge(*built)


def for_source(
    name: str,
) -> Callable[[ClientConfig, Mapping[str, str]], dg.Definitions]:
    """Build Dagster definitions for one declared source."""
    return lambda config, env: build_definitions(config, env, sources=(name,))


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
