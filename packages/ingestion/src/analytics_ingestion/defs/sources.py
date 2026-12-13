"""Build every source's Dagster definitions from its declaration (ADR 0070).

One ``@dg.definitions`` module replaces the per-source ``defs/<source>.py``
files. Each connector declares its ``WindowedSource`` loader and plain-data
scheduling defaults in ``<connector>/source_declaration.py``; this module maps
them onto ``Plan`` and ``partitioned_capture`` in the reference
Dagster consumer.
"""

import os
from collections.abc import Iterable, Mapping
from datetime import date
from typing import Protocol, cast, runtime_checkable

import dagster as dg
from analytics_client_config import Refresh, Windowed, raw_target_name

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.defs.retention import guard_load
from analytics_ingestion.kit.dagster import DEFAULT_MAX_RUNTIME
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.kit.reads import table_slots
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
    source: WindowedSource,
) -> Plan:
    first_day = options.history_start if isinstance(options, _Dated) else None
    schedule = _schedule(options)
    table_schedules: Mapping[str, Refresh | None] | None = None
    if declaration.job_per_table and isinstance(options, _Listed):
        table_schedules = {name: _schedule(tab) for name, tab in options.tables.items()}
    return Plan(
        first_day,
        f"{raw_target_name(source.name)}_load",
        schedule,
        rerun_days=declaration.rerun_days,
        days_per_run=declaration.days_per_run,
        max_runtime=(
            declaration.max_runtime
            if declaration.max_runtime is not None
            else DEFAULT_MAX_RUNTIME
        ),
        settings=declaration.connector,
        slots=table_slots(source, declaration.reads),
        incremental=declaration.incremental,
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
    name = declaration.name
    options = config.sources.raw(name)
    if options is None:
        return dg.Definitions()
    if name in config.sources.registry.connection_sources:
        listings = cast(Mapping[str, object], options).items()
    else:
        listings = [(None, options)]

    found: list[dg.Definitions] = []
    for connection, settings in listings:
        expected = name if connection is None else f"{name}.{connection}"
        source = declaration.loader(config, env, connection)
        if source.name != expected:
            raise ValueError(f"{expected}: loader returned {source.name}")
        source = _guarded(declaration, settings, config, source)
        plan = _plan(declaration, settings, source)
        found.append(partitioned_capture(config, env, source, plan))
    return dg.Definitions.merge(*found)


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


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
