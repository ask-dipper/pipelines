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
from typing import cast

import dagster as dg
from analytics_client_config import CONNECTION_SOURCES, Refresh, Windowed

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.defs.shopify_retention import guard_load
from analytics_ingestion.kit.dagster import DEFAULT_MAX_RUNTIME, Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.registry import (
    IngestionRegistry,
    SourceDeclaration,
    default_registry,
)


def _plan(
    declaration: SourceDeclaration,
    options: object,
    job: Load,
    *,
    settings: str | None,
) -> Plan:
    first_day = (
        declaration.first_day_override
        if declaration.first_day_override is not None
        else cast(date | None, getattr(options, "history_start", None))
    )
    schedule = cast(Refresh | None, getattr(options, "schedule", None))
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
    )


def build_source_definitions(
    config: ClientConfig,
    env: Mapping[str, str],
    declaration: SourceDeclaration,
) -> dg.Definitions:
    """Build Dagster definitions for one declared source (or all its connections)."""
    if declaration.name in CONNECTION_SOURCES:
        listed = cast(Mapping[str, object], config.sources.raw(declaration.name) or {})
        found: list[dg.Definitions] = []
        for conn_name, options in listed.items():
            dataset = (
                declaration.dataset(env, conn_name)
                if declaration.dataset is not None
                else f"raw_{declaration.name}_{conn_name}"
            )
            job = Load(f"{declaration.name}_{conn_name}_load", dataset)
            plan = _plan(declaration, options, job, settings=None)
            source = declaration.loader(config, env, conn_name)
            found.append(partitioned_capture(config, env, source, plan))
        return dg.Definitions.merge(*found)

    options = config.sources.raw(declaration.name)
    if options is None:
        return dg.Definitions()
    dataset = (
        declaration.dataset(env, None)
        if declaration.dataset is not None
        else f"raw_{declaration.name}"
    )
    job = Load(f"{declaration.name}_load", dataset)
    settings_override = (
        declaration.connector if declaration.connector != declaration.name else None
    )
    plan = _plan(declaration, options, job, settings=settings_override)
    source = declaration.loader(config, env, None)
    if declaration.history_trim and isinstance(options, Windowed):
        source = guard_load(source, options, config)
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
