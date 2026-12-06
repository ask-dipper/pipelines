"""Refuse stale loads of a source with history trim support, and keep its
writes paused until a trim commits (ADR 0065)."""

from collections.abc import Mapping
from dataclasses import replace
from datetime import datetime
from typing import cast
from zoneinfo import ZoneInfo

import dagster as dg
from analytics_client_config import ClientConfig, Windowed, load
from dlt.extract.source import DltSource

from analytics_ingestion.kit.history_trim import (
    Trim,
    check_applied_floor,
    committed_trim,
)
from analytics_ingestion.kit.windowed import WindowedSource, WindowRead, pipeline


def options_for(config: ClientConfig, listing: str) -> Windowed | None:
    """What ``client.yaml`` sets for ``listing``, a source or
    ``<source>.<connection>``, when it is a windowed source that is on."""
    source, _, connection = listing.partition(".")
    options = config.sources.raw(source)
    if connection:
        options = cast(Mapping[str, object], options or {}).get(connection)
    return options if isinstance(options, Windowed) else None


def guard_load(
    source: WindowedSource, options: Windowed, config: ClientConfig
) -> WindowedSource:
    """Read, and so write, only for a load with current, committed retention
    settings. A package an earlier load left pending completes first: that
    load passed this check, and a trim does not start while one is pending."""
    retained = options.retain_from
    zone = config.reporting_time_zone

    def read(
        env: Mapping[str, str], start: datetime, end: datetime
    ) -> DltSource | WindowRead:
        fresh = load(env, registry=config.sources.registry)
        current = options_for(fresh, source.name)
        latest = current.retain_from if current is not None else None
        if latest != retained or (
            retained is not None and fresh.reporting_time_zone != zone
        ):
            raise dg.Failure(
                f"{source.name}: retention settings changed; start a new load",
                allow_retries=False,
            )
        opened = pipeline(source.name, env)
        try:
            if retained is None:
                check_applied_floor(opened, source.name, retained)
            elif (
                committed_trim(opened, Trim(source.name, retained, ZoneInfo(zone)))
                is None
            ):
                raise ValueError("history trim is still pending")
        except ValueError as error:
            raise dg.Failure(f"{source.name}: {error}", allow_retries=False) from None
        return source.read(env, start, end)

    return replace(source, read=read)
