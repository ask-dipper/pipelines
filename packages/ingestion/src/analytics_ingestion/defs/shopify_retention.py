"""Refuse stale Shopify loads and keep source writes paused until a trim commits."""

from collections.abc import Mapping
from dataclasses import replace
from zoneinfo import ZoneInfo

import dagster as dg
from analytics_client_config import ClientConfig, Windowed, load
from analytics_client_config.sources import shopify as shopify_config
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.shopify.history_trim import (
    Trim,
    check_applied_floor,
    committed_trim,
)


def options_for(config: ClientConfig, source: str) -> Windowed | None:
    """The configured options for a Shopify source with trim support."""
    sources = config.sources
    return {
        "shopify_orders": sources.get(shopify_config.ORDERS),
        "shopify_inventory_history": sources.get(shopify_config.INVENTORY_HISTORY),
        "shopify_sessions": sources.get(shopify_config.SESSIONS),
        "shopify_landing_pages": sources.get(shopify_config.LANDING_PAGES),
    }.get(source)


def guard_load(
    source: WindowedSource, options: Windowed, config: ClientConfig
) -> WindowedSource:
    """Open the pipeline only for a load with current, committed retention settings."""
    retained = options.retain_from
    zone = config.reporting_time_zone

    def pipeline(env: Mapping[str, str]) -> Pipeline:
        fresh = load(env)
        current = options_for(fresh, source.name)
        latest = current.retain_from if current is not None else None
        if latest != retained or (
            retained is not None and fresh.reporting_time_zone != zone
        ):
            raise dg.Failure(
                f"{source.name}: retention settings changed; start a new load",
                allow_retries=False,
            )
        opened = source.pipeline(env)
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
        return opened

    return replace(source, pipeline=pipeline)
