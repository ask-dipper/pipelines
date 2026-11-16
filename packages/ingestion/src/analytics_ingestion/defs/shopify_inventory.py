"""Job and schedule for the dlt-native inventory source (ADR 0024).

Every run sweeps locations, inventory items, levels, transfers and shipments
into the inventory dataset. Nothing registers unless client.yaml lists
``shopify_inventory``; its ``schedule`` block adds the sweep schedule at the
``schedule.refresh`` cadence. History resolves to that cadence.
"""

import os
from typing import Literal

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.shopify.dagster import (
    Check,
    LoadSpec,
    ScheduledRuns,
    build_load_definitions,
    rejects,
)
from analytics_ingestion.shopify.inventory_source import (
    ENTITIES,
    InventoryRun,
    RunReport,
    load_inventory,
)
from analytics_ingestion.shopify.settings import settings_from_env

SOURCE = "shopify_inventory"


class ShopifyInventoryDltResource(dg.ConfigurableResource):  # pyright: ignore[reportMissingTypeArgument]  # Dagster's ConfigurableResource is generic with no type argument to give.
    """Loads one run with settings from the runtime environment."""

    def load(self, run: InventoryRun) -> RunReport:
        return load_inventory(settings_from_env(os.environ, SOURCE), run)


def _entity_rejects(connection: str) -> Check[RunReport]:
    return rejects(lambda report: report.entities[connection])


SPEC: LoadSpec[Literal["sweep"], InventoryRun, RunReport] = LoadSpec(
    source=SOURCE,
    description=(
        "Raw Shopify locations, inventory items, stock levels, transfers and "
        "shipments from the dlt source, with a version for each change of content."
    ),
    job_description="Sweep Shopify inventory with the inventory source (manual).",
    resource=ShopifyInventoryDltResource,
    # Every run sweeps. Scheduled runs carry a start, as for every source; a
    # sweep checks it and reads everything.
    kinds=("sweep",),
    default_kind="sweep",
    run=lambda request: InventoryRun(request.run_id, request.end),
    # One reject check per entity, by its connection name.
    checks={
        f"open_{entity.record}_rejects": _entity_rejects(entity.listing.connection)
        for entity in ENTITIES
    },
    options=lambda sources: sources.shopify_inventory,
    # Each sweep adds a version of every level whose stock changed.
    runs=ScheduledRuns(refresh_kind="sweep"),
)


def build_definitions(config: ClientConfig) -> dg.Definitions:
    return build_load_definitions(SPEC, config)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config())
