"""Job and schedule for the dlt-native inventory source (ADR 0024).

Every run sweeps locations, inventory items, levels, transfers and shipments
into the inventory dataset. Nothing registers unless client.yaml lists
``shopify_inventory``; its ``schedule`` block adds the sweep schedule, whose
cron ``schedule.refresh`` overrides. History resolves to that cadence.
"""

import os
from datetime import UTC, datetime

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import ScheduleSpec, bound
from analytics_ingestion.kit.dagster import build_schedules as source_schedules
from analytics_ingestion.shopify.dagster import reject_check
from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.shopify.inventory_settings import inventory_settings_from_env
from analytics_ingestion.shopify.inventory_source import (
    ENTITIES,
    InventoryRun,
    RunReport,
    load_inventory,
)

JOB_NAME = "shopify_inventory_dlt_load"
OP_NAME = "raw__shopify__shopify_inventory_raw"
ASSET_KEY = dg.AssetKey(["raw", "shopify", "shopify_inventory_raw"])
EXCLUSIVE = {
    "analytics/exclusive-resource": "shopify-inventory",
    "dagster/retry_on_asset_or_op_failure": "false",
}
SCHEDULES = ScheduleSpec(
    source="shopify_inventory",
    job=JOB_NAME,
    op=OP_NAME,
    reconcile_job=None,
    # Each sweep adds a version of every level whose stock changed.
    refresh_cron="15 * * * *",
    refresh_kind="sweep",
    nightly_kind="sweep",
    nightly_cron=None,
    nightly_window=None,
    reconcile_cron=None,
)
# One reject check per entity, by its connection name.
REJECT_CHECKS = {
    entity.listing.connection: f"open_{entity.record}_rejects" for entity in ENTITIES
}


class ShopifyInventoryDltConfig(dg.Config):
    start: str
    end: str
    kind: str = "sweep"


class ShopifyInventoryDltResource(dg.ConfigurableResource):  # pyright: ignore[reportMissingTypeArgument]
    """Loads one run with settings from the runtime environment."""

    def load(self, run: InventoryRun) -> RunReport:
        return load_inventory(inventory_settings_from_env(os.environ), run)


@dg.asset(
    name="shopify_inventory_raw",
    key_prefix=["raw", "shopify"],
    group_name="shopify",
    kinds={"dlt", "shopify"},
    description=(
        "Raw Shopify locations, inventory items, stock levels, transfers and "
        "shipments from the dlt source, with a version for each change of content."
    ),
    check_specs=[
        dg.AssetCheckSpec(name, asset=ASSET_KEY) for name in REJECT_CHECKS.values()
    ],
)
# MaterializeResult's value type parameter is unknown when no value is returned.
def shopify_inventory_raw(  # pyright: ignore[reportUnknownParameterType]
    context: dg.AssetExecutionContext,
    config: ShopifyInventoryDltConfig,
    shopify_inventory: ShopifyInventoryDltResource,
) -> dg.MaterializeResult:  # pyright: ignore[reportMissingTypeArgument]
    try:
        if config.kind != "sweep":
            raise ValueError("kind must be sweep")
        _ = bound(config.start)
        report = shopify_inventory.load(
            InventoryRun(context.run.run_id, bound(config.end))
        )
    except (ValueError, ConfigurationError) as error:
        raise dg.Failure(str(error), allow_retries=False) from None
    now = datetime.now(UTC)
    return dg.MaterializeResult(
        metadata=dict(report.metadata()),
        check_results=[
            reject_check(report.entities[connection], now, name)
            for connection, name in REJECT_CHECKS.items()
        ],
    )


# define_asset_job exposes an untyped third-party return type.
JOB = dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType, reportAny]
    name=JOB_NAME,
    selection=[shopify_inventory_raw],
    tags=EXCLUSIVE,
    executor_def=dg.in_process_executor,
    description="Sweep Shopify inventory with the inventory source (manual).",
)


def build_schedules(config: ClientConfig) -> list[dg.ScheduleDefinition]:
    """The sweep schedule, or none."""
    inventory = config.sources.shopify_inventory
    if inventory is None:
        return []
    return source_schedules(SCHEDULES, inventory.schedule, config.reporting_time_zone)


def build_definitions(config: ClientConfig) -> dg.Definitions:
    if not config.enabled("shopify_inventory"):
        return dg.Definitions()
    return dg.Definitions(
        assets=[shopify_inventory_raw],
        jobs=[JOB],
        schedules=build_schedules(config),
        resources={"shopify_inventory": ShopifyInventoryDltResource()},
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config())
