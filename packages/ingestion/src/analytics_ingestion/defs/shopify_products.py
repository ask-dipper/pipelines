"""Job and schedules for the dlt-native product catalog source (ADR 0024).

The load job reads an explicit ``[start, end)`` window (or a full sweep) of
products and collections into the product dataset. Nothing registers unless
client.yaml lists ``shopify_products``; its ``schedule`` block adds the
refresh and nightly sweep schedules. The source has no reconcile job: a
complete sweep shows which records Shopify no longer has.
"""

import os
from datetime import UTC, datetime

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import ScheduleSpec, bound
from analytics_ingestion.kit.dagster import build_schedules as source_schedules
from analytics_ingestion.shopify.dagster import reject_check
from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.shopify.product_settings import product_settings_from_env
from analytics_ingestion.shopify.product_source import (
    ProductKind,
    ProductsRun,
    RunReport,
    load_products,
)

JOB_NAME = "shopify_products_dlt_load"
OP_NAME = "raw__shopify__shopify_products_raw"
ASSET_KEY = dg.AssetKey(["raw", "shopify", "shopify_products_raw"])
PRODUCT_REJECT_CHECK = "open_product_rejects"
COLLECTION_REJECT_CHECK = "open_collection_rejects"
EXCLUSIVE = {
    "analytics/exclusive-resource": "shopify-products",
    "dagster/retry_on_asset_or_op_failure": "false",
}
SCHEDULES = ScheduleSpec(
    source="shopify_products",
    job=JOB_NAME,
    op=OP_NAME,
    reconcile_job=None,
    # A catalog changes slowly, and each change read adds a version.
    refresh_cron="5 * * * *",
    # The sweep reads again what does not advance updatedAt and shows deletions.
    nightly_kind="sweep",
    nightly_cron="45 1 * * *",
    nightly_window=None,
    reconcile_cron=None,
)


class ShopifyProductsDltConfig(dg.Config):
    start: str
    end: str
    kind: str = "reextract"


class ShopifyProductsDltResource(dg.ConfigurableResource):  # pyright: ignore[reportMissingTypeArgument]
    """Loads one run with settings from the runtime environment."""

    def load(self, run: ProductsRun) -> RunReport:
        return load_products(product_settings_from_env(os.environ), run)


@dg.asset(
    name="shopify_products_raw",
    key_prefix=["raw", "shopify"],
    group_name="shopify",
    kinds={"dlt", "shopify"},
    description=(
        "Raw Shopify products, variants and collections from the dlt source, "
        "with a version for each change of content."
    ),
    check_specs=[
        dg.AssetCheckSpec(PRODUCT_REJECT_CHECK, asset=ASSET_KEY),
        dg.AssetCheckSpec(COLLECTION_REJECT_CHECK, asset=ASSET_KEY),
    ],
)
# MaterializeResult's value type parameter is unknown when no value is returned.
def shopify_products_raw(  # pyright: ignore[reportUnknownParameterType]
    context: dg.AssetExecutionContext,
    config: ShopifyProductsDltConfig,
    shopify_products: ShopifyProductsDltResource,
) -> dg.MaterializeResult:  # pyright: ignore[reportMissingTypeArgument]
    try:
        report = shopify_products.load(_run(context.run.run_id, config))
    except (ValueError, ConfigurationError) as error:
        raise dg.Failure(str(error), allow_retries=False) from None
    now = datetime.now(UTC)
    return dg.MaterializeResult(
        metadata=dict(report.metadata()),
        check_results=[
            reject_check(report.products, now, PRODUCT_REJECT_CHECK),
            reject_check(report.collections, now, COLLECTION_REJECT_CHECK),
        ],
    )


def _run(run_id: str, config: ShopifyProductsDltConfig) -> ProductsRun:
    kinds: dict[str, ProductKind] = {
        "refresh": "refresh",
        "reextract": "reextract",
        "sweep": "sweep",
    }
    kind = kinds.get(config.kind)
    if kind is None:
        raise ValueError(f"kind must be one of {', '.join(kinds)}")
    return ProductsRun(run_id, kind, bound(config.start), bound(config.end))


# define_asset_job exposes an untyped third-party return type.
JOB = dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType, reportAny]
    name=JOB_NAME,
    selection=[shopify_products_raw],
    tags=EXCLUSIVE,
    executor_def=dg.in_process_executor,
    description="Load one window or a full sweep with the products source (manual).",
)


def build_schedules(config: ClientConfig) -> list[dg.ScheduleDefinition]:
    """Refresh and nightly sweep, or none."""
    products = config.sources.shopify_products
    if products is None:
        return []
    return source_schedules(SCHEDULES, products.schedule, config.reporting_time_zone)


def build_definitions(config: ClientConfig) -> dg.Definitions:
    if not config.enabled("shopify_products"):
        return dg.Definitions()
    return dg.Definitions(
        assets=[shopify_products_raw],
        jobs=[JOB],
        schedules=build_schedules(config),
        resources={"shopify_products": ShopifyProductsDltResource()},
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config())
