"""Job and schedules for the dlt-native product catalog source (ADR 0024).

The load job reads an explicit ``[start, end)`` window (or a full sweep) of
products and collections into the product dataset. Nothing registers unless
client.yaml lists ``shopify_products``; its ``schedule`` block adds the
refresh and nightly sweep schedules. The source has no reconcile job: a
complete sweep shows which records Shopify no longer has.
"""

import os

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.shopify.dagster import (
    Cadence,
    LoadSpec,
    build_load_definitions,
    rejects,
)
from analytics_ingestion.shopify.product_source import (
    ProductKind,
    ProductsRun,
    RunReport,
    load_products,
)
from analytics_ingestion.shopify.settings import settings_from_env

SOURCE = "shopify_products"


class ShopifyProductsDltResource(dg.ConfigurableResource):  # pyright: ignore[reportMissingTypeArgument]
    """Loads one run with settings from the runtime environment."""

    def load(self, run: ProductsRun) -> RunReport:
        return load_products(settings_from_env(os.environ, SOURCE), run)


SPEC: LoadSpec[ProductKind, ProductsRun, RunReport] = LoadSpec(
    source=SOURCE,
    description=(
        "Raw Shopify products, variants and collections from the dlt source, "
        "with a version for each change of content."
    ),
    job_description="Load one window or a full sweep with the products source "
    "(manual).",
    resource=ShopifyProductsDltResource,
    kinds=("refresh", "reextract", "sweep"),
    default_kind="reextract",
    run=lambda request: ProductsRun(
        request.run_id, request.kind, request.start, request.end
    ),
    checks={
        "open_product_rejects": rejects(lambda report: report.products),
        "open_collection_rejects": rejects(lambda report: report.collections),
    },
    options=lambda sources: sources.shopify_products,
    cadence=Cadence(
        # A catalog changes slowly, and each change read adds a version.
        refresh_cron="5 * * * *",
        # The sweep reads again what does not advance updatedAt and shows deletions.
        nightly_cron="45 1 * * *",
    ),
)


def build_definitions(config: ClientConfig) -> dg.Definitions:
    return build_load_definitions(SPEC, config)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config())
