"""Job and schedule for the dlt-native discount source (ADR 0024).

The load job reads an explicit ``[start, end)`` window (or a full sweep) of
discounts, and their redeem codes, into the discount dataset. Nothing
registers unless client.yaml lists ``shopify_discounts``; its ``schedule``
block adds a daily refresh. A sweep, which finds codes added to ended
discounts and shows deletions, runs only by hand: its first run reads every
discount the shop ever had.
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
from analytics_ingestion.shopify.discount_source import (
    DiscountKind,
    DiscountsRun,
    RunReport,
    load_discounts,
)
from analytics_ingestion.shopify.settings import settings_from_env

SOURCE = "shopify_discounts"


class ShopifyDiscountsDltResource(dg.ConfigurableResource):  # pyright: ignore[reportMissingTypeArgument]
    """Loads one run with settings from the runtime environment."""

    def load(self, run: DiscountsRun) -> RunReport:
        return load_discounts(settings_from_env(os.environ, SOURCE), run)


SPEC: LoadSpec[DiscountKind, DiscountsRun, RunReport] = LoadSpec(
    source=SOURCE,
    description=(
        "Raw Shopify code and automatic discounts from the dlt source, with a "
        "version for each change of content, and every redeem code."
    ),
    job_description="Load one window or a full sweep with the discounts source "
    "(manual).",
    resource=ShopifyDiscountsDltResource,
    kinds=("refresh", "reextract", "sweep"),
    default_kind="reextract",
    run=lambda request: DiscountsRun(
        request.run_id, request.kind, request.start, request.end
    ),
    checks={"open_discount_rejects": rejects(lambda report: report.discounts)},
    options=lambda sources: sources.shopify_discounts,
    # Orders name a discount by its code; a day's lag is enough to join them.
    cadence=Cadence(refresh_cron="15 2 * * *"),
)


def build_definitions(config: ClientConfig) -> dg.Definitions:
    return build_load_definitions(SPEC, config)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config())
