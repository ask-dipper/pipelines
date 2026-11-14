"""Job and schedule for the dlt-native discount source (ADR 0024).

The load job reads an explicit ``[start, end)`` window (or a full sweep) of
discounts, and their redeem codes, into the discount dataset. Nothing
registers unless client.yaml lists ``shopify_discounts``; its ``schedule``
block adds a daily refresh. A sweep, which finds codes added to ended
discounts and shows deletions, runs only by hand: its first run reads every
discount the shop ever had.
"""

import os
from datetime import UTC, datetime

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import ScheduleSpec, bound
from analytics_ingestion.kit.dagster import build_schedules as source_schedules
from analytics_ingestion.shopify.dagster import reject_check
from analytics_ingestion.shopify.discount_settings import discount_settings_from_env
from analytics_ingestion.shopify.discount_source import (
    DiscountKind,
    DiscountsRun,
    RunReport,
    load_discounts,
)
from analytics_ingestion.shopify.errors import ConfigurationError

JOB_NAME = "shopify_discounts_dlt_load"
OP_NAME = "raw__shopify__shopify_discounts_raw"
ASSET_KEY = dg.AssetKey(["raw", "shopify", "shopify_discounts_raw"])
REJECT_CHECK = "open_discount_rejects"
EXCLUSIVE = {
    "analytics/exclusive-resource": "shopify-discounts",
    "dagster/retry_on_asset_or_op_failure": "false",
}
SCHEDULES = ScheduleSpec(
    source="shopify_discounts",
    job=JOB_NAME,
    op=OP_NAME,
    reconcile_job=None,
    # Orders name a discount by its code; a day's lag is enough to join them.
    refresh_cron="15 2 * * *",
    nightly_kind="sweep",
    nightly_cron=None,
    nightly_window=None,
    reconcile_cron=None,
)


class ShopifyDiscountsDltConfig(dg.Config):
    start: str
    end: str
    kind: str = "reextract"


class ShopifyDiscountsDltResource(dg.ConfigurableResource):  # pyright: ignore[reportMissingTypeArgument]
    """Loads one run with settings from the runtime environment."""

    def load(self, run: DiscountsRun) -> RunReport:
        return load_discounts(discount_settings_from_env(os.environ), run)


@dg.asset(
    name="shopify_discounts_raw",
    key_prefix=["raw", "shopify"],
    group_name="shopify",
    kinds={"dlt", "shopify"},
    description=(
        "Raw Shopify code and automatic discounts from the dlt source, with a "
        "version for each change of content, and every redeem code."
    ),
    check_specs=[dg.AssetCheckSpec(REJECT_CHECK, asset=ASSET_KEY)],
)
# MaterializeResult's value type parameter is unknown when no value is returned.
def shopify_discounts_raw(  # pyright: ignore[reportUnknownParameterType]
    context: dg.AssetExecutionContext,
    config: ShopifyDiscountsDltConfig,
    shopify_discounts: ShopifyDiscountsDltResource,
) -> dg.MaterializeResult:  # pyright: ignore[reportMissingTypeArgument]
    try:
        report = shopify_discounts.load(_run(context.run.run_id, config))
    except (ValueError, ConfigurationError) as error:
        raise dg.Failure(str(error), allow_retries=False) from None
    return dg.MaterializeResult(
        metadata=dict(report.metadata()),
        check_results=[reject_check(report.discounts, datetime.now(UTC), REJECT_CHECK)],
    )


def _run(run_id: str, config: ShopifyDiscountsDltConfig) -> DiscountsRun:
    kinds: dict[str, DiscountKind] = {
        "refresh": "refresh",
        "reextract": "reextract",
        "sweep": "sweep",
    }
    kind = kinds.get(config.kind)
    if kind is None:
        raise ValueError(f"kind must be one of {', '.join(kinds)}")
    return DiscountsRun(run_id, kind, bound(config.start), bound(config.end))


# define_asset_job exposes an untyped third-party return type.
JOB = dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType, reportAny]
    name=JOB_NAME,
    selection=[shopify_discounts_raw],
    tags=EXCLUSIVE,
    executor_def=dg.in_process_executor,
    description="Load one window or a full sweep with the discounts source (manual).",
)


def build_schedules(config: ClientConfig) -> list[dg.ScheduleDefinition]:
    """The daily refresh, or none."""
    discounts = config.sources.shopify_discounts
    if discounts is None:
        return []
    return source_schedules(SCHEDULES, discounts.schedule, config.reporting_time_zone)


def build_definitions(config: ClientConfig) -> dg.Definitions:
    if not config.enabled("shopify_discounts"):
        return dg.Definitions()
    return dg.Definitions(
        assets=[shopify_discounts_raw],
        jobs=[JOB],
        schedules=build_schedules(config),
        resources={"shopify_discounts": ShopifyDiscountsDltResource()},
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config())
