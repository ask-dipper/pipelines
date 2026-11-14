"""Jobs and schedules for the dlt-native orders source (ADR 0024).

The load job keeps raw orders current: a refresh from the dlt cursor, or a
lookback over an explicit ``[start, end)`` of ``updated_at``. The history job
reloads orders by creation date, one partition per week in the reporting time
zone from ``history_start``, so a backfill over any range of weeks runs one
week per run. The reconcile job compares creation-month counts and marks
confirmed deletions. Nothing registers unless client.yaml lists
``shopify_orders``; its ``schedule`` block adds the refresh, nightly lookback
and weekly reconcile schedules, and ``history_start`` adds the history job.
All three jobs share one exclusive resource, so they never write at once.
"""

import os
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import ScheduleSpec, bound
from analytics_ingestion.kit.dagster import build_schedules as source_schedules
from analytics_ingestion.shopify.dagster import REJECT_CHECK, reject_check
from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.shopify.reconcile import ReconcileReport, reconcile
from analytics_ingestion.shopify.settings import settings_from_env
from analytics_ingestion.shopify.source import (
    ExtractionKind,
    OrdersRun,
    RunReport,
    load_orders,
)

JOB_NAME = "shopify_orders_dlt_load"
OP_NAME = "raw__shopify__shopify_orders_raw"
HISTORY_JOB_NAME = "shopify_orders_history"
HISTORY_OP_NAME = "shopify_orders_history_week"
# 2026-11-13: the client's busiest week, 125,336 orders with 105,383 of them in one
# day, loaded in 24 minutes at eight readers, within an hour per reader.
HISTORY_WORKERS = 8
ASSET_KEY = dg.AssetKey(["raw", "shopify", "shopify_orders_raw"])
RECONCILE_JOB_NAME = "shopify_orders_reconcile_counts"
STATUS_KEY = dg.AssetKey(["raw", "shopify", "shopify_order_source_status"])
COUNTS_CHECK = "counts_match"
EXCLUSIVE = {
    "analytics/exclusive-resource": "shopify-orders",
    "dagster/retry_on_asset_or_op_failure": "false",
}
SCHEDULES = ScheduleSpec(
    source="shopify_orders",
    job=JOB_NAME,
    op=OP_NAME,
    reconcile_job=RECONCILE_JOB_NAME,
    refresh_cron="*/5 * * * *",
    # Reread orders Shopify indexed after the refresh lag, cursor untouched.
    nightly_kind="lookback",
    nightly_cron="15 0 * * *",
    nightly_window=timedelta(hours=26),
    reconcile_cron="0 7 * * 0",
)


class ShopifyOrdersDltConfig(dg.Config):
    kind: str
    start: str
    end: str
    workers: int = 4


class ShopifyOrdersHistoryConfig(dg.Config):
    """One week by creation date; the job's partition sets the bounds."""

    start: str
    end: str
    workers: int = HISTORY_WORKERS


class ShopifyOrdersDltResource(dg.ConfigurableResource):  # pyright: ignore[reportMissingTypeArgument]
    """Loads one run with settings from the runtime environment."""

    def load(self, run: OrdersRun) -> RunReport:
        return load_orders(settings_from_env(os.environ), run)

    def reconcile(self, run_id: str) -> ReconcileReport:
        return reconcile(settings_from_env(os.environ), run_id)


@dg.asset(
    name="shopify_orders_raw",
    key_prefix=["raw", "shopify"],
    group_name="shopify",
    kinds={"dlt", "shopify"},
    description="Raw Shopify orders from the dlt-native source.",
    check_specs=[dg.AssetCheckSpec(REJECT_CHECK, asset=ASSET_KEY)],
)
# MaterializeResult's value type parameter is unknown when no value is returned.
def shopify_orders_raw(  # pyright: ignore[reportUnknownParameterType]
    context: dg.AssetExecutionContext,
    config: ShopifyOrdersDltConfig,
    shopify_orders: ShopifyOrdersDltResource,
) -> dg.MaterializeResult:  # pyright: ignore[reportMissingTypeArgument]
    report = _load(shopify_orders, lambda: _run(context.run.run_id, config))
    return dg.MaterializeResult(
        metadata=dict(report.metadata()),
        check_results=[reject_check(report, datetime.now(UTC))],
    )


@dg.op(name=HISTORY_OP_NAME, out={})
def shopify_orders_history_week(
    context: dg.OpExecutionContext,
    config: ShopifyOrdersHistoryConfig,
    shopify_orders: ShopifyOrdersDltResource,
) -> Iterator[dg.AssetMaterialization | dg.AssetCheckEvaluation]:
    """Reload the orders created in one week and report them as a
    materialization of the raw orders asset, which the load job owns."""
    report = _load(
        shopify_orders,
        lambda: OrdersRun(
            context.run.run_id,
            "reextract",
            bound(config.start),
            bound(config.end),
            config.workers,
        ),
    )
    yield dg.AssetMaterialization(asset_key=ASSET_KEY, metadata=dict(report.metadata()))
    check = reject_check(report, datetime.now(UTC))
    yield dg.AssetCheckEvaluation(
        asset_key=ASSET_KEY,
        check_name=check.check_name or REJECT_CHECK,
        passed=check.passed,
        severity=check.severity,
        metadata=check.metadata,
    )


@dg.asset(
    name="shopify_order_source_status",
    key_prefix=["raw", "shopify"],
    group_name="shopify",
    kinds={"dlt", "shopify"},
    deps=[ASSET_KEY],
    description="Confirmed source deletions from weekly count reconciliation.",
    check_specs=[dg.AssetCheckSpec(COUNTS_CHECK, asset=STATUS_KEY)],
)
def shopify_order_source_status(  # pyright: ignore[reportUnknownParameterType]
    context: dg.AssetExecutionContext,
    shopify_orders: ShopifyOrdersDltResource,
) -> dg.MaterializeResult:  # pyright: ignore[reportMissingTypeArgument]
    """Fails its check while any month has a gap or an unconfirmed absence."""
    try:
        report = shopify_orders.reconcile(context.run.run_id)
    except (ValueError, ConfigurationError) as error:
        raise dg.Failure(str(error), allow_retries=False) from None
    metadata = dict(report.metadata())
    return dg.MaterializeResult(
        metadata=metadata,
        check_results=[
            dg.AssetCheckResult(
                check_name=COUNTS_CHECK,
                passed=report.unexplained == 0,
                metadata={key: metadata[key] for key in ("source_only", "unconfirmed")},
            )
        ],
    )


def _load(
    resource: ShopifyOrdersDltResource, run: Callable[[], OrdersRun]
) -> RunReport:
    """Load ``run``; bad run config fails without retries."""
    try:
        return resource.load(run())
    except (ValueError, ConfigurationError) as error:
        raise dg.Failure(str(error), allow_retries=False) from None


def _run(run_id: str, config: ShopifyOrdersDltConfig) -> OrdersRun:
    # Reloading by creation date is the history job's.
    kinds: dict[str, ExtractionKind] = {"refresh": "refresh", "lookback": "lookback"}
    kind = kinds.get(config.kind)
    if kind is None:
        raise ValueError(f"kind must be one of {', '.join(kinds)}")
    return OrdersRun(
        run_id, kind, bound(config.start), bound(config.end), config.workers
    )


# define_asset_job exposes an untyped third-party return type.
JOB = dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType, reportAny]
    name=JOB_NAME,
    selection=[shopify_orders_raw],
    tags=EXCLUSIVE,
    executor_def=dg.in_process_executor,
    description="Keep raw orders current: refresh from the cursor, or look back "
    "over an updated_at window.",
)
RECONCILE_JOB = dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType, reportAny]
    name=RECONCILE_JOB_NAME,
    selection=[shopify_order_source_status],
    tags=EXCLUSIVE,
    executor_def=dg.in_process_executor,
    description="Compare creation-month counts and mark confirmed deletions.",
)


def build_schedules(config: ClientConfig) -> list[dg.ScheduleDefinition]:
    """Refresh, nightly lookback and weekly reconcile, or none before cutover.

    Scheduled loads read with ``refresh_workers`` concurrent readers.
    """
    orders = config.sources.shopify_orders
    if orders is None:
        return []
    return source_schedules(
        SCHEDULES,
        orders.schedule,
        config.reporting_time_zone,
        {"workers": orders.refresh_workers},
    )


def build_history_job(config: ClientConfig) -> dg.JobDefinition | None:
    """Weekly creation-date reloads from the week holding ``history_start``,
    Monday to Monday in the reporting time zone, or None without it. Only
    finished weeks are partitions; the refresh covers the current one."""
    orders = config.sources.shopify_orders
    if orders is None or orders.history_start is None:
        return None
    local = orders.history_start.astimezone(ZoneInfo(config.reporting_time_zone))
    monday = (local - timedelta(days=local.weekday())).date()

    @dg.weekly_partitioned_config(
        start_date=monday.isoformat(),
        timezone=config.reporting_time_zone,
        day_offset=1,
    )
    def week(start: datetime, end: datetime) -> dict[str, object]:
        bounds = {"start": start.isoformat(), "end": end.isoformat()}
        return {"ops": {HISTORY_OP_NAME: {"config": bounds}}}

    @dg.job(  # pyright: ignore[reportUnknownMemberType]
        name=HISTORY_JOB_NAME,
        config=week,
        tags=EXCLUSIVE,
        executor_def=dg.in_process_executor,
        description="Reload the orders created in one week. Backfill a range of "
        "weeks to load or reload history; each week loads in its own run.",
    )
    def history() -> None:
        shopify_orders_history_week()

    return history


def build_definitions(config: ClientConfig) -> dg.Definitions:
    if not config.enabled("shopify_orders"):
        return dg.Definitions()
    history = build_history_job(config)
    return dg.Definitions(
        assets=[shopify_orders_raw, shopify_order_source_status],
        jobs=[JOB, RECONCILE_JOB, *([history] if history else [])],
        schedules=build_schedules(config),
        resources={"shopify_orders": ShopifyOrdersDltResource()},
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config())
