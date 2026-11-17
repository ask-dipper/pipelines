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
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

import dagster as dg
from analytics_client_config import Lookback

from analytics_ingestion.client import ClientConfig, client_config, not_listed
from analytics_ingestion.kit.dagster import bound
from analytics_ingestion.shopify.dagster import (
    REJECT_CHECK,
    LoadSpec,
    ScheduledRuns,
    build_load_definitions,
    fail_closed,
    reject_check,
    rejects,
)
from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.shopify.reconcile import ReconcileReport, reconcile
from analytics_ingestion.shopify.settings import settings_from_env
from analytics_ingestion.shopify.source import (
    ExtractionKind,
    OrdersRun,
    RunReport,
    load_orders,
)

SOURCE = "shopify_orders"
HISTORY_JOB_NAME = "shopify_orders_history"
HISTORY_OP_NAME = "shopify_orders_history_week"
# Concurrent readers of a load run whose run config sets none.
WORKERS = 4
# 2026-11-13: the client's busiest week, 125,336 orders with 105,383 of them in one
# day, loaded in 24 minutes at eight readers, within an hour per reader.
HISTORY_WORKERS = 8
RECONCILE_JOB_NAME = "shopify_orders_reconcile_counts"
STATUS_KEY = dg.AssetKey(["raw", "shopify", "shopify_order_source_status"])
COUNTS_CHECK = "counts_match"


class ShopifyOrdersHistoryConfig(dg.Config):
    """One week by creation date; the job's partition sets the bounds."""

    start: str
    end: str
    workers: int = HISTORY_WORKERS


class ShopifyOrdersDltResource(dg.ConfigurableResource):  # pyright: ignore[reportMissingTypeArgument]  # Dagster's ConfigurableResource is generic with no type argument to give.
    """Loads one run with settings from the runtime environment."""

    def load(self, run: OrdersRun) -> RunReport:
        return load_orders(
            settings_from_env(os.environ, SOURCE), run, lookback=self.lookback()
        )

    def lookback(self) -> Lookback:
        """How a lookback reads its window, from client.yaml as the run
        starts. A run of a source that is no longer listed is refused."""
        orders = client_config().sources.shopify_orders
        if orders is None:
            raise ConfigurationError(not_listed(SOURCE))
        return orders.lookback

    def reconcile(self, run_id: str) -> ReconcileReport:
        return reconcile(settings_from_env(os.environ, SOURCE), run_id)


def _refresh_workers(config: ClientConfig) -> dict[str, object]:
    """Scheduled loads read with ``refresh_workers`` concurrent readers."""
    orders = config.sources.shopify_orders
    return {} if orders is None else {"workers": orders.refresh_workers}


SPEC: LoadSpec[ExtractionKind, OrdersRun, RunReport] = LoadSpec(
    source=SOURCE,
    description="Raw Shopify orders from the dlt-native source.",
    job_description="Keep raw orders current: refresh from the cursor, or look "
    "back over an updated_at window.",
    resource=ShopifyOrdersDltResource,
    # Reloading by creation date is the history job's.
    kinds=("refresh", "lookback"),
    window_kind="lookback",
    run=lambda request: OrdersRun(
        request.run_id,
        request.kind,
        request.start,
        request.end,
        WORKERS if request.workers is None else request.workers,
    ),
    checks={REJECT_CHECK: rejects(lambda report: report)},
    options=lambda sources: sources.shopify_orders,
    runs=ScheduledRuns(
        # Reread orders Shopify indexed after the refresh lag, cursor untouched.
        nightly_kind="lookback",
        nightly=True,
        nightly_window=timedelta(hours=26),
        reconcile_job=RECONCILE_JOB_NAME,
        reconcile="weekly",
    ),
    reads_concurrently=True,
    scheduled=_refresh_workers,
)


@dg.op(name=HISTORY_OP_NAME, out={})
def shopify_orders_history_week(
    context: dg.OpExecutionContext,
    config: ShopifyOrdersHistoryConfig,
    shopify_orders: ShopifyOrdersDltResource,
) -> Iterator[dg.AssetMaterialization | dg.AssetCheckEvaluation]:
    """Reload the orders created in one week and report them as a
    materialization of the raw orders asset, which the load job owns."""
    report = fail_closed(
        lambda: shopify_orders.load(
            OrdersRun(
                context.run.run_id,
                "reextract",
                bound(config.start),
                bound(config.end),
                config.workers,
            )
        )
    )
    yield dg.AssetMaterialization(
        asset_key=SPEC.asset_key, metadata=dict(report.metadata())
    )
    check = reject_check(report, datetime.now(UTC))
    yield dg.AssetCheckEvaluation(
        asset_key=SPEC.asset_key,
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
    deps=[SPEC.asset_key],
    description="Confirmed source deletions from weekly count reconciliation.",
    check_specs=[dg.AssetCheckSpec(COUNTS_CHECK, asset=STATUS_KEY)],
)
def shopify_order_source_status(  # pyright: ignore[reportUnknownParameterType]  # MaterializeResult's type parameter is unknown when an asset returns no value.
    context: dg.AssetExecutionContext,
    shopify_orders: ShopifyOrdersDltResource,
) -> dg.MaterializeResult:  # pyright: ignore[reportMissingTypeArgument]  # MaterializeResult's type parameter is unknown when an asset returns no value.
    """Fails its check while any month has a gap or an unconfirmed absence."""
    report = fail_closed(lambda: shopify_orders.reconcile(context.run.run_id))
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


# define_asset_job exposes an untyped third-party return type.
RECONCILE_JOB = dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType]  # Dagster's job and sensor builders return partially unknown types.
    name=RECONCILE_JOB_NAME,
    selection=[shopify_order_source_status],
    tags=SPEC.tags,
    executor_def=dg.in_process_executor,
    description="Compare creation-month counts and mark confirmed deletions.",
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

    @dg.job(  # pyright: ignore[reportUnknownMemberType]  # Dagster's job and sensor builders return partially unknown types.
        name=HISTORY_JOB_NAME,
        config=week,
        tags=SPEC.tags,
        executor_def=dg.in_process_executor,
        description="Reload the orders created in one week. Backfill a range of "
        "weeks to load or reload history; each week loads in its own run.",
    )
    def history() -> None:
        shopify_orders_history_week()

    return history


def build_definitions(config: ClientConfig) -> dg.Definitions:
    history = build_history_job(config)
    return build_load_definitions(
        SPEC,
        config,
        dg.Definitions(
            assets=[shopify_order_source_status],
            jobs=[RECONCILE_JOB, *([history] if history else [])],
        ),
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config())
