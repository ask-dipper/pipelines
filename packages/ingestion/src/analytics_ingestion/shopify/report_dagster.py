"""Dagster wiring shared by the two fixed Shopify reports.

History partitions are shop-date labels, not windows in the reporting zone.
The reporting zone controls schedule ticks and partition availability only.
The loader discovers the shop zone and owns bounded refresh catch-up.
"""

import os
from collections.abc import Iterator
from datetime import UTC, date, datetime

import dagster as dg
from analytics_client_config import ClientConfig, ShopifyReport

from analytics_ingestion.client import client_config, not_listed
from analytics_ingestion.shopify.dagster import (
    ACTIVE,
    BACKGROUND_PRIORITY,
    REFRESH_PRIORITY,
    bound,
)
from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.shopify.report_settings import report_settings_from_env
from analytics_ingestion.shopify.report_source import ReportRun, load_report
from analytics_ingestion.shopify.reports import ReportKind


class ShopifyReportConfig(dg.Config):
    """A refresh seed or one shop-local day; end defaults to execution time."""

    start: str | None = None
    day: str | None = None
    end: str | None = None


class ShopifyReportResource(dg.ConfigurableResource):  # pyright: ignore[reportMissingTypeArgument]
    """Runtime settings and loading, replaceable with an offline test resource."""

    def load(self, kind: ReportKind, run: ReportRun) -> dict[str, str | int]:
        if not client_config().enabled(f"shopify_{kind}"):
            raise ConfigurationError(not_listed(f"shopify_{kind}"))
        return load_report(
            report_settings_from_env(os.environ, kind), kind, run
        ).metadata()


# Both definition modules use the same stateless resource when merged.
RESOURCE = ShopifyReportResource()


def _load(
    resource: ShopifyReportResource,
    kind: ReportKind,
    run_id: str,
    config: ShopifyReportConfig,
) -> dict[str, str | int]:
    try:
        if (config.start is None) == (config.day is None):
            raise ValueError("Report run requires exactly one of start or day")
        day = date.fromisoformat(config.day) if config.day is not None else None
        if day is not None and day.isoformat() != config.day:
            raise ValueError("Report day must use YYYY-MM-DD")
        run = ReportRun(
            run_id=run_id,
            end=bound(config.end)
            if config.end is not None
            else datetime.now(UTC).replace(microsecond=0),
            start=bound(config.start) if config.start is not None else None,
            day=day,
        )
        return resource.load(kind, run)
    except (ValueError, ConfigurationError) as error:
        raise dg.Failure(str(error), allow_retries=False) from None


def _schedule(
    kind: ReportKind, options: ShopifyReport, time_zone: str
) -> list[dg.ScheduleDefinition]:
    schedule = options.schedule
    if schedule is None:
        return []
    source = f"shopify_{kind}"
    job_name = f"{source}_dlt_load"
    seed = schedule.start.isoformat()

    def refresh(
        context: dg.ScheduleEvaluationContext,
    ) -> Iterator[dg.RunRequest | dg.SkipReason]:
        if context.instance.get_run_records(
            filters=dg.RunsFilter(job_name=job_name, statuses=ACTIVE), limit=1
        ):
            yield dg.SkipReason(f"A dlt {source} run is queued or running")
            return
        end = (
            (context.scheduled_execution_time or datetime.now(UTC))
            .astimezone(UTC)
            .replace(microsecond=0)
        )
        yield dg.RunRequest(
            run_key=f"{job_name}:refresh:{end.isoformat()}",
            run_config={
                "ops": {
                    f"raw__shopify__{source}_raw": {
                        "config": {"start": seed, "end": end.isoformat()}
                    }
                }
            },
            tags=REFRESH_PRIORITY,
        )

    try:
        return [
            dg.ScheduleDefinition(
                name=f"{source}_dlt_refresh_schedule",
                job_name=job_name,
                cron_schedule=schedule.refresh
                or ("20 * * * *" if kind == "sessions" else "30 2 * * *"),
                execution_timezone=time_zone,
                execution_fn=refresh,
                default_status=dg.DefaultScheduleStatus.STOPPED,
            )
        ]
    except dg.DagsterInvalidDefinitionError as error:
        raise ConfigurationError(
            f"Invalid refresh schedule in client.yaml "
            f"sources.{source}.schedule.refresh: {error}"
        ) from None


def build_report_definitions(config: ClientConfig, kind: ReportKind) -> dg.Definitions:
    """Register one report's manual load, optional refresh and daily history."""
    options = (
        config.sources.shopify_sessions
        if kind == "sessions"
        else config.sources.shopify_landing_pages
    )
    if options is None:
        return dg.Definitions()
    source = f"shopify_{kind}"
    asset_key = dg.AssetKey(["raw", "shopify", f"{source}_raw"])
    tags = {
        "analytics/exclusive-resource": source.replace("_", "-"),
        "dagster/retry_on_asset_or_op_failure": "false",
        "dagster/max_runtime": "1200",
    }

    @dg.asset(
        name=f"{source}_raw",
        key_prefix=["raw", "shopify"],
        group_name="shopify",
        kinds={"dlt", "shopify"},
        description=(
            f"Raw Shopify {kind.replace('_', ' ')} report rows by shop-local day, "
            "with load evidence."
        ),
    )
    # MaterializeResult has no value type when only metadata is emitted.
    def report_asset(  # pyright: ignore[reportUnknownParameterType]
        context: dg.AssetExecutionContext,
        config: ShopifyReportConfig,
        shopify_reports: ShopifyReportResource,
    ) -> dg.MaterializeResult:  # pyright: ignore[reportMissingTypeArgument]
        return dg.MaterializeResult(
            metadata=_load(shopify_reports, kind, context.run.run_id, config)
        )

    # Dagster's job factory exposes untyped members.
    manual = dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType, reportAny]
        name=f"{source}_dlt_load",
        selection=[report_asset],
        tags=tags,
        executor_def=dg.in_process_executor,
        description="Refresh from a seed instant, or reload one shop-local day.",
    )
    history = _history_job(config, kind, options, asset_key, tags)
    return dg.Definitions(
        assets=[report_asset],
        jobs=[manual, *([history] if history else [])],
        schedules=_schedule(kind, options, config.reporting_time_zone),
        resources={"shopify_reports": RESOURCE},
    )


def _history_job(
    config: ClientConfig,
    kind: ReportKind,
    options: ShopifyReport,
    asset_key: dg.AssetKey,
    tags: dict[str, str],
) -> dg.JobDefinition | None:
    if options.history_start is None:
        return None
    source = f"shopify_{kind}"
    op_name = f"{source}_history_day"

    @dg.op(name=op_name, out={})
    def history_day(
        context: dg.OpExecutionContext,
        config: ShopifyReportConfig,
        shopify_reports: ShopifyReportResource,
    ) -> Iterator[dg.AssetMaterialization]:
        yield dg.AssetMaterialization(
            asset_key=asset_key,
            metadata=_load(shopify_reports, kind, context.run.run_id, config),
        )

    @dg.daily_partitioned_config(
        start_date=options.history_start.isoformat(),
        timezone=config.reporting_time_zone,
        end_offset=1,
    )
    def day(start: datetime, _end: datetime) -> dict[str, object]:
        return {"ops": {op_name: {"config": {"day": start.date().isoformat()}}}}

    @dg.job(  # pyright: ignore[reportUnknownMemberType]
        name=f"{source}_history",
        config=day,
        tags={**tags, **BACKGROUND_PRIORITY},
        executor_def=dg.in_process_executor,
        description=(
            "Reload one shop-local date label per run; backfill a range for history."
        ),
    )
    def history() -> None:
        history_day()

    return history
