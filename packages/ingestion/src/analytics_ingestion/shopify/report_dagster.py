"""Dagster wiring shared by the fixed Shopify reports.

History partitions are shop-date labels, not windows in the reporting zone.
The reporting zone controls schedule ticks and partition availability only.
The loader discovers the shop zone and owns bounded refresh catch-up.
"""

import os
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta

import dagster as dg
from analytics_client_config import ClientConfig, ShopifyReport, Sources
from analytics_client_config.run_tags import STARTABLE
from pydantic import Field

from analytics_ingestion.client import client_config, not_listed
from analytics_ingestion.kit.dagster import (
    BACKGROUND_PRIORITY,
    ScheduleSpec,
    bound,
    build_schedules,
    dataset_tag,
    job_tags,
)
from analytics_ingestion.shopify.dagster import fail_closed
from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.shopify.report_source import ReportRun, load_report
from analytics_ingestion.shopify.reports import ReportKind
from analytics_ingestion.shopify.settings import dataset_name, settings_from_env

# Run monitoring stops a report run that outlives its bounded reads and load.
MAX_RUNTIME = timedelta(minutes=20)


class ShopifyReportConfig(dg.Config):
    """A refresh seed or one shop-local day; end defaults to execution time.

    ``kind`` is always ``refresh``: scheduled runs name it, as for every
    source."""

    start: str | None = Field(
        default=None,
        description="Refresh from this instant's shop-local day: an ISO instant "
        "with a UTC offset. Defaults to client.yaml's schedule.start. Set this "
        "or day, not both.",
    )
    day: str | None = Field(
        default=None,
        description="Reload this one shop-local day, YYYY-MM-DD. Set this or "
        "start, not both.",
    )
    end: str | None = Field(
        default=None,
        description="The instant the run reads up to: an ISO instant with a UTC "
        "offset. Defaults to when the run starts.",
    )
    kind: str = Field(default="refresh", description="Always refresh.")


class ShopifyReportResource(dg.ConfigurableResource):  # pyright: ignore[reportMissingTypeArgument]  # Dagster's ConfigurableResource is generic with no type argument to give.
    """Runtime settings and loading, replaceable with an offline test resource."""

    def load(self, kind: ReportKind, run: ReportRun) -> dict[str, str | int]:
        source = f"shopify_{kind}"
        if not client_config().enabled(source):
            raise ConfigurationError(not_listed(source))
        return load_report(settings_from_env(os.environ, source), kind, run).metadata()


# Both definition modules use the same stateless resource when merged.
RESOURCE = ShopifyReportResource()


def report_run(
    run_id: str, config: ShopifyReportConfig, default_start: datetime | None
) -> ReportRun:
    """Parse the run config. With neither a start nor a day the run refreshes
    from ``default_start``, client.yaml's ``schedule.start``. Without one it
    is refused: a guessed start could publish coverage across days that never
    loaded."""
    if config.kind != "refresh":
        raise ValueError("Report run kind must be refresh")
    if config.start is not None and config.day is not None:
        raise ValueError("Report run takes a start or a day, not both")
    if config.start is None and config.day is None and default_start is None:
        raise ValueError(
            "Set start or day, or the source's schedule.start in client.yaml: "
            "a refresh needs its first day"
        )
    day = date.fromisoformat(config.day) if config.day is not None else None
    if day is not None and day.isoformat() != config.day:
        raise ValueError("Report day must use YYYY-MM-DD")
    return ReportRun(
        run_id=run_id,
        end=bound(config.end)
        if config.end is not None
        else datetime.now(UTC).replace(microsecond=0),
        start=bound(config.start)
        if config.start is not None
        else (default_start if day is None else None),
        day=day,
    )


def _load(
    resource: ShopifyReportResource,
    kind: ReportKind,
    run: tuple[str, ShopifyReportConfig],
    default_start: datetime | None,
) -> dict[str, str | int]:
    return fail_closed(lambda: resource.load(kind, report_run(*run, default_start)))


def _schedules(
    kind: ReportKind, options: ShopifyReport, time_zone: str
) -> list[dg.ScheduleDefinition]:
    """The refresh from ``schedule.start``; reports have no nightly run."""
    source = f"shopify_{kind}"
    spec = ScheduleSpec(
        source=source,
        job=f"{source}_dlt_load",
        op=f"raw__shopify__{source}_raw",
        reconcile_job=None,
        nightly_kind="refresh",
        nightly=False,
        nightly_window=None,
        reconcile=None,
    )
    return build_schedules(spec, options.schedule, time_zone)


@dataclass(frozen=True)
class _Report:
    # The report's client.yaml options, and what its asset holds.
    options: Callable[[Sources], ShopifyReport | None]
    subject: str


# One entry per report kind: adding a report adds its entry here.
_REPORTS: Mapping[ReportKind, _Report] = {
    "sessions": _Report(lambda s: s.shopify_sessions, "sessions report rows"),
    "landing_pages": _Report(
        lambda s: s.shopify_landing_pages, "landing pages report rows"
    ),
    "costs": _Report(lambda s: s.shopify_costs, "cost of goods per sale"),
    "gift_cards": _Report(lambda s: s.shopify_gift_cards, "gift card totals"),
    "store_credit_summaries": _Report(
        lambda s: s.shopify_store_credit_summaries, "store credit balance totals"
    ),
    "store_credit_transactions": _Report(
        lambda s: s.shopify_store_credit_transactions, "store credit transactions"
    ),
    "subscriptions": _Report(lambda s: s.shopify_subscriptions, "subscription counts"),
    "inventory_history": _Report(
        lambda s: s.shopify_inventory_history,
        "stock of each item at each location",
    ),
}


def build_report_definitions(config: ClientConfig, kind: ReportKind) -> dg.Definitions:
    """Register one report's manual load, optional refresh and daily history."""
    report = _REPORTS[kind]
    options = report.options(config.sources)
    if options is None:
        return dg.Definitions()
    source = f"shopify_{kind}"
    asset_key = dg.AssetKey(["raw", "shopify", f"{source}_raw"])
    tags = job_tags(source.replace("_", "-"), MAX_RUNTIME)
    seed = None if options.schedule is None else options.schedule.start

    @dg.asset(
        name=f"{source}_raw",
        key_prefix=["raw", "shopify"],
        group_name="shopify",
        kinds={"dlt", "shopify"},
        description=(
            f"Raw Shopify {report.subject} by shop-local day, with load evidence."
        ),
    )
    # MaterializeResult has no value type when only metadata is emitted.
    def report_asset(  # pyright: ignore[reportUnknownParameterType]  # MaterializeResult's type parameter is unknown when an asset returns no value.
        context: dg.AssetExecutionContext,
        config: ShopifyReportConfig,
        shopify_reports: ShopifyReportResource,
    ) -> dg.MaterializeResult:  # pyright: ignore[reportMissingTypeArgument]  # MaterializeResult's type parameter is unknown when an asset returns no value.
        return dg.MaterializeResult(
            metadata=_load(shopify_reports, kind, (context.run.run_id, config), seed)
        )

    # Dagster's job factory exposes untyped members.
    manual = dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType]  # Dagster's job and sensor builders return partially unknown types.
        name=f"{source}_dlt_load",
        selection=[report_asset],
        tags={**tags, **STARTABLE, **dataset_tag(dataset_name(os.environ, source))},
        executor_def=dg.in_process_executor,
        description="Refresh yesterday, today and the oldest missing day, or reload "
        "one shop-local day.",
    )
    history = _history_job(config, kind, options, asset_key, tags)
    return dg.Definitions(
        assets=[report_asset],
        jobs=[manual, *([history] if history else [])],
        schedules=_schedules(kind, options, config.reporting_time_zone),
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
            metadata=_load(shopify_reports, kind, (context.run.run_id, config), None),
        )

    @dg.daily_partitioned_config(
        start_date=options.history_start.isoformat(),
        timezone=config.reporting_time_zone,
        end_offset=1,
    )
    def day(start: datetime, _end: datetime) -> dict[str, object]:
        return {"ops": {op_name: {"config": {"day": start.date().isoformat()}}}}

    @dg.job(  # pyright: ignore[reportUnknownMemberType]  # Dagster's job and sensor builders return partially unknown types.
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
