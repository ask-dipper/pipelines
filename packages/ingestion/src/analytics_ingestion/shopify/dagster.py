"""Dagster wiring the Shopify load sources share (ADR 0024).

``build_load_definitions`` registers a load source from its ``LoadSpec``.
Every name follows the source's client.yaml name, such as ``shopify_products``:

* the asset ``raw/shopify/<source>_raw``, computed by the op
  ``raw__shopify__<source>_raw``;
* the manual load job ``<source>_dlt_load``, which reads an explicit
  ``[start, end)`` window, or sweeps, by run ``kind``;
* the resource key ``<source>``, the source's ``Loader``, which tests replace
  with a subclass that loads from a fake shop;
* the exclusive-resource tag, which every job that writes the source carries
  so that its writers never run at once.

Schedules come from ``kit.dagster.build_schedules`` once client.yaml gives the
source a ``schedule`` block: the refresh at the cadence ``schedule.refresh``
names, plus the nightly and reconcile runs ``LoadSpec.runs`` adds (ADR 0040).
Bad run configuration fails without retries.
"""

import os
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal, Protocol, TypeGuard

import dagster as dg
from analytics_client_config import ClientConfig, Schedule, Sources
from analytics_client_config.run_tags import STARTABLE
from pydantic import Field

from analytics_ingestion.kit.dagster import (
    ScheduleSpec,
    bound,
    build_schedules,
    dataset_tag,
    job_tags,
)
from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.shopify.load_cycle import CycleReport, MetaValue
from analytics_ingestion.shopify.settings import dataset_name

REJECT_CHECK = "open_rejects"
REJECT_GRACE = timedelta(hours=24)


def reject_check(
    report: CycleReport, now: datetime, name: str = REJECT_CHECK
) -> dg.AssetCheckResult:
    """Warn while any reject is open; fail once one has been open a day."""
    oldest = report.oldest_open_reject
    if oldest is None:
        return dg.AssetCheckResult(check_name=name, passed=True)
    overdue = now - oldest > REJECT_GRACE
    return dg.AssetCheckResult(
        check_name=name,
        passed=False,
        severity=dg.AssetCheckSeverity.ERROR if overdue else dg.AssetCheckSeverity.WARN,
        metadata={
            "open_rejects": report.open_rejects,
            "oldest_hours": round((now - oldest).total_seconds() / 3600, 1),
        },
    )


def fail_closed[T](load: Callable[[], T]) -> T:
    """Run ``load``; bad run configuration fails the step without retries."""
    try:
        return load()
    except (ValueError, ConfigurationError) as error:
        raise dg.Failure(str(error), allow_retries=False) from None


def _now() -> datetime:
    return datetime.now(UTC).replace(microsecond=0)


class Reported(Protocol):
    def metadata(self) -> Mapping[str, MetaValue]: ...


class Loader[RunT, ReportT](Protocol):
    """Loads one run; each source's resource class implements it."""

    def load(self, run: RunT) -> ReportT: ...


class SourceOptions(Protocol):
    @property
    def schedule(self) -> Schedule | None: ...


# An asset check over a run's report: the report, the check time and the
# check's name.
type Check[ReportT] = Callable[[ReportT, datetime, str], dg.AssetCheckResult]


def rejects[ReportT](select: Callable[[ReportT], CycleReport]) -> Check[ReportT]:
    """The open-rejects check of the load cycle ``select`` picks."""
    return lambda report, now, name: reject_check(select(report), now, name)


@dataclass(frozen=True)
class LoadRequest[KindT: str]:
    """One parsed run: its kind and window, and the readers it sets, if any."""

    run_id: str
    kind: KindT
    start: datetime
    end: datetime
    workers: int | None


class ShopifyLoadConfig(dg.Config):
    """One load run. With no settings it refreshes the source from where the
    last run stopped until now; with a window it rereads that window."""

    start: str | None = Field(
        default=None,
        description="Start of a window to reread: an ISO instant with a UTC "
        "offset, in whole seconds. Leave it out to refresh from where the last "
        "run stopped; the first refresh starts at client.yaml's schedule.start.",
    )
    end: str | None = Field(
        default=None,
        description="End of the run, exclusive: an ISO instant with a UTC "
        "offset, in whole seconds. Defaults to when the run starts.",
    )
    kind: str | None = Field(
        default=None,
        description="The kind of run, as the job's description lists them. "
        "Defaults to a refresh, or with a start to a reread of the window.",
    )
    workers: int | None = Field(
        default=None,
        description="Concurrent readers, at least 1. Only orders accept it.",
    )


@dataclass(frozen=True)
class ScheduledRuns:
    """The runs a source's schedules start besides the refresh, whose cadence
    client.yaml names; see ``kit.dagster.ScheduleSpec``. The default is the
    refresh alone."""

    nightly_kind: str = "sweep"
    nightly: bool = False
    nightly_window: timedelta | None = None
    refresh_kind: str = "refresh"
    reconcile_job: str | None = None
    reconcile: Literal["daily", "weekly"] | None = None


@dataclass(frozen=True)
class LoadSpec[KindT: str, RunT, ReportT: Reported]:
    """What differs between the Shopify load sources."""

    # The source's name in client.yaml; every Dagster name derives from it.
    source: str
    description: str
    job_description: str
    resource: type[Loader[RunT, ReportT]]
    # The run kinds the load job accepts, and the one that rereads a given
    # window. A run with no start gets the frequent kind, ``runs.refresh_kind``.
    kinds: tuple[KindT, ...]
    window_kind: KindT
    run: Callable[[LoadRequest[KindT]], RunT]
    checks: Mapping[str, Check[ReportT]]
    options: Callable[[Sources], SourceOptions | None]
    runs: ScheduledRuns = ScheduledRuns()
    # Whether a run may set its concurrent readers, ``workers``.
    reads_concurrently: bool = False
    # Run config every scheduled load carries.
    scheduled: Callable[[ClientConfig], Mapping[str, object]] | None = None

    @property
    def job_name(self) -> str:
        return f"{self.source}_dlt_load"

    @property
    def op_name(self) -> str:
        return f"raw__shopify__{self.source}_raw"

    @property
    def asset_key(self) -> dg.AssetKey:
        return dg.AssetKey(["raw", "shopify", f"{self.source}_raw"])

    @property
    def tags(self) -> dict[str, str]:
        """One writer of the source at a time, without automatic retries."""
        return job_tags(self.source.replace("_", "-"), None)

    def loads_with(self, resource: object) -> TypeGuard[Loader[RunT, ReportT]]:
        return isinstance(resource, self.resource)

    def request(
        self, run_id: str, config: ShopifyLoadConfig, client: ClientConfig
    ) -> RunT:
        """Parse the run config into the source's run."""
        return self.run(self.parse(run_id, config, client))

    def parse(
        self, run_id: str, config: ShopifyLoadConfig, client: ClientConfig
    ) -> LoadRequest[KindT]:
        """The run the config asks for. With no settings it is the source's
        frequent kind until now; with a start and no kind it rereads that
        window."""
        default = self.runs.refresh_kind if config.start is None else self.window_kind
        name = config.kind or default
        kind = next((kind for kind in self.kinds if kind == name), None)
        if kind is None:
            raise ValueError(f"kind must be one of {', '.join(self.kinds)}")
        if config.workers is not None and not self.reads_concurrently:
            raise ValueError(f"workers does not apply to {self.source}")
        end = _now() if config.end is None else bound(config.end)
        start = self._start(kind, config.start, end, client)
        return LoadRequest(run_id, kind, start, end, config.workers)

    def _start(
        self, kind: KindT, given: str | None, end: datetime, client: ClientConfig
    ) -> datetime:
        """The run's start. A sweep reads everything and ignores it. A refresh
        resumes from its cursor and needs it only the first time, when it is
        client.yaml's ``schedule.start``: reading all history by default could
        take hours, so nothing guesses. Any other kind rereads a window."""
        if given is not None:
            return bound(given)
        if kind == "sweep":
            return end
        if kind != "refresh":
            raise ValueError(f"A {kind} run rereads a window; set start")
        options = self.options(client.sources)
        if options is None or options.schedule is None:
            raise ValueError(
                f"Set start, or sources.{self.source}.schedule.start in "
                "client.yaml: the first refresh needs somewhere to start"
            )
        return options.schedule.start

    def schedules(self, config: ClientConfig) -> list[dg.ScheduleDefinition]:
        """The source's schedules, or none without a schedule block."""
        options = self.options(config.sources)
        if options is None:
            return []
        runs = self.runs
        spec = ScheduleSpec(
            source=self.source,
            job=self.job_name,
            op=self.op_name,
            reconcile_job=runs.reconcile_job,
            nightly_kind=runs.nightly_kind,
            nightly=runs.nightly,
            nightly_window=runs.nightly_window,
            reconcile=runs.reconcile,
            refresh_kind=runs.refresh_kind,
        )
        extra = None if self.scheduled is None else self.scheduled(config)
        return build_schedules(
            spec, options.schedule, config.reporting_time_zone, extra
        )


def build_load_definitions[KindT: str, RunT, ReportT: Reported](
    spec: LoadSpec[KindT, RunT, ReportT],
    config: ClientConfig,
    owned: dg.Definitions | None = None,
) -> dg.Definitions:
    """The source's asset, load job and schedules, with the ``owned``
    definitions that also write it, or nothing unless client.yaml lists it."""
    if not config.enabled(spec.source):
        return dg.Definitions()
    # The asset's own ``config`` parameter is its run config.
    client = config

    @dg.asset(
        name=f"{spec.source}_raw",
        key_prefix=["raw", "shopify"],
        group_name="shopify",
        kinds={"dlt", "shopify"},
        description=spec.description,
        check_specs=[
            dg.AssetCheckSpec(name, asset=spec.asset_key) for name in spec.checks
        ],
        required_resource_keys={spec.source},
    )
    # MaterializeResult's value type parameter is unknown when no value is
    # returned; an asset with checks has no single output to type it by.
    def load(  # pyright: ignore[reportUnknownParameterType]  # MaterializeResult's type parameter is unknown when an asset returns no value.
        context: dg.AssetExecutionContext, config: ShopifyLoadConfig
    ) -> dg.MaterializeResult:  # pyright: ignore[reportMissingTypeArgument]  # MaterializeResult's type parameter is unknown when an asset returns no value.
        # Dagster exposes each resource as an untyped attribute named by its key.
        resource: object = getattr(context.resources, spec.source)  # pyright: ignore[reportAny]  # Dagster exposes resources as dynamic attributes.
        if not spec.loads_with(resource):
            raise TypeError(f"Resource {spec.source} is not a {spec.resource}")
        report = fail_closed(
            lambda: resource.load(spec.request(context.run.run_id, config, client))
        )
        now = datetime.now(UTC)
        return dg.MaterializeResult(
            metadata=dict(report.metadata()),
            check_results=[
                check(report, now, name) for name, check in spec.checks.items()
            ],
        )

    # define_asset_job exposes an untyped third-party return type.
    job = dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType]  # Dagster's job and sensor builders return partially unknown types.
        name=spec.job_name,
        selection=[load],
        tags={
            **spec.tags,
            **STARTABLE,
            **dataset_tag(dataset_name(os.environ, spec.source)),
        },
        executor_def=dg.in_process_executor,
        description=spec.job_description,
    )
    loads = dg.Definitions(
        assets=[load],
        jobs=[job],
        schedules=spec.schedules(config),
        resources={spec.source: spec.resource()},
    )
    return loads if owned is None else dg.Definitions.merge(loads, owned)
