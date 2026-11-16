"""Jobs and schedules for the dlt-native customers source (ADR 0024).

The load job reads an explicit ``[start, end)`` window (or a full sweep) into
the customer dataset; the reconcile job confirms deletions after a sweep.
Nothing registers unless client.yaml lists ``shopify_customers``; its
``schedule`` block adds the refresh, nightly sweep and daily reconcile
schedules, and its ``collect_tax_id`` and ``approved_metafields`` options
apply to every load. Both jobs share one exclusive resource, independent of
orders. This module reports coverage and access evidence.
"""

import os

import dagster as dg

from analytics_ingestion.client import (
    ClientConfig,
    ShopifyCustomers,
    client_config,
    not_listed,
)
from analytics_ingestion.shopify.customer_reconcile import (
    MAX_CANDIDATES,
    CustomerReconcileReport,
    reconcile_customers,
)
from analytics_ingestion.shopify.customer_source import (
    CustomerKind,
    CustomersRun,
    RunReport,
    load_customers,
)
from analytics_ingestion.shopify.dagster import (
    REJECT_CHECK,
    LoadSpec,
    ScheduledRuns,
    build_load_definitions,
    fail_closed,
    rejects,
)
from analytics_ingestion.shopify.errors import ConfigurationError
from analytics_ingestion.shopify.settings import settings_from_env

SOURCE = "shopify_customers"
STATUS_KEY = dg.AssetKey(["raw", "shopify", "shopify_customer_source_status"])
ACCESS_CHECK = "field_group_access"
UNCONFIRMED_CHECK = "no_unconfirmed_absence"
RECONCILE_JOB_NAME = "shopify_customers_reconcile"
MAX_CANDIDATES_LIMIT = 5000


class ShopifyCustomersReconcileConfig(dg.Config):
    """Operator override for the fail-closed deletion candidate cap: the
    largest deletion set one run may purge, from 1 to 5000; above it the run
    fails."""

    max_candidates: int = MAX_CANDIDATES


class ShopifyCustomersDltResource(dg.ConfigurableResource):  # pyright: ignore[reportMissingTypeArgument]  # Dagster's ConfigurableResource is generic with no type argument to give.
    """Loads one run with settings from the runtime environment and the
    collection options from client.yaml."""

    def load(self, run: CustomersRun) -> RunReport:
        options = _options()
        return load_customers(
            settings_from_env(os.environ, SOURCE),
            run,
            collect_tax_id=options.collect_tax_id,
            approved_metafields=options.approved_metafields,
        )

    def reconcile(
        self, run_id: str, max_candidates: int = MAX_CANDIDATES
    ) -> CustomerReconcileReport:
        return reconcile_customers(
            settings_from_env(os.environ, SOURCE),
            run_id,
            max_candidates=max_candidates,
        )


def access_check(report: RunReport) -> dg.AssetCheckResult:
    """Warn while Shopify denies or rejects a field group; its columns are NULL."""
    missing = sorted(
        group
        for group, status in report.access.items()
        if status in ("access_denied", "unsupported")
    )
    return dg.AssetCheckResult(
        check_name=ACCESS_CHECK,
        passed=not missing,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={"groups": ",".join(missing)},
    )


SPEC: LoadSpec[CustomerKind, CustomersRun, RunReport] = LoadSpec(
    source=SOURCE,
    description="Raw Shopify customer profiles and children from the dlt source.",
    job_description="Load one window or a full sweep with the customers source "
    "(manual).",
    resource=ShopifyCustomersDltResource,
    kinds=("refresh", "lookback", "reextract", "sweep"),
    default_kind="reextract",
    run=lambda request: CustomersRun(
        request.run_id, request.kind, request.start, request.end
    ),
    checks={
        REJECT_CHECK: rejects(lambda report: report),
        ACCESS_CHECK: lambda report, _now, _name: access_check(report),
    },
    options=lambda sources: sources.shopify_customers,
    runs=ScheduledRuns(
        # The sweep also refreshes summaries that do not advance updatedAt, and
        # covers what a 26-hour lookback would, so customers have no lookback.
        nightly=True,
        reconcile_job=RECONCILE_JOB_NAME,
        # So a confirmed deletion leaves raw within a day of the sweep.
        reconcile="daily",
    ),
)


@dg.asset(
    name="shopify_customer_source_status",
    key_prefix=["raw", "shopify"],
    group_name="shopify",
    kinds={"dlt", "shopify"},
    deps=[SPEC.asset_key],
    description="Customer availability after a full sweep; confirmed deletions purged.",
    check_specs=[dg.AssetCheckSpec(UNCONFIRMED_CHECK, asset=STATUS_KEY)],
)
def shopify_customer_source_status(  # pyright: ignore[reportUnknownParameterType]  # MaterializeResult's type parameter is unknown when an asset returns no value.
    context: dg.AssetExecutionContext,
    config: ShopifyCustomersReconcileConfig,
    shopify_customers: ShopifyCustomersDltResource,
) -> dg.MaterializeResult:  # pyright: ignore[reportMissingTypeArgument]  # MaterializeResult's type parameter is unknown when an asset returns no value.
    def reconcile() -> CustomerReconcileReport:
        if not 1 <= config.max_candidates <= MAX_CANDIDATES_LIMIT:
            raise ValueError(f"max_candidates must be from 1 to {MAX_CANDIDATES_LIMIT}")
        return shopify_customers.reconcile(context.run.run_id, config.max_candidates)

    report = fail_closed(reconcile)
    return dg.MaterializeResult(
        metadata=dict(report.metadata()),
        check_results=[
            dg.AssetCheckResult(
                check_name=UNCONFIRMED_CHECK,
                passed=report.unconfirmed == 0,
                severity=dg.AssetCheckSeverity.WARN,
                metadata={"unconfirmed": report.unconfirmed},
            )
        ],
    )


def _options() -> ShopifyCustomers:
    options = client_config().sources.shopify_customers
    if options is None:
        raise ConfigurationError(not_listed(SOURCE))
    return options


# define_asset_job exposes an untyped third-party return type.
RECONCILE_JOB = dg.define_asset_job(  # pyright: ignore[reportUnknownMemberType]  # Dagster's job and sensor builders return partially unknown types.
    name=RECONCILE_JOB_NAME,
    selection=[shopify_customer_source_status],
    tags=SPEC.tags,
    executor_def=dg.in_process_executor,
    description="Confirm customers a full sweep missed and purge confirmed deletions.",
)


def build_definitions(config: ClientConfig) -> dg.Definitions:
    return build_load_definitions(
        SPEC,
        config,
        dg.Definitions(assets=[shopify_customer_source_status], jobs=[RECONCILE_JOB]),
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config())
