"""The ShopifyQL reports in the reference Dagster consumer.

Each report listed in client.yaml with its ``history_start`` day is one
source (``report_source.windowed``) with one table, partitioned by day in
the reporting time zone (``kit.partitioned``). A ``schedule`` block adds a
refresh of today and yesterday at its ``refresh`` cadence, stopped at first.
"""

from collections.abc import Callable, Mapping

import dagster as dg
from analytics_client_config import HISTORY_TRIM_SOURCES, Sources, Windowed
from analytics_client_config.sources import shopify as shopify_config

from analytics_ingestion.client import ClientConfig
from analytics_ingestion.defs.shopify_retention import guard_load
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.shopify.report_source import windowed
from analytics_ingestion.shopify.reports import ReportKind
from analytics_ingestion.shopify.settings import SETTINGS_NAME, dataset_name

# Each report's client.yaml options.
OPTIONS: Mapping[ReportKind, Callable[[Sources], Windowed | None]] = {
    "sessions": lambda s: s.get(shopify_config.SESSIONS),
    "landing_pages": lambda s: s.get(shopify_config.LANDING_PAGES),
    "costs": lambda s: s.get(shopify_config.COSTS),
    "inventory_history": lambda s: s.get(shopify_config.INVENTORY_HISTORY),
    "gift_cards": lambda s: s.get(shopify_config.GIFT_CARDS),
    "store_credit_summaries": lambda s: s.get(shopify_config.STORE_CREDIT_SUMMARIES),
    "store_credit_transactions": lambda s: s.get(
        shopify_config.STORE_CREDIT_TRANSACTIONS
    ),
    "subscriptions": lambda s: s.get(shopify_config.SUBSCRIPTIONS),
}
# Days one backfill or plain catch-up run reads, sized to each report's
# per-day ShopifyQL query volume.
DAYS_PER_RUN: Mapping[ReportKind, int] = {
    "inventory_history": 3,
    "costs": 7,
    "store_credit_transactions": 7,
    "sessions": 14,
    "landing_pages": 14,
    "gift_cards": 30,
    "store_credit_summaries": 30,
    "subscriptions": 30,
}
SHOPIFYQL_BUDGET = "shopifyql"


def build_report_definitions(
    config: ClientConfig, env: Mapping[str, str], kind: ReportKind
) -> dg.Definitions:
    """One report's table asset, its ``shopify_<kind>_load`` job and its
    optional refresh schedule."""
    options = OPTIONS[kind](config.sources)
    if options is None:
        return dg.Definitions()
    source = f"shopify_{kind}"
    # The load writes the dataset's name in lowercase.
    job = Load(f"{source}_load", dataset_name(env, source).lower())
    plan = Plan(
        options.history_start,
        job,
        options.schedule,
        days_per_run=DAYS_PER_RUN[kind],
        settings=SETTINGS_NAME,
        api_budget=SHOPIFYQL_BUDGET,
    )
    capture = (
        windowed(kind)
        if options.retain_from is None
        else windowed(kind, retain_from=options.retain_from)
    )
    if source in HISTORY_TRIM_SOURCES:
        capture = guard_load(capture, options, config)
    return partitioned_capture(config, env, capture, plan)
