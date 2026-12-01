"""Shopify orders in the reference Dagster consumer, enabled by listing
``shopify_orders`` in client.yaml with its ``history_start`` day.

One asset per table from the source's manifest (``kit.partitioned``): orders
partitioned by the day they were updated, and the order ID snapshot, which
prunes deleted orders. A ``schedule`` block adds an incremental refresh at
its ``refresh`` cadence, stopped at first: a day's first tick rereads
yesterday and today and lists every order ID; each later tick reads only
orders changed since the last read.
"""

import os
from collections.abc import Mapping
from datetime import timedelta
from zoneinfo import ZoneInfo

import dagster as dg
from analytics_client_config.sources import shopify as shopify_config

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.defs.shopify_retention import guard_load
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.shopify.order_source import SOURCE, windowed
from analytics_ingestion.shopify.report_source import midnight
from analytics_ingestion.shopify.settings import SETTINGS_NAME, dataset_name

JOB_NAME = "shopify_orders_load"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.get(shopify_config.ORDERS)
    if options is None:
        return dg.Definitions()
    # The load writes the dataset's name in lowercase.
    job = Load(JOB_NAME, dataset_name(env, SOURCE).lower())
    plan = Plan(
        options.history_start,
        job,
        options.schedule,
        days_per_run=3,
        # A sale day's first read can take hours (order_source.LIMITS).
        max_runtime=timedelta(hours=6),
        settings=SETTINGS_NAME,
        incremental=True,
    )
    floor = options.retain_from
    source = (
        windowed()
        if floor is None
        else windowed(retain_from=midnight(floor, ZoneInfo(config.reporting_time_zone)))
    )
    return partitioned_capture(config, env, guard_load(source, options, config), plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
