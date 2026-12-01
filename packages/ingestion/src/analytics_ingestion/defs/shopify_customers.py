"""Shopify customers in the reference Dagster consumer, enabled by listing
``shopify_customers`` in client.yaml with its ``history_start`` day.

One asset per table from the source's manifest (``kit.partitioned``):
customers partitioned by the day they were updated, and the customer ID and
field access snapshots, which every run reads in full. The client's
``collect_tax_id`` and ``approved_metafields`` options apply to every load.
A ``schedule`` block adds a refresh of today and yesterday at its
``refresh`` cadence, stopped at first.
"""

import os
from collections.abc import Mapping

import dagster as dg
from analytics_client_config.sources import shopify as shopify_config

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.shopify.customer_source import SOURCE, windowed
from analytics_ingestion.shopify.settings import SETTINGS_NAME, dataset_name

JOB_NAME = "shopify_customers_load"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.get(shopify_config.CUSTOMERS)
    if options is None:
        return dg.Definitions()
    # The load writes the dataset's name in lowercase.
    job = Load(JOB_NAME, dataset_name(env, SOURCE).lower())
    plan = Plan(options.history_start, job, options.schedule, settings=SETTINGS_NAME)
    source = windowed(options.collect_tax_id, options.approved_metafields)
    return partitioned_capture(config, env, source, plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
