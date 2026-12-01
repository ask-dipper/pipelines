"""Shopify inventory in the reference Dagster consumer, enabled by listing
``shopify_inventory`` in client.yaml.

One asset per table from the source's manifest (``kit.partitioned``):
locations, inventory items, inventory levels, transfers and shipments, each
a snapshot read whole by every run. A ``schedule`` block adds a refresh at its
``refresh`` cadence, stopped at first.
"""

import os
from collections.abc import Mapping

import dagster as dg
from analytics_client_config.sources import shopify as shopify_config

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.shopify.inventory_source import SOURCE, windowed
from analytics_ingestion.shopify.settings import SETTINGS_NAME, dataset_name

JOB_NAME = "shopify_inventory_load"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.get(shopify_config.INVENTORY)
    if options is None:
        return dg.Definitions()
    # The load writes the dataset's name in lowercase.
    job = Load(JOB_NAME, dataset_name(env, SOURCE).lower())
    plan = Plan(None, job, options.schedule, settings=SETTINGS_NAME)
    return partitioned_capture(config, env, windowed(), plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
