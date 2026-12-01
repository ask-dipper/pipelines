"""Meta Ads in the reference Dagster consumer, enabled by listing
``meta_ads`` in client.yaml with its ``history_start`` day.

One asset per table from the source's manifest (``kit.partitioned``):
objects and insights partitioned by day, the ad account a snapshot. A
``schedule`` block adds a refresh of recent days at its ``refresh`` cadence,
stopped at first. Meta revises conversions for days after the fact, so a
refresh rereads the last week.
"""

import os
from collections.abc import Mapping
from datetime import timedelta

import dagster as dg
from analytics_client_config.sources import meta_ads as meta_ads_config

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.meta_ads.source import DATASET, META_ADS

JOB_NAME = "meta_ads_load"
RERUN_DAYS = 7
MAX_RUNTIME = timedelta(hours=2)


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.get(meta_ads_config.SOURCE)
    if options is None:
        return dg.Definitions()
    job = Load(JOB_NAME, DATASET)
    plan = Plan(
        options.history_start,
        job,
        options.schedule,
        rerun_days=RERUN_DAYS,
        max_runtime=MAX_RUNTIME,
    )
    return partitioned_capture(config, env, META_ADS, plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
