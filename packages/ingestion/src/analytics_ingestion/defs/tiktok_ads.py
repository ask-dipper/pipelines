"""TikTok Ads in the reference Dagster consumer, enabled by listing
``tiktok_ads`` in client.yaml with its ``history_start`` day.

One asset per table from the source's manifest (``kit.partitioned``): the
daily ad report partitioned by day in the reporting time zone, the campaigns,
ad groups and ads unpartitioned. A ``schedule`` block adds a refresh at its
``refresh`` cadence, stopped at first, that rereads the ``LATE_DAYS`` before
today, while TikTok still updates attributed conversions.
"""

import os
from collections.abc import Mapping

import dagster as dg
from analytics_client_config.sources import tiktok_ads as tiktok_ads_config

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.tiktok_ads.source import DATASET, LATE_DAYS, windowed

JOB_NAME = "tiktok_ads_load"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.get(tiktok_ads_config.SOURCE)
    if options is None:
        return dg.Definitions()
    job = Load(JOB_NAME, DATASET)
    plan = Plan(options.history_start, job, options.schedule, rerun_days=LATE_DAYS)
    return partitioned_capture(config, env, windowed(config.reporting_time_zone), plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
