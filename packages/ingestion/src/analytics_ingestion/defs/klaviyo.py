"""Klaviyo in the reference Dagster consumer, enabled by listing ``klaviyo``
in client.yaml with its ``history_start`` day.

One asset per table from the source's manifest (``kit.partitioned``):
events, attributions, conversion profiles and daily flow figures
partitioned by day; definitions, list and segment membership and the
campaign values report snapshots. A ``schedule`` block adds a refresh of
today and yesterday, with every snapshot, at its ``refresh`` cadence,
stopped at first.
"""

import os
from collections.abc import Mapping
from datetime import timedelta

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.klaviyo.source import DATASET, KLAVIYO

JOB_NAME = "klaviyo_load"
# In November 2026 one account's day of events took about 20 minutes and a
# read of list and segment membership over an hour.
MAX_RUNTIME = timedelta(hours=4)


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.klaviyo
    if options is None:
        return dg.Definitions()
    job = Load(JOB_NAME, DATASET)
    plan = Plan(options.history_start, job, options.schedule, max_runtime=MAX_RUNTIME)
    return partitioned_capture(config, env, KLAVIYO, plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
