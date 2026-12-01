"""Roster in the reference Dagster consumer, enabled by listing ``roster`` in
client.yaml with its ``history_start`` day.

One asset per table from the source's manifest (``kit.partitioned``):
attributions, referral rewards and clicks partitioned by day, contacts a
snapshot. A ``schedule`` block adds a refresh of today and yesterday, with
every contact, at its ``refresh`` cadence, stopped at first.
"""

import os
from collections.abc import Mapping
from datetime import timedelta

import dagster as dg
from analytics_client_config.sources import roster as roster_config

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.roster.source import DATASET, ROSTER

JOB_NAME = "roster_load"
# On 2026-11-17 a run over recent days took 15 to 30 minutes, most of it
# rewards updated in the last hours.
MAX_RUNTIME = timedelta(hours=2)


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.get(roster_config.SOURCE)
    if options is None:
        return dg.Definitions()
    job = Load(JOB_NAME, DATASET)
    plan = Plan(options.history_start, job, options.schedule, max_runtime=MAX_RUNTIME)
    return partitioned_capture(config, env, ROSTER, plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
