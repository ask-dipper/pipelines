"""Klaviyo in the reference Dagster consumer, enabled by listing ``klaviyo``
in client.yaml with its ``history_start`` day.

One asset per table from the source's manifest (``kit.partitioned``):
events, attributions, conversion profiles and daily flow figures
partitioned by day; definitions, list and segment membership and the
campaign values report snapshots, and the list of every profile id, which
prunes deleted and merged profiles. A ``schedule`` block adds a refresh of
today and yesterday, with every snapshot but segment membership and the
profile ids, at its ``refresh`` cadence, and a run of those two alone early
each Sunday, both stopped at first. Segment membership, about 52 million rows
on one account in November 2026, takes 13 to 20 hours at Klaviyo's rate
limit, too long to read every day.
"""

import os
from collections.abc import Mapping
from datetime import timedelta

import dagster as dg
from analytics_client_config.sources import klaviyo as klaviyo_config

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.klaviyo.source import DATASET, KLAVIYO

JOB_NAME = "klaviyo_load"
# In November 2026 one account's day of events took about 20 minutes and a
# read of list membership, its catch-all lists excluded, about half an hour.
MAX_RUNTIME = timedelta(hours=4)
# Both read every profile the account has, 100 a request.
WEEKLY = frozenset({"segment_members", "profile_ids"})


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.get(klaviyo_config.SOURCE)
    if options is None:
        return dg.Definitions()
    job = Load(JOB_NAME, DATASET)
    plan = Plan(
        options.history_start,
        job,
        options.schedule,
        max_runtime=MAX_RUNTIME,
        weekly=WEEKLY,
    )
    return partitioned_capture(config, env, KLAVIYO, plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
