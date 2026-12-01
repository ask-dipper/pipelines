"""Postscript in the reference Dagster consumer, enabled by listing
``postscript`` in client.yaml with its ``history_start`` day.

One asset per table from the source's manifest (``kit.partitioned``):
subscribers partitioned by day of update; keywords and the list of every
subscriber id, which prunes removed subscribers, snapshots. A ``schedule``
block adds a refresh of today and yesterday, with the keywords, at its
``refresh`` cadence, and a run of the subscriber ids alone early each
Sunday, both stopped at first. Postscript pages subscribers 25 at a time:
the 1.9 million of one shop in November 2026 are about 77,000 requests,
hours of reading, too long to read every day.
"""

import os
from collections.abc import Mapping
from datetime import timedelta

import dagster as dg
from analytics_client_config.sources import postscript as postscript_config

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.postscript.source import DATASET, POSTSCRIPT

JOB_NAME = "postscript_load"
# A backfill run reads a week of days. One shop changed about 20,000
# subscribers an hour on a send evening in November 2026, 800 requests.
MAX_RUNTIME = timedelta(hours=4)
WEEKLY = frozenset({"subscriber_ids"})


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.get(postscript_config.SOURCE)
    if options is None:
        return dg.Definitions()
    plan = Plan(
        options.history_start,
        Load(JOB_NAME, DATASET),
        options.schedule,
        max_runtime=MAX_RUNTIME,
        weekly=WEEKLY,
    )
    return partitioned_capture(config, env, POSTSCRIPT, plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
