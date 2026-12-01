"""Google Search Console in the reference Dagster consumer, enabled by
listing ``google_search_console`` in client.yaml with its ``history_start``
day.

One asset per table from the source's manifest (``kit.partitioned``): the
daily performance reports partitioned by day in the reporting time zone, the
property and its sitemaps unpartitioned. A ``schedule`` block adds a refresh
at its ``refresh`` cadence, stopped at first, that rereads the ``LATE_DAYS``
before today, while Search Console still revises its fresh numbers.
"""

import os
from collections.abc import Mapping

import dagster as dg
from analytics_client_config.sources import (
    google_search_console as google_search_console_config,
)

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.google_search_console.source import (
    DATASET,
    LATE_DAYS,
    windowed,
)
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture

JOB_NAME = "google_search_console_load"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.get(google_search_console_config.SOURCE)
    if options is None:
        return dg.Definitions()
    job = Load(JOB_NAME, DATASET)
    plan = Plan(options.history_start, job, options.schedule, rerun_days=LATE_DAYS)
    return partitioned_capture(config, env, windowed(), plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
