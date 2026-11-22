"""GA4 daily reports, enabled by listing ``ga4`` with its ``history_start``
in client.yaml.

A ``schedule`` block adds a schedule at its ``refresh`` cadence, stopped at
first. Without one, the job runs only by hand.
"""

import os
from collections.abc import Mapping
from datetime import timedelta

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.ga4.model import DATASET
from analytics_ingestion.ga4.source import MAX_DAYS, REREAD_DAYS, SOURCE, load_ga4
from analytics_ingestion.kit.dagster import Load, Windowed, manual_capture

# Run monitoring stops a run that outlives its bounded reads and load.
MAX_RUNTIME = timedelta(minutes=30)


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.ga4
    return manual_capture(
        config,
        env,
        source=SOURCE,
        asset="ga4_reports_raw",
        job=Load("ga4_reports_load", DATASET),
        kinds={"dlt"},
        description=f"GA4 daily reports, rereading the last {REREAD_DAYS} days.",
        run=Windowed(load_ga4, largest=MAX_DAYS),
        max_runtime=MAX_RUNTIME,
        schedule=None if options is None else options.schedule,
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
