"""GA4 daily reports, enabled by listing ``ga4`` with its ``history_start``
in client.yaml.

A ``schedule`` block adds a daily schedule, stopped at first; ``refresh``
overrides its cron. Without one, the job runs only by hand.
"""

import os
from collections.abc import Mapping

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.ga4.source import SOURCE, load_ga4
from analytics_ingestion.kit.dagster import manual_capture

# Daily, after GA4 has mostly processed the previous day; rereads cover the rest.
DEFAULT_CRON = "0 6 * * *"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.ga4
    return manual_capture(
        config,
        env,
        source=SOURCE,
        asset="ga4_reports_raw",
        job="ga4_reports_load",
        kinds={"dlt"},
        description="GA4 daily reports, rereading the last 14 days.",
        run=load_ga4,
        max_runtime_seconds=1800,
        schedule=None if options is None else options.schedule,
        default_cron=DEFAULT_CRON,
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
