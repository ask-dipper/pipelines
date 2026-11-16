"""Klaviyo asset, job and daily sweep schedule (ADR 0024).

Every run sweeps the Klaviyo entities into ``raw_klaviyo``. Nothing registers
unless client.yaml lists ``klaviyo`` and its settings file is readable; its
``schedule`` block adds the daily schedule, stopped at first, whose cron
``schedule.refresh`` overrides (``kit.dagster.manual_capture``).
"""

import os
from collections.abc import Mapping

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import manual_capture
from analytics_ingestion.klaviyo.source import DATASET_DESCRIPTION, SOURCE, load

JOB_NAME = "klaviyo_load"
# Daily, before the reporting day starts.
DEFAULT_CRON = "0 3 * * *"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.klaviyo
    return manual_capture(
        config,
        env,
        source=SOURCE,
        asset="klaviyo_raw",
        job=JOB_NAME,
        kinds={"dlt", "klaviyo"},
        description=DATASET_DESCRIPTION,
        run=load,
        schedule=None if options is None else options.schedule,
        default_cron=DEFAULT_CRON,
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
