"""Klaviyo asset, job and sweep schedule (ADR 0024).

Every run sweeps the Klaviyo entities into ``raw_klaviyo``. Nothing registers
unless client.yaml lists ``klaviyo`` and its settings file is readable; its
``schedule`` block adds the sweep schedule at the ``schedule.refresh``
cadence, stopped at first (``kit.dagster.manual_capture``).
"""

import os
from collections.abc import Mapping

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load, manual_capture
from analytics_ingestion.klaviyo.source import (
    DATASET,
    DATASET_DESCRIPTION,
    SOURCE,
    load,
)

JOB_NAME = "klaviyo_load"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.klaviyo
    return manual_capture(
        config,
        env,
        source=SOURCE,
        asset="klaviyo_raw",
        job=Load(JOB_NAME, DATASET),
        kinds={"dlt", "klaviyo"},
        description=DATASET_DESCRIPTION,
        run=load,
        schedule=None if options is None else options.schedule,
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
