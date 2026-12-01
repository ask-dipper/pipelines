"""Loop Returns in the reference Dagster consumer, enabled by listing
``loop_returns`` in client.yaml with its ``shop_id`` and ``history_start`` day.

One asset per table from the source's manifest (``kit.partitioned``). A
``schedule`` block adds a refresh of today and yesterday at its ``refresh``
cadence, stopped at first.
"""

import os
from collections.abc import Mapping

import dagster as dg
from analytics_client_config.sources import loop_returns as loop_returns_config

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.loop_returns.settings import dataset_name
from analytics_ingestion.loop_returns.source import windowed

JOB_NAME = "loop_returns_load"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.get(loop_returns_config.SOURCE)
    if options is None:
        return dg.Definitions()
    # The load writes the dataset's name in lowercase.
    job = Load(JOB_NAME, dataset_name(env).lower())
    plan = Plan(options.history_start, job, options.schedule)
    return partitioned_capture(config, env, windowed(options.shop_id), plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
