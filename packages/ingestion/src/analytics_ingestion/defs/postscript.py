"""Postscript in the reference Dagster consumer, enabled by listing
``postscript`` in client.yaml with its ``history_start`` day.

One asset per table from the source's manifest (``kit.partitioned``):
subscribers partitioned by day of update, subscriber ids and keywords
snapshots. A ``schedule`` block adds a refresh of today and yesterday, with
every subscriber id and keyword, at its ``refresh`` cadence, stopped at first.
"""

import os
from collections.abc import Mapping

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.postscript.source import DATASET, POSTSCRIPT

JOB_NAME = "postscript_load"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.postscript
    if options is None:
        return dg.Definitions()
    plan = Plan(options.history_start, Load(JOB_NAME, DATASET), options.schedule)
    return partitioned_capture(config, env, POSTSCRIPT, plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
