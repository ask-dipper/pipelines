"""Gorgias in the reference Dagster consumer, enabled by listing ``gorgias``
in client.yaml with its ``history_start`` day.

One asset per table from the source's manifest (``kit.partitioned``):
tickets, messages, customers, events and surveys partitioned by day; users,
teams and tags snapshots. A ``schedule`` block adds a refresh of today and
yesterday, with every snapshot, at its ``refresh`` cadence, stopped at
first.
"""

import os
from collections.abc import Mapping

import dagster as dg
from analytics_client_config.sources import gorgias as gorgias_config

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.gorgias.source import DATASET, GORGIAS
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture

JOB_NAME = "gorgias_load"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.get(gorgias_config.SOURCE)
    if options is None:
        return dg.Definitions()
    plan = Plan(options.history_start, Load(JOB_NAME, DATASET), options.schedule)
    return partitioned_capture(config, env, GORGIAS, plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
