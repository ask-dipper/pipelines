"""Fairing in the reference Dagster consumer, enabled by listing ``fairing`` in
client.yaml with its ``history_start`` day.

One asset per table from the source's manifest (``kit.partitioned``):
responses partitioned by day of update, response ids and questions
snapshots. A ``schedule`` block adds a refresh of today and yesterday, with
every response id and question, at its ``refresh`` cadence, stopped at first.
"""

import os
from collections.abc import Mapping

import dagster as dg
from analytics_client_config.sources import fairing as fairing_config

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.fairing.source import DATASET, FAIRING
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture

JOB_NAME = "fairing_load"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.get(fairing_config.SOURCE)
    if options is None:
        return dg.Definitions()
    plan = Plan(options.history_start, Load(JOB_NAME, DATASET), options.schedule)
    return partitioned_capture(config, env, FAIRING, plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
