"""VeraCore in the reference Dagster consumer, enabled by listing ``veracore``
in client.yaml with its ``history_start`` day.

One asset per table from the source's manifest (``kit.partitioned``):
warehouse orders, packages and canceled orders partitioned by day, offers
and inventory snapshots. A ``schedule`` block adds a refresh of today and
yesterday, with every offer and its stock, at its ``refresh`` cadence,
stopped at first.
"""

import os
from collections.abc import Mapping

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.veracore.source import DATASET, VERACORE

JOB_NAME = "veracore_load"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.veracore
    if options is None:
        return dg.Definitions()
    job = Load(JOB_NAME, DATASET)
    plan = Plan(options.history_start, job, options.schedule)
    return partitioned_capture(config, env, VERACORE, plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
