"""Impact Radius in the reference Dagster consumer, enabled by listing
``impact_radius`` in client.yaml with its ``history_start`` day.

One asset per table from the source's manifest (``kit.partitioned``). A
``schedule`` block adds a refresh of today and yesterday at its ``refresh``
cadence, stopped at first.
"""

import os
from collections.abc import Mapping

import dagster as dg
from analytics_client_config.sources import impact_radius as impact_radius_config

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.impact_radius.source import DATASET, windowed
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture

JOB_NAME = "impact_radius_load"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.get(impact_radius_config.SOURCE)
    if options is None:
        return dg.Definitions()
    plan = Plan(options.history_start, Load(JOB_NAME, DATASET), options.schedule)
    return partitioned_capture(config, env, windowed(), plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
