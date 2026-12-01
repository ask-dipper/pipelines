"""BigQuery in the reference Dagster consumer: each client.yaml connection
under ``sources.bigquery`` is a source of its own.

One asset per table from the connection's manifest (``kit.partitioned``),
``raw/bigquery/<connection>/<table>``: windowed tables partitioned by day
from the connection's ``history_start``, snapshot tables unpartitioned. The
job is ``bigquery_<connection>_load``; a ``schedule`` block adds
``bigquery_<connection>_refresh_schedule`` at its ``refresh`` cadence,
stopped at first.
"""

import os
from collections.abc import Mapping

import dagster as dg
from analytics_client_config.sources import bigquery as bigquery_config

from analytics_ingestion.bigquery.source import source
from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.kit.sql import dataset_name


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    found: list[dg.Definitions] = []
    for name, connection in config.sources.connections_of(
        bigquery_config.SOURCE
    ).items():
        job = Load(f"bigquery_{name}_load", dataset_name(name))
        plan = Plan(connection.history_start, job, connection.schedule)
        found.append(partitioned_capture(config, env, source(name, connection), plan))
    return dg.Definitions.merge(*found)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
