"""VeraCore in the reference Dagster consumer: each client.yaml connection
under ``sources.veracore`` is one VeraCore system, a source of its own.

One asset per table from the source's manifest (``kit.partitioned``),
``raw/veracore/<connection>/<table>``: warehouse orders, packages and
canceled orders partitioned by day from the connection's ``history_start``,
offers and inventory snapshots. The job is ``veracore_<connection>_load``;
a ``schedule`` block adds ``veracore_<connection>_refresh_schedule``, a
refresh of today and yesterday with every offer and its stock, at its
``refresh`` cadence, stopped at first.
"""

import os
from collections.abc import Mapping

import dagster as dg
from analytics_client_config.sources import veracore as veracore_config

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.kit.sql import dataset_name
from analytics_ingestion.veracore.source import source


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    found: list[dg.Definitions] = []
    for name, connection in config.sources.connections_of(
        veracore_config.SOURCE
    ).items():
        job = Load(f"veracore_{name}_load", dataset_name(name))
        plan = Plan(connection.history_start, job, connection.schedule)
        found.append(partitioned_capture(config, env, source(name), plan))
    return dg.Definitions.merge(*found)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
