"""Google Sheets in the reference Dagster consumer: each client.yaml
connection under ``sources.google_sheets`` is a group of tabs, a source of
its own.

One unpartitioned asset per tab, ``raw/google_sheets/<connection>/<table>``,
from the connection's manifest (``kit.partitioned``); each run reads the tabs
it selects in full, and keeps one copy per day of a tab with
``daily_snapshots``. The job is ``google_sheets_<connection>_load``; a
``schedule`` block adds ``google_sheets_<connection>_refresh_schedule``, a
refresh of every tab at its ``refresh`` cadence, stopped at first.
"""

import os
from collections.abc import Mapping
from datetime import date

import dagster as dg
from analytics_client_config.sources import google_sheets as google_sheets_config

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.google_sheets.source import snapshot
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.kit.sql import dataset_name

# A sheet keeps no history: each read is in full, so its window is a label
# and starts at the epoch.
EPOCH = date(1970, 1, 1)


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    found: list[dg.Definitions] = []
    for name, connection in config.sources.connections_of(
        google_sheets_config.SOURCE
    ).items():
        job = Load(f"google_sheets_{name}_load", dataset_name(name))
        plan = Plan(EPOCH, job, connection.schedule)
        tabs = tuple(connection.tables.values())
        source = snapshot(name, tabs, config.reporting_time_zone)
        found.append(partitioned_capture(config, env, source, plan))
    return dg.Definitions.merge(*found)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
