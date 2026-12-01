"""Google Sheets in the reference Dagster consumer, enabled by listing
``google_sheets`` in client.yaml with the tabs to load.

One unpartitioned asset per tab, ``raw/google_sheets/<table>``, from the
source's manifest (``kit.partitioned``); each run reads the tabs it selects
in full, and keeps one copy per day of a tab with ``daily_snapshots``. A
``schedule`` block adds a refresh of every tab at its ``refresh``
cadence, stopped at first.
"""

import os
from collections.abc import Mapping
from datetime import date

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.google_sheets.source import DATASET, snapshot
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture

JOB_NAME = "google_sheets_load"
# A sheet keeps no history: each read is in full, so its window is a label
# and starts at the epoch.
EPOCH = date(1970, 1, 1)


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.google_sheets
    if options is None:
        return dg.Definitions()
    plan = Plan(EPOCH, Load(JOB_NAME, DATASET), options.schedule)
    source = snapshot(options.sheets, config.reporting_time_zone)
    return partitioned_capture(config, env, source, plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
