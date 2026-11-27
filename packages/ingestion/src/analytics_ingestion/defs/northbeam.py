"""Northbeam in the reference Dagster consumer, enabled by listing
``northbeam`` in client.yaml with its ``history_start`` day.

One asset per table from the source's manifest (``kit.partitioned``): the
short and the long attribution windows, each partitioned by day in the
reporting time zone. A ``schedule`` block adds a refresh at its ``refresh``
cadence, stopped at first, that reads both again over the short windows'
``LATE_DAYS`` before today, while their accrual revenue still arrives, and
``northbeam_weekly_schedule``, early each Sunday, that reads the long
windows again over their ``LATE_DAYS`` and the six days until the next
Sunday, so every day is read once more after its longest window closes.
"""

import os
from collections.abc import Mapping

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.northbeam.source import (
    DATASET,
    LATE_DAYS,
    SALES,
    SALES_LONG_WINDOWS,
    windowed,
)

JOB_NAME = "northbeam_load"
# Days from one weekly run to the next, less the day both read.
WEEKLY_GAP_DAYS = 6


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.northbeam
    if options is None:
        return dg.Definitions()
    plan = Plan(
        options.history_start,
        Load(JOB_NAME, DATASET),
        options.schedule,
        rerun_days=LATE_DAYS[SALES],
        weekly_rereads={
            SALES_LONG_WINDOWS: LATE_DAYS[SALES_LONG_WINDOWS] + WEEKLY_GAP_DAYS
        },
    )
    return partitioned_capture(config, env, windowed(config.reporting_time_zone), plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
