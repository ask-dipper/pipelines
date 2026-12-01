"""Rivo in the reference Dagster consumer, enabled by listing ``rivo`` in
client.yaml with its ``history_start`` day.

One asset per table from the source's manifest (``kit.partitioned``):
points events, widget events and metrics partitioned by day; customers,
redemptions, referrals, VIP tier memberships and the program's settings
snapshots. A ``schedule`` block adds a refresh at its ``refresh`` cadence,
stopped at first, that reads the ``REFRESH_DAYS`` before today again, while
Rivo still recomputes their metrics, with every snapshot; and
``rivo_weekly_schedule``, early each Sunday, that rereads the last
``REVOKE_DAYS`` of points events, so an event revoked after it was read
gets its ``revoked_at``.
"""

import os
from collections.abc import Mapping
from datetime import timedelta

import dagster as dg
from analytics_client_config.sources import rivo as rivo_config

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.rivo.source import DATASET, RIVO

JOB_NAME = "rivo_load"
# Rivo recomputed a day's metrics two days later (live, 2026-11-27).
REFRESH_DAYS = 3
# Returns land within a month of the order whose points they revoke.
REVOKE_DAYS = 35
# A refresh reads every customer: one shop's 1.5 million, 250 a request,
# took about 40 minutes in November 2026.
MAX_RUNTIME = timedelta(hours=2)


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.get(rivo_config.SOURCE)
    if options is None:
        return dg.Definitions()
    plan = Plan(
        options.history_start,
        Load(JOB_NAME, DATASET),
        options.schedule,
        rerun_days=REFRESH_DAYS,
        max_runtime=MAX_RUNTIME,
        weekly_rereads={"points_events": REVOKE_DAYS},
    )
    return partitioned_capture(config, env, RIVO, plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
