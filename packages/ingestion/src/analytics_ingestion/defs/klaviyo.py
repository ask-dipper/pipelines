"""Klaviyo assets, jobs and schedules (ADR 0024).

Three jobs load ``raw_klaviyo``, one Klaviyo run at a time:

* ``klaviyo_load`` sweeps every definition and the campaign values report
  (``klaviyo.source``).
* ``klaviyo_membership_load`` sweeps every list's and segment's profiles. It
  takes one request per 100 members, so a large account's run is long.
* ``klaviyo_activity_load`` reads events, profiles and daily flow figures for
  a window of days (``klaviyo.activity``). It takes optional ``start`` and
  ``end`` days, so Dagster can backfill or rerun any window; without them it
  reads recent days.

Nothing registers unless client.yaml lists ``klaviyo`` and its settings file
is readable. Its ``schedule`` block adds a schedule for each job at the
``schedule.refresh`` cadence, stopped at first (``kit.dagster.manual_capture``).
"""

import os
from collections.abc import Mapping

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load, Windowed, manual_capture
from analytics_ingestion.klaviyo import activity
from analytics_ingestion.klaviyo.source import (
    DATASET,
    DATASET_DESCRIPTION,
    SOURCE,
    load,
    load_membership,
)

JOB_NAME = "klaviyo_load"
ACTIVITY_JOB_NAME = "klaviyo_activity_load"
MEMBERSHIP_JOB_NAME = "klaviyo_membership_load"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.klaviyo
    schedule = None if options is None else options.schedule
    sweep = manual_capture(
        config,
        env,
        source=SOURCE,
        asset="klaviyo_raw",
        job=Load(JOB_NAME, DATASET),
        kinds={"dlt", "klaviyo"},
        description=DATASET_DESCRIPTION,
        run=load,
        schedule=schedule,
    )
    membership = manual_capture(
        config,
        env,
        source=SOURCE,
        asset="klaviyo_membership_raw",
        job=Load(MEMBERSHIP_JOB_NAME, DATASET),
        kinds={"dlt", "klaviyo"},
        description="Every Klaviyo list's and segment's profiles, read in full.",
        run=load_membership,
        schedule=schedule,
    )
    windowed = manual_capture(
        config,
        env,
        source=SOURCE,
        asset="klaviyo_activity_raw",
        job=Load(ACTIVITY_JOB_NAME, DATASET),
        kinds={"dlt", "klaviyo"},
        description=(
            "Klaviyo events with their campaign and flow attributions, updated "
            "profiles and daily flow performance, for a window of days."
        ),
        run=Windowed(activity.load, largest=activity.MAX_DAYS),
        schedule=schedule,
    )
    return dg.Definitions.merge(sweep, membership, windowed)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
