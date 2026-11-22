"""Live local Google Sheets captures (ADR 0029).

One asset represents a completed capture of every configured tab. List
``google_sheets`` in client.yaml to enable it. A ``schedule`` block adds a
schedule at its ``refresh`` cadence, stopped at first. Without one, the job
runs only by hand.
"""

import os
from collections.abc import Mapping
from datetime import timedelta

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.google_sheets.runtime import DATASET, load_google_sheets
from analytics_ingestion.google_sheets.spec import SOURCE
from analytics_ingestion.kit.dagster import Load, manual_capture

# Run monitoring stops a run that outlives its bounded reads and load.
MAX_RUNTIME = timedelta(minutes=10)


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.google_sheets
    return manual_capture(
        config,
        env,
        source=SOURCE,
        asset="google_sheets_raw",
        job=Load("google_sheets_capture", DATASET),
        kinds={"dlt", "googlesheets"},
        description="Retained Google Sheets captures with matching load evidence.",
        run=lambda run_env: {
            f"{table}_capture_id": capture_id
            for table, capture_id in load_google_sheets(run_env).items()
        },
        local_only=True,
        max_runtime=MAX_RUNTIME,
        schedule=None if options is None else options.schedule,
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
