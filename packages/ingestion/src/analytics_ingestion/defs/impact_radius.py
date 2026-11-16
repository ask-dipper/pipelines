"""Manual local Impact Radius Actions load.

List ``impact_radius`` in client.yaml to enable it. No schedule.
"""

import os
from collections.abc import Mapping
from datetime import timedelta

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.impact_radius.source import SOURCE, load_actions
from analytics_ingestion.kit.dagster import manual_capture

# Run monitoring stops a run that outlives its bounded reads and load.
MAX_RUNTIME = timedelta(minutes=15)


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    return manual_capture(
        config,
        env,
        source=SOURCE,
        asset="impact_radius_actions_raw",
        job="impact_radius_actions_load",
        kinds={"dlt"},
        description="Impact Radius actions from a recent window, merged on Id.",
        run=load_actions,
        local_only=True,
        max_runtime=MAX_RUNTIME,
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
