"""Google Ads load, enabled by listing ``google_ads`` in client.yaml.

A ``schedule`` block adds a schedule at its ``refresh`` cadence, stopped at
first. Without one, the job runs only by hand.
"""

import os
from collections.abc import Mapping
from datetime import timedelta

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.google_ads.source import (
    DATASET,
    MAX_DAYS,
    SOURCE,
    load_google_ads,
)
from analytics_ingestion.kit.dagster import Load, Windowed, manual_capture

# Run monitoring stops a run that outlives its bounded reads and load.
MAX_RUNTIME = timedelta(minutes=30)


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.google_ads
    return manual_capture(
        config,
        env,
        source=SOURCE,
        asset="google_ads_raw",
        job=Load("google_ads_load", DATASET),
        kinds={"dlt"},
        description=(
            "Google Ads account, campaigns, ad groups and ads, plus daily reports "
            "by campaign, ad, shopping product, keyword and country, re-read over "
            "recent days."
        ),
        run=Windowed(load_google_ads, largest=MAX_DAYS),
        max_runtime=MAX_RUNTIME,
        schedule=None if options is None else options.schedule,
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
