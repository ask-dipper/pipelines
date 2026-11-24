"""Meta Ads load: objects in full, then the next window of daily insights.

Listing ``meta_ads`` in client.yaml enables it. A ``schedule`` block adds a
schedule at its ``refresh`` cadence, stopped at first, and the day of its
``start`` in the ad account's time zone is the first insights day. Without
one, the job runs only by hand and its first run reads the last
``REREAD_DAYS`` days.
"""

import os
from collections.abc import Mapping

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load, Windowed, manual_capture
from analytics_ingestion.meta_ads.source import (
    DATASET,
    MAX_DAYS,
    SOURCE,
    load_meta_ads,
)


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.meta_ads
    return manual_capture(
        config,
        env,
        source=SOURCE,
        asset="meta_ads_raw",
        job=Load("meta_ads_load", DATASET),
        kinds={"dlt"},
        description=(
            "Meta Ads account, campaigns, ad sets, ads, creatives and the image "
            "and video library, and daily ad insights with their breakdowns, "
            "merged on their identities."
        ),
        run=Windowed(load_meta_ads, largest=MAX_DAYS),
        schedule=None if options is None else options.schedule,
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
