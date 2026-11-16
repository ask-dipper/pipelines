"""TikTok Ads load, enabled by listing ``tiktok_ads`` in client.yaml.

A ``schedule`` block adds a schedule at its ``refresh`` cadence, stopped at
first. Without one, the job runs only by hand.
"""

import os
from collections.abc import Mapping

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import manual_capture
from analytics_ingestion.tiktok_ads.source import SOURCE, load_tiktok_ads


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.tiktok_ads
    return manual_capture(
        config,
        env,
        source=SOURCE,
        asset="tiktok_ads_raw",
        job="tiktok_ads_load",
        kinds={"dlt"},
        description=(
            "TikTok campaigns, ad groups and ads, plus the daily ad report "
            "re-read over recent days."
        ),
        run=load_tiktok_ads,
        max_runtime_seconds=1800,
        schedule=None if options is None else options.schedule,
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
