"""Google Ads load, enabled by listing ``google_ads`` in client.yaml.

A ``schedule`` block adds a daily schedule, stopped at first; ``refresh``
overrides its cron. Without one, the job runs only by hand.
"""

import os
from collections.abc import Mapping

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.google_ads.source import SOURCE, load_google_ads
from analytics_ingestion.kit.dagster import manual_capture

# Daily, after Google has settled the previous account day for most zones.
DEFAULT_CRON = "0 6 * * *"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.google_ads
    return manual_capture(
        config,
        env,
        source=SOURCE,
        asset="google_ads_raw",
        job="google_ads_load",
        kinds={"dlt"},
        description=(
            "Google Ads account, campaigns, ad groups and ads, plus daily reports "
            "by campaign, ad, shopping product, keyword and country, re-read over "
            "recent days."
        ),
        run=load_google_ads,
        max_runtime_seconds=1800,
        schedule=None if options is None else options.schedule,
        default_cron=DEFAULT_CRON,
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
