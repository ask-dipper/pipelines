"""Meta Ads load: objects in full, then the next window of daily insights.

Listing ``meta_ads`` in client.yaml enables it. A ``schedule`` block adds a
daily schedule, stopped at first, and its ``start`` is the first insights day;
``refresh`` overrides the cron. Without one, the job runs only by hand and its
first run reads the last 28 days.
"""

import os
from collections.abc import Mapping

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import manual_capture
from analytics_ingestion.meta_ads.source import SOURCE, load_meta_ads

# Daily in the reporting time zone, after Meta settles the previous day.
DEFAULT_CRON = "0 6 * * *"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.meta_ads
    schedule = None if options is None else options.schedule
    # The start instant's own calendar day, as written in client.yaml.
    start = None if schedule is None else schedule.start.date()
    return manual_capture(
        config,
        env,
        source=SOURCE,
        asset="meta_ads_raw",
        job="meta_ads_load",
        kinds={"dlt"},
        description=(
            "Meta Ads account, campaigns, ad sets, ads and creatives, and daily "
            "ad insights, merged on their identities."
        ),
        run=lambda run_env: load_meta_ads(run_env, history_start=start),
        schedule=schedule,
        default_cron=DEFAULT_CRON,
    )


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
