"""Google Search Console performance, sites and sitemaps, enabled by listing
``google_search_console`` in client.yaml with its ``site_url`` and
``history_start`` day.

A windowed source on the shared partitioned factory (ADR 0058): one daily
partition per day. Search Console revises its last two or three days, so a
``schedule`` block adds a refresh of today and the four days before it at its
``refresh`` cadence, stopped at first.
"""

import os
from collections.abc import Mapping
from datetime import datetime

import dagster as dg
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.google_search_console import source as gsc
from analytics_ingestion.google_search_console.settings import DATASET, SOURCE
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import WindowedSource, partitioned_capture

JOB_NAME = "google_search_console_load"
ASSET_KEY = dg.AssetKey(["raw", SOURCE, "google_search_console_raw"])
# Fresh numbers settle within about three days; one more for margin.
RERUN_DAYS = 4


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.google_search_console
    if options is None:
        return dg.Definitions()
    site_url = options.site_url

    def pipeline(env: Mapping[str, str]) -> Pipeline:
        return gsc.pipeline(env, site_url)

    def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        return gsc.read(env, site_url, start, end)

    source = WindowedSource(
        SOURCE,
        pipeline,
        read,
        options.history_start,
        asset="google_search_console_raw",
        job=Load(JOB_NAME, DATASET),
        description=(
            "Google Search Console clicks, impressions, CTR and position by day, "
            "with the property's sitemaps."
        ),
        schedule=options.schedule,
        kinds=frozenset({"dlt", "google"}),
        rerun_days=RERUN_DAYS,
    )
    return partitioned_capture(config, env, source)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
