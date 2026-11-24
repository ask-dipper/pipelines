"""Loop Returns return headers, enabled by listing ``loop_returns`` in
client.yaml with its ``shop_id`` and ``history_start`` day.

A windowed source on the shared partitioned factory (ADR 0058): one daily
partition per day of update times. A ``schedule`` block adds a refresh of
today and yesterday at its ``refresh`` cadence, stopped at first.
"""

import os
from collections.abc import Mapping
from datetime import datetime

import dagster as dg
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import WindowedSource, partitioned_capture
from analytics_ingestion.loop_returns import source as loop
from analytics_ingestion.loop_returns.settings import SOURCE, dataset_name

JOB_NAME = "loop_returns_load"
ASSET_KEY = dg.AssetKey(["raw", SOURCE, "loop_returns_raw"])


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.loop_returns
    if options is None:
        return dg.Definitions()
    shop_id = options.shop_id

    def pipeline(env: Mapping[str, str]) -> Pipeline:
        return loop.pipeline(env, shop_id)

    def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        return loop.read(env, shop_id, start, end)

    source = WindowedSource(
        SOURCE,
        pipeline,
        read,
        options.history_start,
        asset="loop_returns_raw",
        # The load writes the dataset's name in lowercase.
        job=Load(JOB_NAME, dataset_name(env).lower()),
        description="Loop Returns return headers, merged by update time.",
        schedule=options.schedule,
        kinds=frozenset({"dlt", "loop"}),
    )
    return partitioned_capture(config, env, source)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
