"""Okendo in the reference Dagster consumer, enabled by listing ``okendo`` in
client.yaml.

One unpartitioned asset, ``raw/okendo/reviews``, from the source's manifest
(``kit.partitioned``); every run reads every review. A ``schedule`` block adds
a daily refresh, stopped at first.
"""

import os
from collections.abc import Mapping

import dagster as dg
from analytics_client_config.sources import okendo as okendo_config

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import Plan, partitioned_capture
from analytics_ingestion.okendo.source import DATASET, OKENDO

JOB_NAME = "okendo_load"


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    options = config.sources.get(okendo_config.SOURCE)
    if options is None:
        return dg.Definitions()
    plan = Plan(None, Load(JOB_NAME, DATASET), options.schedule)
    return partitioned_capture(config, env, OKENDO, plan)


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
