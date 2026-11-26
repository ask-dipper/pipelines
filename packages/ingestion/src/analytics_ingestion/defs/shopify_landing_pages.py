"""Independent raw Shopify landing pages report definitions."""

import os
from collections.abc import Mapping

import dagster as dg

from analytics_ingestion.client import ClientConfig, client_config
from analytics_ingestion.shopify.report_dagster import build_report_definitions


def build_definitions(config: ClientConfig, env: Mapping[str, str]) -> dg.Definitions:
    return build_report_definitions(config, env, "landing_pages")


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config(), os.environ)
