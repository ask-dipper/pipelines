"""Independent raw Shopify inventory history definitions."""

import dagster as dg
from analytics_client_config import ClientConfig

from analytics_ingestion.client import client_config
from analytics_ingestion.shopify.report_dagster import build_report_definitions


def build_definitions(config: ClientConfig) -> dg.Definitions:
    return build_report_definitions(config, "inventory_history")


@dg.definitions
def defs() -> dg.Definitions:
    return build_definitions(client_config())
