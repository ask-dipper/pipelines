"""Exercise ADR 0073 with test declarations independent of released migrations."""

from dataclasses import replace

from analytics_client_config import (
    DEFAULT_REGISTRY,
    SourceRegistry,
    parse,
    renames_for_source,
)

MIGRATION_ID = "test_schema_rename"
_TEMPLATES = {
    "shopify_orders": "shopify_orders_raw",
    "veracore": "raw_<connection>",
    "bigquery": "raw_<connection>",
    "google_sheets": "raw_<connection>",
}
REGISTRY = SourceRegistry.from_declarations(
    replace(source, legacy_raw_schemas=((MIGRATION_ID, _TEMPLATES[name]),))
    if name in _TEMPLATES
    else source
    for name, source in DEFAULT_REGISTRY.declarations.items()
)
_CONFIG = parse(
    """version: 1
client: example
reporting_time_zone: UTC
warehouse: ducklake
sources:
  shopify_orders: {history_start: 2025-01-01}
  veracore:
    oms: {history_start: 2025-01-01}
""",
    registry=REGISTRY,
)
SHOPIFY_RENAME = renames_for_source("shopify_orders", _CONFIG)
VERACORE_RENAME = renames_for_source("veracore.oms", _CONFIG)
