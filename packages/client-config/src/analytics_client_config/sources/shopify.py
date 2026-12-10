"""Shopify connector source declarations for client.yaml."""

from dataclasses import dataclass, replace
from datetime import date
from typing import cast

from analytics_client_config.reader import Reader
from analytics_client_config.schedules import Refresh, Rules
from analytics_client_config.schema import (
    Schema,
    day_schema,
    object_schema,
    schedule_schema,
    text_schema,
)
from analytics_client_config.sources import (
    MIGRATION_UNIFY_RAW_SCHEMAS,
    SAMPLE_WINDOW,
    SourceDeclaration,
    refreshed_source,
    report_source,
    windowed_source,
)

CONNECTOR = "shopify"


@dataclass(frozen=True)
class ShopifyCustomers:
    # The first day of customer updates, in the reporting time zone.
    history_start: date
    schedule: Refresh | None
    collect_tax_id: bool
    # Exact (namespace, key) pairs; empty collects no metafield values.
    approved_metafields: frozenset[tuple[str, str]]


_METAFIELD: Schema = {
    "type": "object",
    "additionalProperties": False,
    "required": ["namespace", "key"],
    "properties": {
        "namespace": text_schema(r"^[^*]+$", "The metafield's exact namespace."),
        "key": text_schema(r"^[^*]+$", "The metafield's exact key."),
    },
}


def _metafields(reader: Reader) -> frozenset[tuple[str, str]]:
    value: object = reader.raw("approved_metafields") or []
    if not isinstance(value, list):
        raise reader.error("must be a list", "approved_metafields")
    pairs: set[tuple[str, str]] = set()
    for index, item in enumerate(cast(list[object], value)):
        path = ".".join(filter(None, (reader.path, "approved_metafields")))
        entry = Reader(reader.origin, f"{path}[{index}]", item, reader.accepted)
        entry.only("namespace", "key")
        namespace, key = entry.text("namespace"), entry.text("key")
        if "*" in namespace or "*" in key:
            raise entry.error("must name one exact metafield, without wildcards")
        pairs.add((namespace, key))
    return frozenset(pairs)


def _parse_customers(source: Reader, rules: Rules) -> ShopifyCustomers:
    source.only("history_start", "schedule", "collect_tax_id", "approved_metafields")
    return ShopifyCustomers(
        source.day("history_start"),
        rules.schedule(source),
        source.boolean("collect_tax_id", False),
        _metafields(source),
    )


def _customers_schema(rules: Rules) -> Schema:
    return object_schema(
        {
            "history_start": day_schema(
                "The first day of customer updates, in the reporting time zone."
            ),
            "schedule": schedule_schema(rules),
            "collect_tax_id": {"type": "boolean", "description": "Load tax IDs."},
            "approved_metafields": {
                "type": "array",
                "items": _METAFIELD,
                "description": "Exact metafields to load.",
            },
        },
        ("history_start",),
        empty=False,
    )


ORDERS = windowed_source(
    "shopify_orders",
    "sub_hourly",
    "The first day of order updates, in the reporting time zone.",
    connector=CONNECTOR,
    history_trim=True,
    weekly_audit=True,
)
CUSTOMERS = SourceDeclaration(
    name="shopify_customers",
    connector=CONNECTOR,
    lane="hourly",
    parse=_parse_customers,
    schema=_customers_schema,
    windowed=True,
    weekly_audit=True,
    sample=SAMPLE_WINDOW,
)
PRODUCTS = refreshed_source("shopify_products", "hourly", connector=CONNECTOR)
INVENTORY = refreshed_source("shopify_inventory", "hourly", connector=CONNECTOR)
DISCOUNTS = windowed_source(
    "shopify_discounts",
    "hourly",
    "The first day of discount updates, in the reporting time zone.",
    connector=CONNECTOR,
    weekly_audit=True,
)
SESSIONS = report_source(
    "shopify_sessions", "quarter_hourly", connector=CONNECTOR, history_trim=True
)
LANDING_PAGES = report_source(
    "shopify_landing_pages", "daily", connector=CONNECTOR, history_trim=True
)
COSTS = report_source("shopify_costs", "hourly", connector=CONNECTOR)
GIFT_CARDS = report_source("shopify_gift_cards", "daily", connector=CONNECTOR)
STORE_CREDIT_SUMMARIES = report_source(
    "shopify_store_credit_summaries", "daily", connector=CONNECTOR
)
STORE_CREDIT_TRANSACTIONS = report_source(
    "shopify_store_credit_transactions", "hourly", connector=CONNECTOR
)
SUBSCRIPTIONS = report_source("shopify_subscriptions", "daily", connector=CONNECTOR)
INVENTORY_HISTORY = report_source(
    "shopify_inventory_history", "hourly", connector=CONNECTOR, history_trim=True
)


def _legacy[T](declaration: SourceDeclaration[T]) -> SourceDeclaration[T]:
    return replace(
        declaration,
        legacy_raw_schemas=((MIGRATION_UNIFY_RAW_SCHEMAS, f"{declaration.name}_raw"),),
    )


SOURCES: tuple[SourceDeclaration[object], ...] = tuple(
    _legacy(source)
    for source in (
        ORDERS,
        CUSTOMERS,
        PRODUCTS,
        INVENTORY,
        DISCOUNTS,
        SESSIONS,
        LANDING_PAGES,
        COSTS,
        GIFT_CARDS,
        STORE_CREDIT_SUMMARIES,
        STORE_CREDIT_TRANSACTIONS,
        SUBSCRIPTIONS,
        INVENTORY_HISTORY,
    )
)
