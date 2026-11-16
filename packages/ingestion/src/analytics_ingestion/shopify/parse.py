"""Parsers of values every Shopify source reads the same way: money objects,
numbers, tags and metafields. A selected field must be present, so a missing
value raises ``ContractError``.
"""

from __future__ import annotations

from decimal import Decimal, InvalidOperation

from analytics_ingestion.kit.schema import DECIMAL_SCALE
from analytics_ingestion.shopify.errors import ContractError
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_list,
    gid,
    objects,
    optional_instant,
    optional_object,
    optional_str,
    parse_decimal,
    required_str,
    selected_value,
)
from analytics_ingestion.shopify.pipeline import Row

# Namespace prefixes never collected: they can hold credentials or tokens.
EXCLUDED_METAFIELD_PREFIXES = ("secret", "$app:", "multipass", "password", "token")


def money_amount(node: JsonObject | None, field: str) -> Decimal | None:
    """The amount of a nullable money object ``field`` of ``node``."""
    money = None if node is None else optional_object(node, field)
    return None if money is None else parse_decimal(money.get("amount"), field)


def money_currency(node: JsonObject | None, field: str) -> str | None:
    money = None if node is None else optional_object(node, field)
    return None if money is None else required_str(money, "currencyCode")


def number_value(node: JsonObject, field: str) -> Decimal | None:
    value = selected_value(node, field)
    if value is None:
        return None
    if isinstance(value, bool) or not isinstance(value, int | float):
        raise ContractError(f"Expected number or null: {field}")
    try:
        return round(Decimal(str(value)), DECIMAL_SCALE)
    except InvalidOperation:
        raise ContractError(f"Invalid number: {field}") from None


def tag_rows(keys: Row, node: JsonObject) -> list[Row]:
    """The ``tags`` of ``node`` by position, each with ``keys``."""
    tags = as_list(node.get("tags"), "tags")
    if not all(isinstance(tag, str) for tag in tags):
        raise ContractError("Expected string tags")
    return [
        {**keys, "position": index, "tag": str(tag)} for index, tag in enumerate(tags)
    ]


def metafield_excluded(namespace: str) -> bool:
    """Whether a namespace can hold credentials or tokens."""
    return namespace.lower().startswith(EXCLUDED_METAFIELD_PREFIXES)


def metafield_row(keys: Row, item: JsonObject) -> Row:
    """One metafield with ``keys``."""
    return {
        **keys,
        "metafield_id": gid(item.get("id"), "Metafield", "metafield.id"),
        "namespace": required_str(item, "namespace"),
        "key": required_str(item, "key"),
        "type": required_str(item, "type"),
        "value": optional_str(item, "value"),
        "created_at": optional_instant(item, "createdAt"),
        "updated_at": optional_instant(item, "updatedAt"),
    }


def metafield_rows(keys: Row, node: JsonObject) -> list[Row]:
    """The ``metafields`` of a catalog or discount ``node``, each with
    ``keys``. Every namespace is collected unless it is excluded."""
    return [
        metafield_row(keys, item)
        for item in objects(node.get("metafields"), "metafields")
        if not metafield_excluded(required_str(item, "namespace"))
    ]
