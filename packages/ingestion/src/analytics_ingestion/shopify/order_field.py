"""Pair Shopify order columns with the readers that populate them."""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass, replace
from decimal import Decimal

from analytics_ingestion.shopify import columns
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    optional_instant,
    optional_ref,
    optional_str,
    parse_decimal,
    required_bool,
    required_instant,
    required_int,
    required_str,
    selected_value,
)
from analytics_ingestion.shopify.jsonvalue import (
    gid as parse_gid,
)
from analytics_ingestion.shopify.pipeline import Column, Row

POSITION_DESCRIPTION = (
    "Zero-based position in the owning source list; not a durable source ID."
)


@dataclass(frozen=True)
class Field:
    """Destination columns and how one source object fills them.

    A table's fields declare its columns and parse its rows, so each column is
    written once. Fields filled by the caller (ancestor IDs, positions, load
    metadata) read nothing.
    """

    columns: tuple[Column, ...]
    read: Callable[[JsonObject], Row]


@dataclass(frozen=True)
class MoneyBag:
    shop_amount: Decimal
    shop_currency: str
    presentment_amount: Decimal
    presentment_currency: str


def money_bag(data: JsonObject, field: str) -> MoneyBag:
    bag = as_object(data.get(field), field)
    shop = as_object(bag.get("shopMoney"), f"{field}.shopMoney")
    presentment = as_object(bag.get("presentmentMoney"), f"{field}.presentmentMoney")
    return MoneyBag(
        parse_decimal(shop.get("amount"), f"{field}.shopMoney.amount"),
        required_str(shop, "currencyCode"),
        parse_decimal(presentment.get("amount"), f"{field}.presentmentMoney.amount"),
        required_str(presentment, "currencyCode"),
    )


def optional_money_bag(data: JsonObject, field: str) -> MoneyBag | None:
    return None if selected_value(data, field) is None else money_bag(data, field)


def money_values(prefix: str, bag: MoneyBag | None) -> Row:
    return {
        f"{prefix}_shop_amount": None if bag is None else bag.shop_amount,
        f"{prefix}_shop_currency": None if bag is None else bag.shop_currency,
        f"{prefix}_presentment_amount": None if bag is None else bag.presentment_amount,
        f"{prefix}_presentment_currency": (
            None if bag is None else bag.presentment_currency
        ),
    }


def money_columns(prefix: str, nullable: bool, description: str) -> list[Column]:
    """A Shopify MoneyBag: ``description`` says what the amount measures."""
    return [
        Column(
            f"{prefix}_shop_amount",
            "decimal",
            nullable,
            description=f"{description} Amount in the shop currency.",
        ),
        columns.text(
            f"{prefix}_shop_currency",
            f"Shop currency code of {prefix}_shop_amount.",
            nullable,
        ),
        Column(
            f"{prefix}_presentment_amount",
            "decimal",
            nullable,
            description=f"{description} Amount in the currency the customer saw.",
        ),
        columns.text(
            f"{prefix}_presentment_currency",
            f"Presentment currency code of {prefix}_presentment_amount.",
            nullable,
        ),
    ]


def _nullable_bool(data: JsonObject, key: str) -> bool | None:
    return None if selected_value(data, key) is None else required_bool(data, key)


def value(column: Column, read: Callable[[JsonObject], object]) -> Field:
    return Field((column,), lambda data: {column.name: read(data)})


def given(*columns: Column) -> Field:
    return Field(columns, lambda _: {})


def string(name: str, key: str, description: str, *, required: bool = False) -> Field:
    read = required_str if required else optional_str
    return value(
        columns.text(name, description, nullable=not required),
        lambda data: read(data, key),
    )


def instant(name: str, key: str, description: str, *, required: bool = False) -> Field:
    read = required_instant if required else optional_instant
    return value(
        columns.timestamp(name, description, nullable=not required),
        lambda data: read(data, key),
    )


def boolean(name: str, key: str, description: str, *, required: bool = True) -> Field:
    read = required_bool if required else _nullable_bool
    return value(
        columns.boolean(name, description, nullable=not required),
        lambda data: read(data, key),
    )


def integer(name: str, key: str, description: str) -> Field:
    return value(
        columns.integer(name, description, nullable=False),
        lambda data: required_int(data, key),
    )


def gid(name: str, kind: str, label: str, description: str) -> Field:
    return value(
        columns.text(name, description, nullable=False),
        lambda data: parse_gid(data.get("id"), kind, label),
    )


def reference(name: str, key: str, kind: str, description: str) -> Field:
    return value(
        columns.text(name, description, nullable=True),
        lambda data: optional_ref(data, key, kind),
    )


def money(prefix: str, key: str, description: str, *, required: bool = True) -> Field:
    bag = money_bag if required else optional_money_bag
    return Field(
        tuple(money_columns(prefix, not required, description)),
        lambda data: money_values(prefix, bag(data, key)),
    )


def _stored_nullable(field: Field) -> Field:
    return Field(tuple(replace(c, nullable=True) for c in field.columns), field.read)


def additive(*fields: Field) -> list[Field]:
    """Revision 2 is additive: existing rows have no evidence for these columns.

    Source parsing still requires selected fields; nullable storage is not
    license to turn a missing response field into a legitimate Shopify null.
    """
    return [_stored_nullable(field) for field in fields]


def when(kinds: set[str], field: Field) -> Field:
    """A field only some ``__typename`` values carry; null for the others."""

    def read(data: JsonObject) -> Row:
        if required_str(data, "__typename") in kinds:
            return field.read(data)
        return {column.name: None for column in field.columns}

    return Field(_stored_nullable(field).columns, read)
