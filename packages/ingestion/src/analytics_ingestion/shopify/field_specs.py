"""Column specs: a raw column and how it is read from its source object.

The order extras contracts (``order_extras_fields``, ``fulfillment_fields``)
declare their columns as specs, so a column cannot be declared without being
read or read without being declared.
"""

from __future__ import annotations

from collections.abc import Callable, Sequence
from dataclasses import replace

from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    gid,
    optional_instant,
    optional_int,
    optional_object,
    optional_str,
)
from analytics_ingestion.shopify.pipeline import Column, Row

Read = Callable[[JsonObject], object]
# A column and how it is read from its source object.
Spec = tuple[Column, Read]


def specs(*pairs: Spec) -> list[Spec]:
    return [(replace(column, nullable=True), read) for column, read in pairs]


def columns(specs: Sequence[Spec]) -> list[Column]:
    return [column for column, _ in specs]


def row(specs: Sequence[Spec], data: JsonObject | None) -> Row:
    return {column.name: None if data is None else read(data) for column, read in specs}


def nested(field: str, read: Read) -> Read:
    """``read`` applied to the nullable object ``field``; null without it."""

    def inner(data: JsonObject) -> object:
        value = optional_object(data, field)
        return None if value is None else read(value)

    return inner


def string(field: str) -> Read:
    return lambda data: optional_str(data, field)


def instant(field: str) -> Read:
    return lambda data: optional_instant(data, field)


def whole(field: str) -> Read:
    return lambda data: optional_int(data, field)


def identity(kind: str) -> Read:
    return lambda data: gid(data.get("id"), kind, f"{kind}.id")


def positioned(
    base: Row, specs: Sequence[Spec], items: Sequence[JsonObject]
) -> list[Row]:
    return [
        {**base, "position": position, **row(specs, item)}
        for position, item in enumerate(items)
    ]


def keyed(
    base: Row, specs: Sequence[Spec], items: Sequence[JsonObject], key: str
) -> list[Row]:
    rows = [{**base, **row(specs, item)} for item in items]
    return sorted(rows, key=lambda row: str(row[key]))
