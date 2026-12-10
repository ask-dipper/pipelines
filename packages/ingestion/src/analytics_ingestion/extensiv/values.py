"""Extensiv values as their declared column types.

Extensiv sends amounts as JSON numbers, IDs as numbers or text, and times in
the facility's zone without an offset. ``exact_numbers`` reads a response's
fractions as ``Decimal``; ``typed`` parses each declared field as its column
type, with times in UTC, and fails on a value that would not load unchanged.
"""

import json
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from functools import cache
from typing import cast
from zoneinfo import ZoneInfo

from requests import Response

from analytics_ingestion.kit.rest import Row
from analytics_ingestion.kit.schema import DECIMAL_PRECISION, DECIMAL_SCALE, Fields


def exact_numbers(response: Response) -> Response:
    """A dlt response action: the body's JSON numbers with a fraction read as
    ``Decimal``, not float, so amounts keep every digit. The body is decoded
    once, on first use, for both the records and the paginator."""
    decoded = cache(
        lambda: cast(object, json.loads(response.text, parse_float=Decimal))
    )

    def body(**_kwargs: object) -> object:
        return decoded()

    vars(response)["json"] = body
    return response


def utc(value: object, zone: ZoneInfo) -> datetime | None:
    """A facility-local time as Extensiv writes it, in UTC. A time with an
    offset keeps it; a repeated fall-back hour reads as its first, and a
    time a spring-forward skips reads with the offset before the change."""
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("is not text")
    try:
        moment = datetime.fromisoformat(value)
    except ValueError:
        raise ValueError("is not an ISO time") from None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=zone)
    return moment.astimezone(UTC)


def typed(row: Row, fields: Fields, zone: ZoneInfo, where: str) -> Row:
    """``row``'s values as their declared types, with times in UTC, so keys
    compare as they load. A value that does not fit fails the read, naming
    the field but never the value."""
    for name, (kind, _) in fields.items():
        try:
            row[name] = _parsed(row[name], kind, zone)
        except ValueError as error:
            raise ValueError(f"Extensiv {where} sent a {name} that {error}") from None
    return row


def _parsed(value: object, kind: str, zone: ZoneInfo) -> object:
    """``value`` as a ``kind`` column holds it. A list or object fails
    everywhere: dlt would load it as an undeclared table."""
    if value is None:
        return None
    if isinstance(value, dict | list):
        raise ValueError("is a list or object")
    if kind == "timestamp":
        return utc(value, zone)
    if kind == "bool":
        if not isinstance(value, bool):
            raise ValueError("is not true or false")
        return value
    if kind == "text":
        if isinstance(value, bool):
            raise ValueError("is not text")
        return str(value)
    return _number(value, kind)


def _number(value: object, kind: str) -> int | Decimal:
    """``value`` as a ``bigint`` or ``decimal`` column holds it."""
    if isinstance(value, bool):
        raise ValueError("is not a number")
    try:
        number = Decimal(cast(str | int | Decimal, value))
    except (InvalidOperation, TypeError):
        raise ValueError("is not a number") from None
    if kind == "bigint":
        return _whole(number)
    return _amount(number)


def _whole(number: Decimal) -> int:
    """``number`` if a ``bigint`` column holds it unchanged: DuckDB would
    refuse a larger one at load, leaving a package every later run retries."""
    if not number.is_finite() or number != number.to_integral_value():
        raise ValueError("is not a whole number")
    if not -(2**63) <= number < 2**63:
        raise ValueError("is out of range")
    return int(number)


def id_or_none(value: object) -> int | None:
    """An ID, whether sent as a number or as text, or None if ``value`` is
    not one."""
    if value is None or isinstance(value, bool | dict | list):
        return None
    try:
        return _whole(Decimal(cast(str | int | Decimal, value)))
    except (InvalidOperation, TypeError, ValueError):
        return None


def _amount(number: Decimal) -> Decimal:
    """``number`` if ``decimal(DECIMAL_PRECISION, DECIMAL_SCALE)`` holds it
    unchanged."""
    _, digits, exponent = number.as_tuple()
    if not isinstance(exponent, int):
        raise ValueError("is not a number")
    cut = -DECIMAL_SCALE - exponent
    if cut > 0 and any(digits[-cut:]):
        raise ValueError(f"has more than {DECIMAL_SCALE} decimal places")
    if len(digits) + exponent > DECIMAL_PRECISION - DECIMAL_SCALE:
        raise ValueError("is too large")
    return number
