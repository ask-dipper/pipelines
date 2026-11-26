"""Narrow parsed JSON at the boundary where it enters a source."""

import json
from collections.abc import Collection, Mapping
from typing import cast

from dlt.common.normalizers.naming.snake_case import NamingConvention

_NAMING = NamingConvention()


def json_object(value: object) -> dict[str, object] | None:
    """``value`` as a JSON object keyed by text, or None for any other value.
    Callers raise their own error, which names the source and the value."""
    if not isinstance(value, dict):
        return None
    items = cast(dict[object, object], value)
    if not all(isinstance(key, str) for key in items):
        return None
    return cast(dict[str, object], items)


def declared(
    record: Mapping[str, object], wanted: Collection[str]
) -> dict[str, object]:
    """Each ``wanted`` column of ``record``, named as dlt names a nested
    field: snake case, with ``__`` between an object and its field, so
    ``order.externalOrderId`` is ``order__external_order_id``. A column the
    record lacks is None; every other field is dropped."""
    found: dict[str, object] = {}
    _flatten(record, "", wanted, found)
    return {name: found.get(name) for name in wanted}


def json_text(value: object) -> str | None:
    """``value`` as text: a string as it is, anything else as JSON."""
    if value is None or isinstance(value, str):
        return value
    return json.dumps(value)


def _flatten(
    record: Mapping[str, object],
    prefix: str,
    wanted: Collection[str],
    found: dict[str, object],
) -> None:
    for key, value in record.items():
        name = prefix + _NAMING.normalize_identifier(key)
        if name in wanted:
            found[name] = value
        elif (nested := json_object(value)) is not None:
            _flatten(nested, f"{name}__", wanted, found)
