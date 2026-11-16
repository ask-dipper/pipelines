"""Narrow parsed JSON at the boundary where it enters a source."""

from typing import cast


def json_object(value: object) -> dict[str, object] | None:
    """``value`` as a JSON object keyed by text, or None for any other value.
    Callers raise their own error, which names the source and the value."""
    if not isinstance(value, dict):
        return None
    items = cast(dict[object, object], value)
    if not all(isinstance(key, str) for key in items):
        return None
    return cast(dict[str, object], items)
