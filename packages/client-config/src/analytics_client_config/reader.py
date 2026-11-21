"""Reading client.yaml: the error every bad setting raises, and the reader that
walks one mapping and names the setting's path in that error."""

import contextlib
import re
from datetime import date, datetime
from typing import cast

from analytics_client_config.lanes import CADENCES, FASTEST, Cadence, Lane


class ConfigError(ValueError):
    """The client configuration is missing or invalid."""


class Reader:
    """Reads one mapping and remembers its path for error messages. With
    ``accepted``, it also records the settings each mapping allows."""

    def __init__(
        self,
        origin: str,
        path: str,
        value: object,
        accepted: dict[str, tuple[str, ...]] | None = None,
    ) -> None:
        self.origin = origin
        self.path = path
        self.accepted = accepted
        if value is None:
            value = {}
        if not isinstance(value, dict):
            raise self.error("must be a mapping")
        self.values = cast(dict[object, object], value)
        for key in self.values:
            if not isinstance(key, str):
                raise self.error("keys must be text")

    def error(self, message: str, key: str | None = None) -> ConfigError:
        where = ".".join(part for part in (self.path, key) if part) or "file"
        return ConfigError(f"{self.origin}: {where} {message}")

    def only(self, *allowed: str) -> None:
        if self.accepted is not None:
            known = self.accepted.get(self.path, ())
            new = tuple(key for key in allowed if key not in known)
            self.accepted[self.path] = known + new
        for key in self.values:
            if key not in allowed:
                raise self.error(
                    f"is not a setting; expected one of {', '.join(allowed)}",
                    cast(str, key),
                )

    def has(self, key: str) -> bool:
        return key in self.values

    def raw(self, key: str) -> object:
        return self.values.get(key)

    def child(self, key: str) -> "Reader":
        return Reader(
            self.origin,
            ".".join(filter(None, (self.path, key))),
            self.raw(key),
            self.accepted,
        )

    def text(self, key: str, pattern: re.Pattern[str] | None = None) -> str:
        value = self.raw(key)
        if not isinstance(value, str) or not value.strip():
            raise self.error("must be nonempty text", key)
        if pattern is not None and not pattern.fullmatch(value):
            raise self.error(f"must match {pattern.pattern}", key)
        return value

    def optional_text(self, key: str, pattern: re.Pattern[str]) -> str | None:
        return self.text(key, pattern) if self.has(key) else None

    def integer(self, key: str, default: int, minimum: int) -> int:
        value = self.raw(key) if self.has(key) else default
        if type(value) is not int or value < minimum:
            raise self.error(f"must be a whole number of at least {minimum}", key)
        return value

    def boolean(self, key: str, default: bool) -> bool:
        value = self.raw(key) if self.has(key) else default
        if not isinstance(value, bool):
            raise self.error("must be true or false", key)
        return value

    def instant(self, key: str) -> datetime:
        value = self.raw(key)
        if isinstance(value, str):
            try:
                value = datetime.fromisoformat(value)
            except ValueError:
                raise self.error("must be an ISO 8601 instant", key) from None
        if not isinstance(value, datetime) or value.tzinfo is None or value.microsecond:
            raise self.error(
                "must be an instant with a UTC offset and whole seconds, "
                "such as 2024-01-01T00:00:00Z",
                key,
            )
        return value

    def day(self, key: str) -> date:
        value = self.raw(key)
        if isinstance(value, str):
            with contextlib.suppress(ValueError):
                value = date.fromisoformat(value)
        # A datetime is also a date; a day must not carry a time.
        if type(value) is not date:
            raise self.error("must be a date, such as 2024-01-01", key)
        return value

    def shop_day(self, key: str) -> date:
        value = self.raw(key)
        if isinstance(value, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            try:
                return date.fromisoformat(value)
            except ValueError:
                pass
        raise self.error("must be a shop-local date in YYYY-MM-DD form", key)

    def cadence(self, key: str, lane: Lane) -> Cadence:
        allowed = CADENCES[CADENCES.index(FASTEST[lane]) :]
        value = self.raw(key)
        for cadence in allowed:
            if value == cadence:
                return cadence
        raise self.error(f"must be one of {', '.join(allowed)}", key)
