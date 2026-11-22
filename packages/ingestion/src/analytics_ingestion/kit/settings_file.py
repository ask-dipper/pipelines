"""What a source's settings file holds, declared once (ADR 0047).

Each source that a person sets up from a form declares its settings file here:
the fields it reads, which are secret, and the hosts the loader sends them to.
The loader reads its values through the declaration, so the declaration and
the code cannot drift, and ``contract.json`` publishes it under
``secrets_folder.forms`` for a tool such as Dipper to draw the form from.
"""

import re
from collections.abc import Mapping
from dataclasses import dataclass, replace
from typing import Literal, cast

from analytics_ingestion.kit.runtime import read_settings

type Value = str | dict[str, object]


@dataclass(frozen=True)
class Field:
    """One value in the settings file.

    ``kind`` is ``text`` for a nonempty string, or ``json`` for a JSON object
    such as a Google service account key. ``pattern`` is a regular expression
    the whole text must match, and ``rule`` says it in words for the error and
    the form, such as ``a private API key (pk_...)``.
    """

    name: str
    label: str
    description: str
    secret: bool = True
    kind: Literal["text", "json"] = "text"
    required: bool = True
    pattern: str | None = None
    rule: str | None = None

    def parse(self, file: str, found: object) -> Value:
        if self.kind == "json":
            if not isinstance(found, dict):
                raise ValueError(f"{file}.json must set {self.name} to a JSON object")
            # JSON object keys are strings; the values stay unread here.
            return cast(dict[str, object], found)
        if not isinstance(found, str) or not found.strip():
            raise ValueError(f"{file}.json must set {self.name} to a nonempty string")
        if self.pattern is not None and not re.fullmatch(self.pattern, found):
            raise ValueError(f"{file}.json {self.name} must be {self.rule}")
        return found

    def record(self) -> dict[str, object]:
        return {
            "name": self.name,
            "label": self.label,
            "description": self.description,
            "secret": self.secret,
            "kind": self.kind,
            "required": self.required,
            **({} if self.pattern is None else {"pattern": self.pattern}),
            **({} if self.rule is None else {"rule": self.rule}),
        }


@dataclass(frozen=True)
class SettingsFile:
    """``<name>.json`` in the settings folder, and where its values go.

    A host may name a field in braces, such as ``{shop_domain}``: the loader
    sends the values to the host that field holds. A source with named
    connections, such as BigQuery, names its file ``<source>_<connection>``
    and reads it through ``connection``.
    """

    name: str
    hosts: tuple[str, ...]
    fields: tuple[Field, ...]

    def parse(self, settings: Mapping[str, object]) -> dict[str, Value]:
        """The declared values; errors name the file and field, never a value."""
        values: dict[str, Value] = {}
        for field in self.fields:
            if field.name not in settings and not field.required:
                continue
            values[field.name] = field.parse(self.name, settings.get(field.name))
        return values

    def read(self, env: Mapping[str, str]) -> dict[str, Value]:
        return self.parse(read_settings(env, self.name))

    def connection(self, name: str) -> "SettingsFile":
        """The file of one named connection, such as ``bigquery_goodday``."""
        if "<connection>" not in self.name:
            raise ValueError(f"{self.name}.json has no connections")
        return replace(self, name=self.name.replace("<connection>", name))

    def record(self) -> dict[str, object]:
        return {
            "hosts": list(self.hosts),
            "fields": [field.record() for field in self.fields],
        }


def text_value(values: Mapping[str, Value], name: str) -> str:
    """A text field's value, as ``SettingsFile.parse`` gave it."""
    found = values[name]
    if not isinstance(found, str):
        raise TypeError(f"{name} is not a text field")
    return found


def json_value(values: Mapping[str, Value], name: str) -> dict[str, object]:
    """A JSON field's value, as ``SettingsFile.parse`` gave it."""
    found = values[name]
    if isinstance(found, str):
        raise TypeError(f"{name} is not a JSON field")
    return found
