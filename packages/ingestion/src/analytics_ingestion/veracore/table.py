"""One VeraCore list endpoint and the table it loads.

``Table`` is this source's own and not a ``kit.rest.TableSpec``, the one
REST source outside it: a VeraCore list can have no key (packages, replaced
by the times a window lists) and answer a whole window in one unpaged
response that is halved when refused. ``kit.rest`` has neither, and no other
source needs them. Its nested lists work as ``kit.rest``'s do.
"""

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import cast

from dlt.common.data_types import TDataType
from dlt.common.schema.typing import TTableSchemaColumns

from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.parse import declared, json_object
from analytics_ingestion.kit.schema import Fields, columns

Record = dict[str, object]


@dataclass(frozen=True)
class Table:
    """One VeraCore list endpoint and the table it loads."""

    name: str
    path: str
    # Where a response holds its rows.
    selector: str
    # The merge key; None for a list without one, whose reread window
    # replaces every row stamped with a time it lists.
    key: str | None
    description: str
    fields: Fields
    # The column a windowed read filters on, and the endpoint's names for the
    # window's bounds; None reads every row, as a snapshot.
    window_field: str | None = None
    bounds: tuple[str, str] | None = None
    # Nested tables, ``<name>__<child>``, by child: their columns, and the
    # path to their list in VeraCore's record. A list inside an object is
    # moved to the root, so its table hangs off the root table.
    nested: Mapping[str, Fields] = field(default_factory=dict[str, Fields])
    lists: Mapping[str, tuple[str, ...]] = field(
        default_factory=dict[str, tuple[str, ...]]
    )
    # A nested table whose rows are built from the whole record rather than
    # read from one list of it.
    built: Mapping[str, Callable[[Record], list[Record]]] = field(
        default_factory=dict[str, Callable[[Record], list[Record]]]
    )
    # Whether the endpoint pages; one that does not answers the whole window.
    paged: bool = False
    # A status parameter: its name, the value every range of the window is
    # asked with, and the value asked once first, without bounds, for the
    # rows no range lists.
    status: tuple[str, str, str] | None = None
    # Lists that stay JSON in one column instead of becoming tables.
    flat: bool = False

    @property
    def manifest(self) -> windowed.Table:
        return windowed.Table(
            self.name,
            self.keys,
            self.window_field,
            self.description,
            nested={
                f"{self.name}__{child}": [
                    (name, kind) for name, (kind, _) in fields.items()
                ]
                for child, fields in self.nested.items()
            },
        )

    @property
    def keys(self) -> tuple[str, ...]:
        return () if self.key is None else (self.key,)

    def columns(self) -> TTableSchemaColumns:
        return columns(self.fields, self.keys)

    def row(self, item: object) -> dict[str, object]:
        """The declared columns of one VeraCore record, each nested list as a
        list of its declared columns. Everything else is dropped."""
        record = json_object(item)
        if record is None:
            raise ValueError(f"VeraCore {self.path} returned a malformed record")
        row = declared(record, self.fields)
        if self.key is not None and row[self.key] is None:
            raise ValueError(
                f"VeraCore {self.path} returned a record without {self.key}"
            )
        for child, fields in self.nested.items():
            row[child] = [
                declared(entry, fields) for entry in self._entries(record, child)
            ]
        return row

    def _entries(self, record: Record, child: str) -> list[Record]:
        if child in self.built:
            return self.built[child](record)
        return entries(record, self.lists[child])


def entries(record: Record, path: tuple[str, ...]) -> list[Record]:
    """The objects of the list at ``path`` in ``record``; none when any step
    is missing."""
    found: object = record
    for step in path:
        holder = json_object(found)
        found = None if holder is None else holder.get(step)
    items = cast(list[object], found) if isinstance(found, list) else []
    return [json_object(entry) or {} for entry in items]


def text(about: str) -> tuple[TDataType, str]:
    return ("text", about)


def count(about: str) -> tuple[TDataType, str]:
    return ("bigint", about)


def decimal(about: str) -> tuple[TDataType, str]:
    return ("decimal", about)
