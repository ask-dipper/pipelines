"""One REST list and the raw table it loads, for a dlt ``rest_api`` source.

A source declares each list it reads as a ``TableSpec``: the table's name,
key, window field (none for a snapshot) and description, which make its
manifest ``Table``; the list's path and the response field its records are
under; and the columns it keeps, as ``kit.schema.Fields``. ``resource``
builds the list's ``rest_api`` resource for one read, with the request
parameters the source gives it, such as the window's bounds.

A row keeps only the declared columns, its objects flattened as dlt names
them (``kit.parse.declared``), and the load fails on any other column or
type (``kit.schema.DECLARED_ONLY``). The key and the ``required`` columns
are not null: a record without one fails the read before anything loads.
A list inside a record can load as a nested table, ``<name>__<child>``,
with declared columns of its own (``nested``, ``lists`` and
``nested_required``).

Every ``rest_api`` source declares its lists this way but VeraCore, whose
lists include a table without a key and an unpaged list that is halved when
refused (``veracore.tables``).
"""

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import cast

from dlt.common.schema.typing import TTableSchemaColumns
from dlt.sources.rest_api.typing import (
    Endpoint,
    EndpointResource,
    IncrementalConfig,
    PaginatorConfig,
)

from analytics_ingestion.kit.parse import declared, json_object
from analytics_ingestion.kit.schema import DECLARED_ONLY, Fields, columns
from analytics_ingestion.kit.windowed import Table

Row = dict[str, object]


@dataclass(frozen=True)
class TableSpec:
    """One REST list and the table it loads; ``window`` None is a snapshot."""

    name: str
    path: str
    fields: Fields
    key: tuple[str, ...]
    description: str
    window: str | None = None
    # The response field that holds the list's records.
    selector: str = "data"
    # Columns besides the key that every record has.
    required: tuple[str, ...] = ()
    # The windowed table whose every key this snapshot lists (``kit.prune``).
    prunes: str | None = None
    # How the list pages when the client's own paginator does not fit. A
    # paginator object keeps its place, so a source makes one for each read
    # (``dataclasses.replace``); a name such as ``single_page`` can be declared.
    paginator: PaginatorConfig | None = None
    # Whether dlt reads the list beside the source's others.
    parallelized: bool = False
    # Nested tables, ``<name>__<child>``, by child: their columns, and the
    # path to their list in the record. A list inside an object is moved to
    # the root, so its table hangs off the root table. A record without the
    # list, or with it null, has no child rows; any other non-list fails.
    nested: Mapping[str, Fields] = field(default_factory=dict[str, Fields])
    lists: Mapping[str, tuple[str, ...]] = field(
        default_factory=dict[str, tuple[str, ...]]
    )
    # Columns every child row of a nested table has, such as its ID.
    nested_required: Mapping[str, tuple[str, ...]] = field(
        default_factory=dict[str, tuple[str, ...]]
    )

    @property
    def manifest(self) -> Table:
        """The table as the source's manifest lists it."""
        return Table(
            self.name,
            self.key,
            self.window,
            self.description,
            nested={
                f"{self.name}__{child}": [
                    (name, kind) for name, (kind, _) in fields.items()
                ]
                for child, fields in self.nested.items()
            },
            prunes=self.prunes,
        )

    def columns(self) -> TTableSchemaColumns:
        """The declared columns' hints; only the key and ``required`` are not
        null."""
        return columns(self.fields, (*self.key, *self.required))

    def nested_columns(self, child: str) -> TTableSchemaColumns:
        """Nested table ``child``'s hints; only its ``nested_required``
        columns are not null."""
        return columns(self.nested[child], self.nested_required.get(child, ()))

    def row(self, item: object) -> Row:
        """The declared columns of one record and its nested rows. A record
        that is not an object, or lacks a key or required column, fails the
        read."""
        record = json_object(item)
        if record is None:
            raise ValueError(f"{self.path} returned a record that is not an object")
        row = self._declared(record, self.fields, (*self.key, *self.required))
        for child, path in self.lists.items():
            row[child] = [
                self._declared(
                    entry,
                    self.nested[child],
                    self.nested_required.get(child, ()),
                    child,
                )
                for entry in self._entries(record, path)
            ]
        return row

    def _declared(
        self,
        record: dict[str, object],
        fields: Fields,
        required: tuple[str, ...],
        child: str = "",
    ) -> Row:
        """``record``'s declared columns; ``child`` names its nested table."""
        row = declared(record, fields)
        missing = [name for name in required if row[name] is None]
        if missing:
            owner = f"{child} row" if child else "record"
            raise ValueError(
                f"{self.path} returned a {owner} without {', '.join(missing)}"
            )
        return row

    def _entries(
        self, record: dict[str, object], path: tuple[str, ...]
    ) -> list[dict[str, object]]:
        """The objects of the list at ``path``; none when it or an object on
        the way is absent or null. A merge replaces a parent's children, so
        any other value fails rather than reading as an empty list."""
        malformed = ValueError(f"{self.path} returned a malformed {'.'.join(path)}")
        found: object = record
        for step in path:
            if found is None:
                return []
            holder = json_object(found)
            if holder is None:
                raise malformed
            found = holder.get(step)
        if found is None:
            return []
        if not isinstance(found, list):
            raise malformed
        entries = [json_object(entry) for entry in cast(list[object], found)]
        objects = [entry for entry in entries if entry is not None]
        if len(objects) != len(entries):
            raise malformed
        return objects


def resource(
    spec: TableSpec,
    params: Mapping[str, object],
    shape: Callable[[object], Row] | None = None,
    incremental: IncrementalConfig | None = None,
) -> EndpointResource:
    """``spec``'s ``rest_api`` resource: its list asked with ``params``, each
    record made a row by ``shape`` (``spec.row`` unless the source adds to
    it), merged on the key when windowed and replaced when a snapshot.
    ``incremental`` bounds a list the API cannot filter by the window; its
    values come from the window (ADR 0058)."""
    endpoint: Endpoint = {
        "path": spec.path,
        "data_selector": spec.selector,
        "params": dict(params),
    }
    if incremental is not None:
        endpoint["incremental"] = incremental
    if spec.paginator is not None:
        endpoint["paginator"] = spec.paginator
    built: EndpointResource = {
        "name": spec.name,
        "primary_key": list(spec.key),
        "write_disposition": "replace" if spec.window is None else "merge",
        "columns": spec.columns(),
        "schema_contract": DECLARED_ONLY,
        "endpoint": endpoint,
        # dlt passes a one-argument step the record alone.
        "processing_steps": [{"map": shape or spec.row}],
    }
    if spec.nested:
        built["nested_hints"] = {
            child: {"columns": spec.nested_columns(child)} for child in spec.nested
        }
    if spec.parallelized:
        built["parallelized"] = True
    return built
