"""Named connections in client.yaml (ADR 0067): each a block under its
connection's name, read with its own credentials and loaded into a raw
dataset of its own (ADR 0058). What a connector's connection holds is in the
connector's module under ``sources/``."""

import re
from collections.abc import Callable, Collection, Mapping
from typing import Protocol, cast

from analytics_client_config.reader import ConfigError, Reader

_NAME = re.compile(r"[a-z][a-z0-9_]*")


class ListsTables(Protocol):
    """A connection's settings that list its tables by name."""

    @property
    def tables(self) -> Mapping[str, object]: ...


def connections[T](
    reader: Reader,
    parse: Callable[[Reader], T],
    flat_settings: Collection[str] = (),
) -> dict[str, T]:
    """The named connections under ``reader``, each parsed by ``parse``.
    Names are unique only within their source (ADR 0069)."""
    for key in flat_settings:
        if key in reader.values:
            raise ConfigError(
                f"{reader.origin}: {reader.path}: list each connection under a "
                f"connection name, such as {reader.path}.<name>.{key}"
            )
    found: dict[str, T] = {}
    for key in reader.values:
        name = cast(str, key)
        if not _NAME.fullmatch(name):
            raise reader.error(f"must match {_NAME.pattern}", name)
        found[name] = parse(reader.child(name))
    return found


def distinct_table_names(source: Reader, found: Mapping[str, object]) -> None:
    """Refuses two tables whose ``<connection>_<table>`` is one name, such as
    table ``d_products`` of ``c`` and table ``products`` of ``c_d``: for a
    source loaded by a job per table (ADR 0081), that name names each table's
    job and schedule. ``found`` holds the source's parsed connections, each
    with its ``tables``."""
    named: dict[str, str] = {}
    for connection, settings in cast(Mapping[str, ListsTables], found).items():
        for table in settings.tables:
            path = f"{source.path}.{connection}.tables.{table}"
            other = named.setdefault(f"{connection}_{table}", path)
            if other != path:
                raise ConfigError(
                    f"{source.origin}: {path} and {other} share the name "
                    f"{connection}_{table}, which names each table's job and "
                    "schedule; rename one"
                )


def tables[T](source: Reader, parse: Callable[[Reader], T]) -> dict[str, T]:
    """``tables`` of a connection: each table it loads, by the table's name,
    parsed by ``parse``."""
    listed = source.child("tables")
    if not listed.values:
        raise source.error("must be a nonempty mapping of table names", "tables")
    parsed: dict[str, T] = {}
    for table_key in listed.values:
        table = cast(str, table_key)
        if not _NAME.fullmatch(table):
            raise listed.error(f"must match {_NAME.pattern}", table)
        parsed[table] = parse(listed.child(table))
    return parsed
