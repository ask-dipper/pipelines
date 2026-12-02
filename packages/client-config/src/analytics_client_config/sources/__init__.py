"""One module per connector declaring each source's client.yaml block (ADR 0070)."""

import importlib
import pkgutil
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from typing import Literal, cast

from analytics_client_config.lanes import Lane
from analytics_client_config.options import (
    Refreshed,
    Windowed,
    parse_refreshed,
    parse_windowed,
)
from analytics_client_config.reader import Reader
from analytics_client_config.schema import (
    PIPE_SCHEMA,
    Schema,
    refreshed_schema,
    report_schema,
    windowed_schema,
)

MIGRATION_UNIFY_RAW_SCHEMAS = "0001_unify_raw_schema_names"


@dataclass(frozen=True)
class SourceDeclaration[T]:
    """Everything client-config needs to know about one source."""

    name: str
    connector: str
    lane: Lane
    parse: Callable[[Reader], T]
    schema: Schema
    takes_connections: bool = False
    history_trim: bool = False
    flat_settings: tuple[str, ...] = ()
    kind: Literal["windowed", "refreshed", "custom"] = "custom"
    legacy_raw_schemas: tuple[tuple[str, str], ...] = ()

    @property
    def block_path(self) -> str:
        if self.takes_connections:
            return f"sources.{self.name}.<connection>"
        return f"sources.{self.name}"


def windowed_source(
    name: str,
    lane: Lane,
    first_day: str,
    *,
    connector: str | None = None,
) -> SourceDeclaration[Windowed]:
    return SourceDeclaration(
        name=name,
        connector=connector or name,
        lane=lane,
        parse=lambda reader: parse_windowed(reader, lane),
        schema=windowed_schema(lane, first_day),
        kind="windowed",
    )


def report_source(
    name: str,
    lane: Lane,
    *,
    connector: str,
    history_trim: bool = False,
) -> SourceDeclaration[Windowed]:
    return SourceDeclaration(
        name=name,
        connector=connector,
        lane=lane,
        parse=lambda reader: parse_windowed(reader, lane, history_trim=history_trim),
        schema=report_schema(lane, history_trim=history_trim),
        history_trim=history_trim,
        kind="windowed",
    )


def refreshed_source(
    name: str,
    lane: Lane,
    *,
    connector: str | None = None,
) -> SourceDeclaration[Refreshed]:
    return SourceDeclaration(
        name=name,
        connector=connector or name,
        lane=lane,
        parse=lambda reader: parse_refreshed(reader, lane),
        schema=refreshed_schema(lane),
        kind="refreshed",
    )


@dataclass(frozen=True)
class SourceRegistry:
    """Derived source metadata built from an explicit iterable of declarations."""

    declarations: Mapping[str, SourceDeclaration[object]]
    source_names: tuple[str, ...]
    connectors: Mapping[str, str]
    connection_connectors: frozenset[str]
    connection_sources: tuple[str, ...]
    lanes: Mapping[str, Lane]
    history_trim_sources: frozenset[str]
    blocks: dict[str, Schema]

    @classmethod
    def from_declarations(
        cls, items: Iterable[SourceDeclaration[object]]
    ) -> "SourceRegistry":
        ordered = sorted(items, key=lambda item: item.name)
        declarations: dict[str, SourceDeclaration[object]] = {}
        for item in ordered:
            if item.name in declarations:
                raise ValueError(f"Duplicate source declaration: {item.name}")
            declarations[item.name] = item
        connection_connectors = frozenset(
            item.connector for item in ordered if item.takes_connections
        )
        for item in ordered:
            if item.connector in connection_connectors and not item.takes_connections:
                raise ValueError(
                    f"{item.name}: connector {item.connector!r} takes named "
                    "connections, so every source of it must too"
                )
        blocks: dict[str, Schema] = {"pipes.<pipe>": PIPE_SCHEMA}
        for item in ordered:
            blocks[item.block_path] = item.schema
        return cls(
            declarations=declarations,
            source_names=tuple(declarations),
            connectors={item.name: item.connector for item in ordered},
            connection_connectors=connection_connectors,
            connection_sources=tuple(
                item.name for item in ordered if item.connector in connection_connectors
            ),
            lanes={item.name: item.lane for item in ordered},
            history_trim_sources=frozenset(
                item.name for item in ordered if item.history_trim
            ),
            blocks=blocks,
        )


def discover() -> tuple[SourceDeclaration[object], ...]:
    """Discover every connector module in ``analytics_client_config.sources``."""
    found: list[SourceDeclaration[object]] = []
    for info in sorted(pkgutil.iter_modules(__path__), key=lambda item: item.name):
        if info.name.startswith("_"):
            continue
        module = importlib.import_module(f"{__name__}.{info.name}")
        if hasattr(module, "SOURCES"):
            found.extend(cast(Iterable[SourceDeclaration[object]], module.SOURCES))
        elif hasattr(module, "SOURCE"):
            found.append(cast(SourceDeclaration[object], module.SOURCE))
        else:
            raise ValueError(
                f"{module.__name__}: expected SOURCE or SOURCES declaration"
            )
    return tuple(found)


DEFAULT_REGISTRY = SourceRegistry.from_declarations(discover())
