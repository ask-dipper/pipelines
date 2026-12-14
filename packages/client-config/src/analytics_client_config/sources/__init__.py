"""One module per connector declaring each source's client.yaml block (ADR 0070)."""

import importlib
import pkgutil
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from typing import TypedDict, Unpack, cast

from analytics_client_config.lanes import Lane
from analytics_client_config.options import (
    Refreshed,
    Windowed,
    parse_refreshed,
    parse_windowed,
)
from analytics_client_config.reader import Reader
from analytics_client_config.schedules import Rules, allowed_audit_slots
from analytics_client_config.schema import (
    PIPE_SCHEMA,
    Schema,
    calendar_schema,
    refreshed_schema,
    windowed_schema,
)

# What a sample block of a source with history gives as its first day.
SAMPLE_WINDOW: Mapping[str, object] = {"history_start": "2026-01-01"}
REPORT_FIRST_DAY = "The first day of report history, in the reporting time zone."


@dataclass(frozen=True)
class SourceDeclaration[T]:
    """Everything client-config needs to know about one source. ``lane``,
    ``windowed``, ``weekly_audit`` and ``history_trim`` are each written here
    once; ``rules`` derives from them what ``parse`` and ``schema`` both
    take, so the parser and the JSON Schema accept the same block."""

    name: str
    connector: str
    lane: Lane
    parse: Callable[[Reader, Rules], T]
    schema: Callable[[Rules], Schema]
    takes_connections: bool = False
    # Whether the source reads days from a ``history_start``. Such a source
    # has a daily audit beside a refresh faster than daily (ADR 0077).
    windowed: bool = False
    history_trim: bool = False
    weekly_audit: bool = False
    # Refuses a source's connections that are each valid but clash with one
    # another, given the source's reader and its connections as ``parse``
    # returned them. Typed ``object`` so that ``T`` stays covariant.
    check_connections: Callable[[Reader, Mapping[str, object]], None] | None = None
    # Ordered (migration ID, old schema) pairs. In connection templates, the
    # expanded schema without the raw_ prefix also names the old local file.
    legacy_raw_schemas: tuple[tuple[str, str], ...] = ()
    # A valid example of what client.yaml holds under ``sources.<name>``: the
    # source's block, or one block by connection name. A client that lists
    # every source, such as the fixtures of ingestion and transformations, is
    # built from these, so a new source reaches them without being listed.
    sample: Mapping[str, object] = field(default_factory=dict[str, object])

    def __post_init__(self) -> None:
        if (self.weekly_audit or self.history_trim) and not self.windowed:
            raise ValueError(
                f"{self.name}: only a windowed source has a weekly audit or a "
                "history trim"
            )

        if self.history_trim and self.parse is not parse_windowed:
            raise ValueError(f"{self.name}: history_trim requires parse_windowed")

    @property
    def block_path(self) -> str:
        if self.takes_connections:
            return f"sources.{self.name}.<connection>"
        return f"sources.{self.name}"

    @property
    def rules(self) -> Rules:
        audits = allowed_audit_slots(
            self.lane, windowed=self.windowed, weekly_audit=self.weekly_audit
        )
        return Rules(self.lane, audits, self.history_trim)

    @property
    def block(self) -> Schema:
        """The JSON Schema of the source's block."""
        return self.schema(self.rules)

    def read(self, reader: Reader) -> T:
        """The source's block, or one of its connections', parsed."""
        return self.parse(reader, self.rules)


class WindowedFlags(TypedDict, total=False):
    """What a windowed source may set beside its name, lane and first day."""

    connector: str
    history_trim: bool
    # Pairs the source with a toolkit-owned Sunday weekly audit.
    weekly_audit: bool


def windowed_source(
    name: str, lane: Lane, first_day: str, **flags: Unpack[WindowedFlags]
) -> SourceDeclaration[Windowed]:
    return SourceDeclaration(
        name=name,
        connector=flags.get("connector", name),
        lane=lane,
        parse=parse_windowed,
        schema=lambda rules: windowed_schema(rules, first_day),
        windowed=True,
        history_trim=flags.get("history_trim", False),
        weekly_audit=flags.get("weekly_audit", False),
        sample=SAMPLE_WINDOW,
    )


def report_source(
    name: str, lane: Lane, **flags: Unpack[WindowedFlags]
) -> SourceDeclaration[Windowed]:
    return windowed_source(name, lane, REPORT_FIRST_DAY, **flags)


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
        parse=parse_refreshed,
        schema=refreshed_schema,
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
    weekly_audit_sources: frozenset[str]
    blocks: dict[str, Schema]

    @property
    def samples(self) -> dict[str, Mapping[str, object]]:
        """``sources`` of a client.yaml that lists every source."""
        return {name: item.sample for name, item in self.declarations.items()}

    def claims(self, name: str) -> bool:
        """Whether a pipe named ``name`` would share a source's raw dataset,
        settings file or state: a source's or connector's name, or one that
        starts like a connection's, ``<source>_`` or ``<connector>_``, even
        while that connection is off."""
        owners = (*self.connection_sources, *self.connection_connectors)
        return (
            name in self.source_names
            or name in self.connectors.values()
            or name.startswith(tuple(f"{owner}_" for owner in owners))
        )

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
        # Each block can be validated on its own. Its schedules all refer
        # to the same definition, even on individual tables and audits.
        definitions = {"$defs": {"calendar": calendar_schema()}}
        blocks: dict[str, Schema] = {"pipes.<pipe>": {**PIPE_SCHEMA, **definitions}}
        for item in ordered:
            blocks[item.block_path] = {**item.block, **definitions}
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
            weekly_audit_sources=frozenset(
                item.name for item in ordered if item.weekly_audit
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
