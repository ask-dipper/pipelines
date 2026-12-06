"""The client configuration file: one per client, checked in, no secrets.

ADR 0030 gives each client a repository with one ``client.yaml``. Every toolkit
service reads it from ``ANALYTICS_CLIENT_CONFIG`` (default
``/etc/analytics/client.yaml``) and stops at startup if it does not parse.
Secrets never belong here; they stay in the environment file (ADR 0032).

``parse`` and ``load`` return a typed ``ClientConfig`` or raise ``ConfigError``
naming the file and the field. Unknown keys are errors, so a misspelled setting
never falls back to a default silently.
"""

import re
from collections.abc import Mapping
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Literal, cast
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml

from analytics_client_config.connections import (
    BigQueryConnection,
    SheetsConnection,
    SnowflakeConnection,
    connections,
)
from analytics_client_config.environments import ENVIRONMENTS, RUNTIME_ENVIRONMENTS
from analytics_client_config.lanes import CADENCES, FASTEST, Cadence, Lane
from analytics_client_config.legacy_state import (
    MIGRATION_STATUS_VARIABLE,
    pending_legacy_roots,
    pending_migration_sources,
    read_pending_status,
    write_pending_status,
)
from analytics_client_config.migrations import (
    MIGRATION_UNIFY_RAW_SCHEMAS,
    SchemaRename,
    migration_fingerprint,
    raw_dataset_name,
    raw_target_name,
    renames_for_config,
    renames_for_source,
)
from analytics_client_config.options import (
    LoopReturns,
    Refreshed,
    ShopifyCustomers,
    Windowed,
)
from analytics_client_config.pipe_repository import PipeRepository
from analytics_client_config.pipes import Pipe, parse_pipes
from analytics_client_config.platform import (
    Alerts,
    Dbt,
    DuckLakeSettings,
    SlackAlerts,
    alerts,
    dbt,
    ducklake,
)
from analytics_client_config.reader import ConfigError, Reader
from analytics_client_config.schedules import (
    AUDIT_SLOTS,
    TIMED,
    Audit,
    Audits,
    AuditSlot,
    Refresh,
    allowed_audit_slots,
)
from analytics_client_config.sources import (
    DEFAULT_REGISTRY,
    SourceDeclaration,
    SourceRegistry,
)
from analytics_client_config.tables import SheetTab, SqlTable, captures_table

CONFIG_VARIABLE = "ANALYTICS_CLIENT_CONFIG"
DEFAULT_PATH = Path("/etc/analytics/client.yaml")
VERSION = 1

Warehouse = Literal["ducklake", "snowflake"]
WAREHOUSES: tuple[Warehouse, ...] = ("ducklake", "snowflake")

_SLUG = re.compile(r"[a-z][a-z0-9-]{0,39}")

SOURCE_NAMES = DEFAULT_REGISTRY.source_names
CONNECTORS = DEFAULT_REGISTRY.connectors
CONNECTION_CONNECTORS = DEFAULT_REGISTRY.connection_connectors
CONNECTION_SOURCES = DEFAULT_REGISTRY.connection_sources
LANES = DEFAULT_REGISTRY.lanes
HISTORY_TRIM_SOURCES = DEFAULT_REGISTRY.history_trim_sources
WEEKLY_AUDIT_SOURCES = DEFAULT_REGISTRY.weekly_audit_sources
SAMPLE_SOURCES = DEFAULT_REGISTRY.samples


class _ConfigLoader(yaml.SafeLoader):
    """Leave dates as text so field readers name malformed dates in errors."""


_ConfigLoader.add_constructor(
    "tag:yaml.org,2002:timestamp", _ConfigLoader.construct_scalar
)


@dataclass(frozen=True)
class Sources:
    """Listed sources are enabled, stored by declaration name."""

    options: Mapping[str, object]
    registry: SourceRegistry = DEFAULT_REGISTRY

    def get[T](self, declaration: SourceDeclaration[T]) -> T | None:
        """Parsed options for a single source, or None when unlisted."""
        if declaration.takes_connections:
            raise TypeError(
                f"{declaration.name} takes named connections; use connections_of()"
            )
        return cast(T | None, self.options.get(declaration.name))

    def connections_of[T](self, declaration: SourceDeclaration[T]) -> Mapping[str, T]:
        """Parsed named connections for a connection source."""
        if not declaration.takes_connections:
            raise TypeError(f"{declaration.name} is a single source; use get()")
        return cast(Mapping[str, T], self.options.get(declaration.name, {}))

    def raw(self, name: str) -> object:
        """Parsed options (or connection mapping) for ``name`` by string key."""
        return self.options.get(name)

    @property
    def enabled(self) -> tuple[str, ...]:
        """Names of the enabled sources, sorted."""
        names = [f"{source}.{name}" for source, name in self.connections]
        for name, value in self.options.items():
            if name not in self.registry.connection_sources and value not in (
                None,
                False,
            ):
                names.append(name)
        return tuple(sorted(names))

    @property
    def connections(self) -> tuple[tuple[str, str], ...]:
        """Each named connection as (source, connection name)."""
        return tuple(
            (source, name)
            for source in self.registry.connection_sources
            for name in cast(Mapping[str, object], self.options.get(source, {}))
        )


@dataclass(frozen=True)
class ClientConfig:
    client: str
    reporting_time_zone: str
    warehouse: Warehouse
    sources: Sources
    alerts: Alerts
    dbt: Dbt
    # How long a DuckLake keeps its history; None on Snowflake (ADR 0078).
    ducklake: DuckLakeSettings | None
    # The client's own pipes that load on their own, by name (ADR 0050).
    pipes: Mapping[str, Pipe]

    pipe_repository: PipeRepository = PipeRepository()

    def was_published_pipe(self, name: str) -> bool:
        return self.pipe_repository.was_published_pipe(name)

    def enabled(self, source: str) -> bool:
        return source in self.sources.enabled


def _sources(reader: Reader, registry: SourceRegistry) -> Sources:
    reader.only(*registry.source_names)
    parsed: dict[str, object] = {}
    for name, declaration in registry.declarations.items():
        if declaration.takes_connections:
            found = connections(
                reader.child(name), declaration.parse, declaration.flat_settings
            )
            if declaration.check_connections is not None:
                declaration.check_connections(reader.child(name), found)
            parsed[name] = found
        else:
            parsed[name] = (
                declaration.parse(reader.child(name)) if reader.has(name) else None
            )
    return Sources(options=parsed, registry=registry)


def parse(
    text: str,
    origin: str = "client.yaml",
    *,
    registry: SourceRegistry = DEFAULT_REGISTRY,
) -> ClientConfig:
    """Parse configuration text; ``origin`` names it in errors."""
    return _parse(text, origin, None, registry)


def accepted_settings(
    text: str, *, registry: SourceRegistry = DEFAULT_REGISTRY
) -> dict[str, tuple[str, ...]]:
    """The settings each mapping of this valid client.yaml accepts, by the
    mapping's path; the file itself is ``""``. It lists what the parser
    allows there, whether or not the file sets it."""
    accepted: dict[str, tuple[str, ...]] = {}
    _ = _parse(text, "client.yaml", accepted, registry)
    return accepted


def _parse(
    text: str,
    origin: str,
    accepted: dict[str, tuple[str, ...]] | None,
    registry: SourceRegistry,
) -> ClientConfig:
    try:
        document = cast(object, yaml.load(text, Loader=_ConfigLoader))
    except yaml.YAMLError:
        raise ConfigError(f"{origin}: file is not valid YAML") from None
    root = Reader(origin, "", document, accepted)
    root.only(
        "version",
        "client",
        "reporting_time_zone",
        "warehouse",
        "sources",
        "alerts",
        "dbt",
        "ducklake",
        "pipes",
    )
    if root.raw("version") != VERSION:
        raise root.error(f"must be {VERSION}", "version")
    zone = root.text("reporting_time_zone")
    try:
        _ = ZoneInfo(zone)
    except (ZoneInfoNotFoundError, ValueError):
        raise root.error("must be an IANA time zone", "reporting_time_zone") from None
    warehouse = root.text("warehouse")
    if warehouse not in WAREHOUSES:
        raise root.error(f"must be one of {', '.join(WAREHOUSES)}", "warehouse")
    sources = _sources(root.child("sources"), registry)
    taken = {
        *registry.source_names,
        *registry.connectors.values(),
    }
    reserved_prefixes = {
        *(f"{source}_" for source in registry.connection_sources),
        *(f"{connector}_" for connector in registry.connection_connectors),
    }
    return ClientConfig(
        client=root.text("client", _SLUG),
        reporting_time_zone=zone,
        warehouse=warehouse,
        sources=sources,
        alerts=alerts(root.child("alerts")),
        dbt=dbt(root.child("dbt")),
        ducklake=ducklake(root, warehouse),
        pipes=parse_pipes(root.child("pipes"), taken, reserved_prefixes),
    )


def config_path(env: Mapping[str, str]) -> Path:
    path = Path(env.get(CONFIG_VARIABLE, "").strip() or DEFAULT_PATH)
    if not path.is_absolute():
        raise ConfigError(f"{CONFIG_VARIABLE} must be an absolute path")
    return path


def load(
    env: Mapping[str, str], *, registry: SourceRegistry = DEFAULT_REGISTRY
) -> ClientConfig:
    """Read the file ``ANALYTICS_CLIENT_CONFIG`` names, or the default path,
    with the sources ``registry`` declares."""
    path = config_path(env)
    try:
        text = path.read_text()
    except OSError:
        raise ConfigError(
            f"{path}: client configuration is unreadable; mount client.yaml "
            f"there or set {CONFIG_VARIABLE}"
        ) from None
    return replace(
        parse(text, str(path), registry=registry),
        pipe_repository=PipeRepository.from_env(env),
    )


__all__ = [
    "AUDIT_SLOTS",
    "CADENCES",
    "CONFIG_VARIABLE",
    "CONNECTION_CONNECTORS",
    "CONNECTION_SOURCES",
    "CONNECTORS",
    "DEFAULT_PATH",
    "DEFAULT_REGISTRY",
    "ENVIRONMENTS",
    "FASTEST",
    "HISTORY_TRIM_SOURCES",
    "LANES",
    "MIGRATION_STATUS_VARIABLE",
    "MIGRATION_UNIFY_RAW_SCHEMAS",
    "RUNTIME_ENVIRONMENTS",
    "SAMPLE_SOURCES",
    "SOURCE_NAMES",
    "TIMED",
    "WAREHOUSES",
    "WEEKLY_AUDIT_SOURCES",
    "Alerts",
    "Audit",
    "AuditSlot",
    "Audits",
    "BigQueryConnection",
    "Cadence",
    "ClientConfig",
    "ConfigError",
    "Dbt",
    "DuckLakeSettings",
    "Lane",
    "LoopReturns",
    "Pipe",
    "Refresh",
    "Refreshed",
    "SchemaRename",
    "ShopifyCustomers",
    "SheetTab",
    "SheetsConnection",
    "SlackAlerts",
    "SnowflakeConnection",
    "SourceDeclaration",
    "SourceRegistry",
    "Sources",
    "SqlTable",
    "Warehouse",
    "Windowed",
    "accepted_settings",
    "allowed_audit_slots",
    "captures_table",
    "config_path",
    "load",
    "migration_fingerprint",
    "parse",
    "pending_legacy_roots",
    "pending_migration_sources",
    "raw_dataset_name",
    "raw_target_name",
    "read_pending_status",
    "renames_for_config",
    "renames_for_source",
    "write_pending_status",
]
