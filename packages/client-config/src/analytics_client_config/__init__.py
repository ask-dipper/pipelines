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
from collections.abc import Callable, Mapping
from dataclasses import dataclass, fields
from datetime import date
from pathlib import Path
from typing import Literal, cast
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml

from analytics_client_config.blocks import HISTORY_TRIM_SOURCES
from analytics_client_config.connections import (
    CONNECTION_SOURCES,
    BigQueryConnection,
    SheetsConnection,
    SnowflakeConnection,
    WindowedConnection,
    bigquery_connection,
    connections,
    sheets_connection,
    snowflake_connection,
    unique_names,
    windowed_connection,
)
from analytics_client_config.lanes import CADENCES, FASTEST, LANES, Cadence, Lane
from analytics_client_config.pipes import Pipe, parse_pipes
from analytics_client_config.platform import Alerts, Dbt, SlackAlerts, alerts, dbt
from analytics_client_config.reader import ConfigError, Reader
from analytics_client_config.schedules import Refresh, refresh
from analytics_client_config.tables import SheetTab, SqlTable, captures_table

CONFIG_VARIABLE = "ANALYTICS_CLIENT_CONFIG"
DEFAULT_PATH = Path("/etc/analytics/client.yaml")
VERSION = 1

Warehouse = Literal["ducklake", "snowflake"]
WAREHOUSES: tuple[Warehouse, ...] = ("ducklake", "snowflake")

_SLUG = re.compile(r"[a-z][a-z0-9-]{0,39}")
_SHOP_ID = re.compile(r"gid://shopify/Shop/[0-9]+")


class _ConfigLoader(yaml.SafeLoader):
    """Leave dates as text so field readers name malformed dates in errors."""


_ConfigLoader.add_constructor(
    "tag:yaml.org,2002:timestamp", _ConfigLoader.construct_scalar
)


@dataclass(frozen=True)
class ShopifyCustomers:
    # The first day of customer updates, in the reporting time zone.
    history_start: date
    schedule: Refresh | None
    collect_tax_id: bool
    # Exact (namespace, key) pairs; empty collects no metafield values.
    approved_metafields: frozenset[tuple[str, str]]


@dataclass(frozen=True)
class Refreshed:
    """A source of snapshot tables: only how often its schedule refreshes."""

    schedule: Refresh | None


@dataclass(frozen=True)
class Windowed:
    """A source read in daily windows from ``history_start``, its first day:
    in the ad account's time zone for Meta Ads, else the reporting time zone."""

    history_start: date
    schedule: Refresh | None
    retain_from: date | None = None


@dataclass(frozen=True)
class LoopReturns:
    shop_id: str
    # The first day of returns, in the reporting time zone.
    history_start: date
    schedule: Refresh | None


@dataclass(frozen=True)
class Sources:
    """Listed sources are enabled. Sources without options hold no value."""

    shopify_orders: Windowed | None
    shopify_customers: ShopifyCustomers | None
    shopify_products: Refreshed | None
    shopify_inventory: Refreshed | None
    shopify_sessions: Windowed | None
    shopify_landing_pages: Windowed | None
    shopify_costs: Windowed | None
    shopify_gift_cards: Windowed | None
    shopify_store_credit_summaries: Windowed | None
    shopify_store_credit_transactions: Windowed | None
    shopify_subscriptions: Windowed | None
    shopify_inventory_history: Windowed | None
    shopify_discounts: Windowed | None
    klaviyo: Windowed | None
    loop_returns: LoopReturns | None
    tiktok_ads: Windowed | None
    ga4: Windowed | None
    google_ads: Windowed | None
    google_search_console: Windowed | None
    # ``schedule.start`` is the first insights day, in the ad account's zone.
    meta_ads: Windowed | None
    # BigQuery connections by name; each is enabled as ``bigquery.<name>``.
    bigquery: Mapping[str, BigQueryConnection]
    # Snowflake connections by name; each is enabled as ``snowflake.<name>``.
    snowflake: Mapping[str, SnowflakeConnection]
    # Groups of tabs by connection name; each is ``google_sheets.<name>``.
    google_sheets: Mapping[str, SheetsConnection]
    impact_radius: Windowed | None
    roster: Windowed | None
    fairing: Windowed | None
    okendo: Refreshed | None
    # VeraCore systems by connection name; each is ``veracore.<name>``.
    veracore: Mapping[str, WindowedConnection]
    gorgias: Windowed | None
    postscript: Windowed | None
    rivo: Windowed | None
    northbeam: Windowed | None

    @property
    def enabled(self) -> tuple[str, ...]:
        """Names of the enabled sources, sorted."""
        names = [f"{source}.{name}" for source, name in self.connections]
        for name in SOURCE_NAMES:
            value = cast(object, getattr(self, name))
            if name not in CONNECTION_SOURCES and value not in (None, False):
                names.append(name)
        return tuple(sorted(names))

    @property
    def connections(self) -> tuple[tuple[str, str], ...]:
        """Each named connection as (source, connection name)."""
        return tuple(
            (source, name)
            for source in CONNECTION_SOURCES
            for name in cast(Mapping[str, object], getattr(self, source))
        )


@dataclass(frozen=True)
class ClientConfig:
    client: str
    reporting_time_zone: str
    warehouse: Warehouse
    sources: Sources
    alerts: Alerts
    dbt: Dbt
    # The client's own pipes that load on their own, by name (ADR 0050).
    pipes: Mapping[str, Pipe]

    def enabled(self, source: str) -> bool:
        return source in self.sources.enabled


# The sources client.yaml may list, sorted.
SOURCE_NAMES = tuple(sorted(field.name for field in fields(Sources)))
# Each source's connector: the outside tool it loads from. Every Shopify source
# reads one store with one key, so they share a connector and its settings file,
# shopify.json. Any other source is a tool of its own.
SHOPIFY = "shopify"
CONNECTORS: Mapping[str, str] = {
    name: SHOPIFY if name.startswith(f"{SHOPIFY}_") else name for name in SOURCE_NAMES
}


def _metafields(reader: Reader) -> frozenset[tuple[str, str]]:
    value: object = reader.raw("approved_metafields") or []
    if not isinstance(value, list):
        raise reader.error("must be a list", "approved_metafields")
    pairs: set[tuple[str, str]] = set()
    for index, item in enumerate(cast(list[object], value)):
        path = ".".join(filter(None, (reader.path, "approved_metafields")))
        entry = Reader(reader.origin, f"{path}[{index}]", item, reader.accepted)
        entry.only("namespace", "key")
        namespace, key = entry.text("namespace"), entry.text("key")
        if "*" in namespace or "*" in key:
            raise entry.error("must name one exact metafield, without wildcards")
        pairs.add((namespace, key))
    return frozenset(pairs)


def _shopify_customers(source: Reader) -> ShopifyCustomers:
    source.only("history_start", "schedule", "collect_tax_id", "approved_metafields")
    return ShopifyCustomers(
        source.day("history_start"),
        refresh(source, LANES["shopify_customers"]),
        source.boolean("collect_tax_id", False),
        _metafields(source),
    )


def _loop_returns(source: Reader) -> LoopReturns:
    source.only("shop_id", "history_start", "schedule")
    return LoopReturns(
        source.text("shop_id", _SHOP_ID),
        source.day("history_start"),
        refresh(source, LANES["loop_returns"]),
    )


def _windowed(source: Reader, name: str) -> Windowed:
    retention = ("retain_from",) if name in HISTORY_TRIM_SOURCES else ()
    source.only("history_start", "schedule", *retention)
    first = source.day("history_start")
    floor = source.day("retain_from") if source.has("retain_from") else None
    if floor is not None and first < floor:
        raise source.error("must be on or after retain_from", "history_start")
    return Windowed(first, refresh(source, LANES[name]), floor)


def _refreshed(source: Reader, lane: Lane) -> Refreshed:
    source.only("schedule")
    return Refreshed(refresh(source, lane))


def _sources(reader: Reader) -> Sources:
    reader.only(*SOURCE_NAMES)

    def parsed[T](name: str, parse: Callable[[Reader], T]) -> T | None:
        return parse(reader.child(name)) if reader.has(name) else None

    def windowed(name: str) -> Windowed | None:
        return parsed(name, lambda source: _windowed(source, name))

    def refreshed(name: str) -> Refreshed | None:
        return parsed(name, lambda source: _refreshed(source, LANES[name]))

    # Parsed ahead of the call, which fixes the order errors and settings appear in.
    orders = windowed("shopify_orders")
    customers = parsed("shopify_customers", _shopify_customers)
    products = refreshed("shopify_products")
    loop = parsed("loop_returns", _loop_returns)
    # "shopify" names the settings file every Shopify source shares.
    reserved = (*SOURCE_NAMES, SHOPIFY)
    bigquery = connections(reader.child("bigquery"), reserved, bigquery_connection)
    snowflake = connections(reader.child("snowflake"), reserved, snowflake_connection)
    veracore = connections(
        reader.child("veracore"),
        reserved,
        lambda source: windowed_connection(source, "veracore"),
    )
    sheets = connections(reader.child("google_sheets"), reserved, sheets_connection)
    listed = {
        "bigquery": bigquery.keys(),
        "snowflake": snowflake.keys(),
        "veracore": veracore.keys(),
        "google_sheets": sheets.keys(),
    }
    unique_names(reader, {source: listed[source] for source in CONNECTION_SOURCES})
    return Sources(
        shopify_orders=orders,
        shopify_customers=customers,
        shopify_products=products,
        shopify_inventory=refreshed("shopify_inventory"),
        shopify_sessions=windowed("shopify_sessions"),
        shopify_landing_pages=windowed("shopify_landing_pages"),
        shopify_costs=windowed("shopify_costs"),
        shopify_gift_cards=windowed("shopify_gift_cards"),
        shopify_store_credit_summaries=windowed("shopify_store_credit_summaries"),
        shopify_store_credit_transactions=windowed("shopify_store_credit_transactions"),
        shopify_subscriptions=windowed("shopify_subscriptions"),
        shopify_inventory_history=windowed("shopify_inventory_history"),
        shopify_discounts=windowed("shopify_discounts"),
        klaviyo=windowed("klaviyo"),
        loop_returns=loop,
        tiktok_ads=windowed("tiktok_ads"),
        ga4=windowed("ga4"),
        google_ads=windowed("google_ads"),
        google_search_console=windowed("google_search_console"),
        meta_ads=windowed("meta_ads"),
        bigquery=bigquery,
        snowflake=snowflake,
        google_sheets=sheets,
        impact_radius=windowed("impact_radius"),
        roster=windowed("roster"),
        fairing=windowed("fairing"),
        okendo=refreshed("okendo"),
        veracore=veracore,
        gorgias=windowed("gorgias"),
        postscript=windowed("postscript"),
        rivo=windowed("rivo"),
        northbeam=windowed("northbeam"),
    )


def parse(text: str, origin: str = "client.yaml") -> ClientConfig:
    """Parse configuration text; ``origin`` names it in errors."""
    return _parse(text, origin, None)


def accepted_settings(text: str) -> dict[str, tuple[str, ...]]:
    """The settings each mapping of this valid client.yaml accepts, by the
    mapping's path; the file itself is ``""``. It lists what the parser
    allows there, whether or not the file sets it."""
    accepted: dict[str, tuple[str, ...]] = {}
    _ = _parse(text, "client.yaml", accepted)
    return accepted


def _parse(
    text: str, origin: str, accepted: dict[str, tuple[str, ...]] | None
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
    sources = _sources(root.child("sources"))
    # "shopify" names the settings file every Shopify source shares.
    taken = {*SOURCE_NAMES, *(name for _, name in sources.connections), SHOPIFY}
    return ClientConfig(
        client=root.text("client", _SLUG),
        reporting_time_zone=zone,
        warehouse=warehouse,
        sources=sources,
        alerts=alerts(root.child("alerts")),
        dbt=dbt(root.child("dbt")),
        pipes=parse_pipes(root.child("pipes"), taken),
    )


def config_path(env: Mapping[str, str]) -> Path:
    path = Path(env.get(CONFIG_VARIABLE, "").strip() or DEFAULT_PATH)
    if not path.is_absolute():
        raise ConfigError(f"{CONFIG_VARIABLE} must be an absolute path")
    return path


def load(env: Mapping[str, str]) -> ClientConfig:
    """Read the file ``ANALYTICS_CLIENT_CONFIG`` names, or the default path."""
    path = config_path(env)
    try:
        text = path.read_text()
    except OSError:
        raise ConfigError(
            f"{path}: client configuration is unreadable; mount client.yaml "
            f"there or set {CONFIG_VARIABLE}"
        ) from None
    return parse(text, str(path))


__all__ = [
    "CADENCES",
    "CONFIG_VARIABLE",
    "CONNECTION_SOURCES",
    "CONNECTORS",
    "DEFAULT_PATH",
    "FASTEST",
    "HISTORY_TRIM_SOURCES",
    "LANES",
    "SOURCE_NAMES",
    "WAREHOUSES",
    "Alerts",
    "BigQueryConnection",
    "Cadence",
    "ClientConfig",
    "ConfigError",
    "Dbt",
    "Lane",
    "LoopReturns",
    "Pipe",
    "Refresh",
    "Refreshed",
    "ShopifyCustomers",
    "SheetTab",
    "SheetsConnection",
    "SlackAlerts",
    "SnowflakeConnection",
    "Sources",
    "SqlTable",
    "Warehouse",
    "Windowed",
    "WindowedConnection",
    "accepted_settings",
    "captures_table",
    "config_path",
    "load",
    "parse",
]
