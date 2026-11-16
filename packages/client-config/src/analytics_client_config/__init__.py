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
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Literal, cast
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import yaml

CONFIG_VARIABLE = "ANALYTICS_CLIENT_CONFIG"
DEFAULT_PATH = Path("/etc/analytics/client.yaml")
VERSION = 1

Warehouse = Literal["ducklake", "snowflake"]
WAREHOUSES: tuple[Warehouse, ...] = ("ducklake", "snowflake")

# What a client may ask for in ``schedule.refresh``, fastest first (ADR 0040).
Cadence = Literal["every_5_minutes", "every_15_minutes", "hourly", "daily", "weekly"]
CADENCES: tuple[Cadence, ...] = (
    "every_5_minutes",
    "every_15_minutes",
    "hourly",
    "daily",
    "weekly",
)
# How often a source's scheduled load can run for most brands. A lane is a
# floor: a client may name its fastest cadence or any slower one.
Lane = Literal["sub_hourly", "hourly", "daily", "weekly"]
FASTEST: Mapping[Lane, Cadence] = {
    "sub_hourly": "every_5_minutes",
    "hourly": "hourly",
    "daily": "daily",
    "weekly": "weekly",
}
# Estimates from each load's cost and its source's limits, not measurements
# across brands. Sources that are not listed here have no schedule.
LANES: Mapping[str, Lane] = {
    # One query job per table, billed by bytes read; snapshots keep every read.
    "bigquery": "daily",
    # Reports are per day and each run rereads the last 14 days.
    "ga4": "daily",
    # Ad platforms report per day and restate recent days.
    "google_ads": "daily",
    "meta_ads": "daily",
    "tiktok_ads": "daily",
    # A capture is a few bounded reads of the configured tabs.
    "google_sheets": "sub_hourly",
    # Every run sweeps every entity.
    "klaviyo": "daily",
    "shopify_discounts": "daily",
    # Incremental reads from a cursor.
    "shopify_orders": "sub_hourly",
    "shopify_customers": "sub_hourly",
    "shopify_products": "hourly",
    # Every run sweeps every inventory level.
    "shopify_inventory": "hourly",
    # A refresh rereads yesterday and today; sessions are hourly rows, landing
    # pages daily rows.
    "shopify_sessions": "hourly",
    "shopify_landing_pages": "daily",
}

_SLUG = re.compile(r"[a-z][a-z0-9-]{0,39}")
_SHOP_ID = re.compile(r"gid://shopify/Shop/[0-9]+")
_URL = re.compile(r"https?://[^\s]+")
_NAME = re.compile(r"[a-z][a-z0-9_]*")
_COLUMN = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_PROJECT = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]*")
_LOCATION = re.compile(r"[A-Za-z0-9-]+")


class _ConfigLoader(yaml.SafeLoader):
    """Leave dates as text so field readers name malformed dates in errors."""


_ConfigLoader.add_constructor(
    "tag:yaml.org,2002:timestamp", _ConfigLoader.construct_scalar
)


class ConfigError(ValueError):
    """The client configuration is missing or invalid."""


@dataclass(frozen=True)
class Schedule:
    """Turns on a source's schedules. ``refresh`` is how often the client
    wants its load to run, no faster than the source's lane."""

    start: datetime
    refresh: Cadence


@dataclass(frozen=True)
class Refresh:
    """Turns on the schedule of a source that needs no start instant.
    ``refresh`` is how often the client wants its load to run, no faster than
    the source's lane."""

    refresh: Cadence


@dataclass(frozen=True)
class ShopifyOrders:
    """``history_start`` turns on weekly history loads from that instant's
    week; None registers none."""

    schedule: Schedule | None
    refresh_workers: int
    history_start: datetime | None


@dataclass(frozen=True)
class ShopifyCustomers:
    schedule: Schedule | None
    collect_tax_id: bool
    # Exact (namespace, key) pairs; empty collects no metafield values.
    approved_metafields: frozenset[tuple[str, str]]


@dataclass(frozen=True)
class ShopifyProducts:
    schedule: Schedule | None


@dataclass(frozen=True)
class ShopifyInventory:
    schedule: Schedule | None


@dataclass(frozen=True)
class ShopifyReport:
    """Daily report history uses shop-local date labels, not instants."""

    schedule: Schedule | None
    history_start: date | None


@dataclass(frozen=True)
class ShopifyDiscounts:
    schedule: Schedule | None


@dataclass(frozen=True)
class Klaviyo:
    schedule: Schedule | None


@dataclass(frozen=True)
class Ga4:
    """``history_start`` is the first day of reports, in the GA4 property's
    time zone."""

    history_start: date
    schedule: Refresh | None


@dataclass(frozen=True)
class LoopReturns:
    shop_id: str
    history_start: datetime
    max_removed_rows: int


BigQueryMode = Literal["snapshot", "scd2", "change_timestamp"]
BIGQUERY_MODES: tuple[BigQueryMode, ...] = ("snapshot", "scd2", "change_timestamp")


@dataclass(frozen=True)
class BigQueryTable:
    """How one BigQuery table or view loads.

    ``snapshot`` keeps every complete read; ``scd2`` keeps row history from
    complete reads; ``change_timestamp`` reads rows past ``cursor`` and merges
    them on ``primary_key``."""

    mode: BigQueryMode
    primary_key: tuple[str, ...] = ()
    cursor: str | None = None


@dataclass(frozen=True)
class BigQueryConnection:
    """One BigQuery dataset, read with its own service account and loaded into
    ``raw_<connection name>``. Tables load by their source names."""

    project: str
    dataset: str
    billing_project: str
    location: str
    schedule: Schedule | None
    tables: Mapping[str, BigQueryTable]


@dataclass(frozen=True)
class TikTokAds:
    schedule: Schedule | None


@dataclass(frozen=True)
class GoogleAds:
    schedule: Schedule | None


@dataclass(frozen=True)
class GoogleSheets:
    schedule: Refresh | None


@dataclass(frozen=True)
class MetaAds:
    """``schedule.start`` is the first insights day, read in its own offset."""

    schedule: Schedule | None


@dataclass(frozen=True)
class Sources:
    """Listed sources are enabled. Sources without options hold no value."""

    shopify_orders: ShopifyOrders | None
    shopify_customers: ShopifyCustomers | None
    shopify_products: ShopifyProducts | None
    shopify_inventory: ShopifyInventory | None
    shopify_sessions: ShopifyReport | None
    shopify_landing_pages: ShopifyReport | None
    shopify_discounts: ShopifyDiscounts | None
    klaviyo: Klaviyo | None
    loop_returns: LoopReturns | None
    tiktok_ads: TikTokAds | None
    ga4: Ga4 | None
    google_ads: GoogleAds | None
    meta_ads: MetaAds | None
    # BigQuery connections by name; each is enabled as ``bigquery.<name>``.
    bigquery: Mapping[str, BigQueryConnection]
    google_sheets: GoogleSheets | None
    impact_radius: bool

    @property
    def enabled(self) -> tuple[str, ...]:
        """Names of the enabled sources, sorted."""
        values: dict[str, object] = {
            **{f"bigquery.{name}": True for name in self.bigquery},
            "ga4": self.ga4,
            "google_ads": self.google_ads,
            "google_sheets": self.google_sheets,
            "impact_radius": self.impact_radius,
            "klaviyo": self.klaviyo,
            "loop_returns": self.loop_returns,
            "meta_ads": self.meta_ads,
            "shopify_customers": self.shopify_customers,
            "shopify_discounts": self.shopify_discounts,
            "shopify_inventory": self.shopify_inventory,
            "shopify_landing_pages": self.shopify_landing_pages,
            "shopify_orders": self.shopify_orders,
            "shopify_products": self.shopify_products,
            "shopify_sessions": self.shopify_sessions,
            "tiktok_ads": self.tiktok_ads,
        }
        return tuple(
            sorted(name for name, value in values.items() if value not in (None, False))
        )


@dataclass(frozen=True)
class SlackAlerts:
    """Failed runs post to the Slack webhook whose URL is in the file named by
    ``SLACK_WEBHOOK_PATH``."""

    # Links each message to the run when set.
    dagster_url: str | None


@dataclass(frozen=True)
class Alerts:
    slack: SlackAlerts | None


@dataclass(frozen=True)
class ClientConfig:
    client: str
    reporting_time_zone: str
    warehouse: Warehouse
    sources: Sources
    alerts: Alerts

    def enabled(self, source: str) -> bool:
        return source in self.sources.enabled


SOURCE_NAMES = (
    "bigquery",
    "ga4",
    "google_ads",
    "google_sheets",
    "impact_radius",
    "klaviyo",
    "loop_returns",
    "meta_ads",
    "shopify_customers",
    "shopify_discounts",
    "shopify_inventory",
    "shopify_landing_pages",
    "shopify_orders",
    "shopify_products",
    "shopify_sessions",
    "tiktok_ads",
)


class _Reader:
    """Reads one mapping and remembers its path for error messages."""

    def __init__(self, origin: str, path: str, value: object) -> None:
        self.origin = origin
        self.path = path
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

    def child(self, key: str) -> "_Reader":
        return _Reader(
            self.origin, ".".join(filter(None, (self.path, key))), self.raw(key)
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
            try:
                value = date.fromisoformat(value)
            except ValueError:
                pass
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


def _schedule(source: _Reader, lane: Lane) -> Schedule | None:
    if not source.has("schedule"):
        return None
    reader = source.child("schedule")
    reader.only("start", "refresh")
    return Schedule(reader.instant("start"), reader.cadence("refresh", lane))


def _refresh(source: _Reader, lane: Lane) -> Refresh | None:
    if not source.has("schedule"):
        return None
    reader = source.child("schedule")
    reader.only("refresh")
    return Refresh(reader.cadence("refresh", lane))


def _metafields(reader: _Reader) -> frozenset[tuple[str, str]]:
    value: object = reader.raw("approved_metafields") or []
    if not isinstance(value, list):
        raise reader.error("must be a list", "approved_metafields")
    pairs: set[tuple[str, str]] = set()
    for index, item in enumerate(cast(list[object], value)):
        path = ".".join(filter(None, (reader.path, "approved_metafields")))
        entry = _Reader(reader.origin, f"{path}[{index}]", item)
        entry.only("namespace", "key")
        namespace, key = entry.text("namespace"), entry.text("key")
        if "*" in namespace or "*" in key:
            raise entry.error("must name one exact metafield, without wildcards")
        pairs.add((namespace, key))
    return frozenset(pairs)


def _bigquery_table(reader: _Reader) -> BigQueryTable:
    mode = reader.text("mode")
    if mode not in BIGQUERY_MODES:
        raise reader.error(f"must be one of {', '.join(BIGQUERY_MODES)}", "mode")
    if mode != "change_timestamp":
        reader.only("mode")
        return BigQueryTable(mode)
    reader.only("mode", "primary_key", "cursor")
    value = reader.raw("primary_key")
    if not isinstance(value, list) or not value:
        raise reader.error("must be a nonempty list of column names", "primary_key")
    columns = cast(list[object], value)
    if not all(isinstance(c, str) and _COLUMN.fullmatch(c) for c in columns):
        raise reader.error(f"columns must match {_COLUMN.pattern}", "primary_key")
    return BigQueryTable(
        mode, tuple(cast(list[str], columns)), reader.text("cursor", _COLUMN)
    )


def _bigquery(reader: _Reader) -> dict[str, BigQueryConnection]:
    connections: dict[str, BigQueryConnection] = {}
    for key in reader.values:
        name = cast(str, key)
        if not _NAME.fullmatch(name):
            raise reader.error(f"must match {_NAME.pattern}", name)
        if name in SOURCE_NAMES:
            raise reader.error("must not reuse a source name", name)
        source = reader.child(name)
        source.only(
            "project", "dataset", "billing_project", "location", "schedule", "tables"
        )
        tables = source.child("tables")
        if not tables.values:
            raise source.error("must be a nonempty mapping of table names", "tables")
        parsed: dict[str, BigQueryTable] = {}
        for table_key in tables.values:
            table = cast(str, table_key)
            if not _NAME.fullmatch(table):
                raise tables.error(f"must match {_NAME.pattern}", table)
            parsed[table] = _bigquery_table(tables.child(table))
        for table, spec in parsed.items():
            if spec.mode == "snapshot" and f"{table}_captures" in parsed:
                raise tables.error(
                    f"conflicts with the capture table of {table}", f"{table}_captures"
                )
        connections[name] = BigQueryConnection(
            project=source.text("project", _PROJECT),
            dataset=source.text("dataset", _COLUMN),
            billing_project=source.text("billing_project", _PROJECT),
            location=source.text("location", _LOCATION),
            schedule=_schedule(source, LANES["bigquery"]),
            tables=parsed,
        )
    return connections


def _sources(reader: _Reader) -> Sources:
    reader.only(*SOURCE_NAMES)

    def options(name: str) -> _Reader | None:
        return reader.child(name) if reader.has(name) else None

    orders = None
    if (source := options("shopify_orders")) is not None:
        source.only("schedule", "refresh_workers", "history_start")
        orders = ShopifyOrders(
            _schedule(source, LANES["shopify_orders"]),
            source.integer("refresh_workers", 4, minimum=1),
            source.instant("history_start") if source.has("history_start") else None,
        )
    customers = None
    if (source := options("shopify_customers")) is not None:
        source.only("schedule", "collect_tax_id", "approved_metafields")
        customers = ShopifyCustomers(
            _schedule(source, LANES["shopify_customers"]),
            source.boolean("collect_tax_id", False),
            _metafields(source),
        )
    products = None
    if (source := options("shopify_products")) is not None:
        source.only("schedule")
        products = ShopifyProducts(_schedule(source, LANES["shopify_products"]))
    inventory = None
    if (source := options("shopify_inventory")) is not None:
        source.only("schedule")
        inventory = ShopifyInventory(_schedule(source, LANES["shopify_inventory"]))

    def report(name: str) -> ShopifyReport | None:
        source = options(name)
        if source is None:
            return None
        source.only("schedule", "history_start")
        return ShopifyReport(
            _schedule(source, LANES[name]),
            source.shop_day("history_start") if source.has("history_start") else None,
        )

    discounts = None
    if (source := options("shopify_discounts")) is not None:
        source.only("schedule")
        discounts = ShopifyDiscounts(_schedule(source, LANES["shopify_discounts"]))
    klaviyo = None
    if (source := options("klaviyo")) is not None:
        source.only("schedule")
        klaviyo = Klaviyo(_schedule(source, LANES["klaviyo"]))
    loop = None
    if (source := options("loop_returns")) is not None:
        source.only("shop_id", "history_start", "max_removed_rows")
        loop = LoopReturns(
            source.text("shop_id", _SHOP_ID),
            source.instant("history_start"),
            source.integer("max_removed_rows", 0, minimum=0),
        )
    tiktok = None
    if (source := options("tiktok_ads")) is not None:
        source.only("schedule")
        tiktok = TikTokAds(_schedule(source, LANES["tiktok_ads"]))
    google_ads = None
    if (source := options("google_ads")) is not None:
        source.only("schedule")
        google_ads = GoogleAds(_schedule(source, LANES["google_ads"]))
    meta = None
    if (source := options("meta_ads")) is not None:
        source.only("schedule")
        meta = MetaAds(_schedule(source, LANES["meta_ads"]))
    ga4 = None
    if (source := options("ga4")) is not None:
        source.only("history_start", "schedule")
        ga4 = Ga4(source.day("history_start"), _refresh(source, LANES["ga4"]))
    sheets = None
    if (source := options("google_sheets")) is not None:
        source.only("schedule")
        sheets = GoogleSheets(_refresh(source, LANES["google_sheets"]))
    impact = options("impact_radius")
    if impact is not None:
        impact.only()
    return Sources(
        orders,
        customers,
        products,
        inventory,
        report("shopify_sessions"),
        report("shopify_landing_pages"),
        discounts,
        klaviyo,
        loop,
        tiktok,
        ga4,
        google_ads,
        meta,
        bigquery=_bigquery(reader.child("bigquery")),
        google_sheets=sheets,
        impact_radius=impact is not None,
    )


def _alerts(reader: _Reader) -> Alerts:
    reader.only("slack")
    if not reader.has("slack"):
        return Alerts(None)
    slack = reader.child("slack")
    slack.only("dagster_url")
    return Alerts(SlackAlerts(slack.optional_text("dagster_url", _URL)))


def parse(text: str, origin: str = "client.yaml") -> ClientConfig:
    """Parse configuration text; ``origin`` names it in errors."""
    try:
        document = cast(object, yaml.load(text, Loader=_ConfigLoader))
    except yaml.YAMLError:
        raise ConfigError(f"{origin}: file is not valid YAML") from None
    root = _Reader(origin, "", document)
    root.only(
        "version", "client", "reporting_time_zone", "warehouse", "sources", "alerts"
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
    return ClientConfig(
        client=root.text("client", _SLUG),
        reporting_time_zone=zone,
        warehouse=warehouse,
        sources=_sources(root.child("sources")),
        alerts=_alerts(root.child("alerts")),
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
    "DEFAULT_PATH",
    "FASTEST",
    "LANES",
    "SOURCE_NAMES",
    "WAREHOUSES",
    "Alerts",
    "BIGQUERY_MODES",
    "BigQueryConnection",
    "BigQueryMode",
    "BigQueryTable",
    "Cadence",
    "ClientConfig",
    "ConfigError",
    "Ga4",
    "GoogleAds",
    "GoogleSheets",
    "Klaviyo",
    "Lane",
    "LoopReturns",
    "MetaAds",
    "Refresh",
    "Schedule",
    "ShopifyCustomers",
    "ShopifyDiscounts",
    "ShopifyOrders",
    "ShopifyInventory",
    "ShopifyProducts",
    "ShopifyReport",
    "SlackAlerts",
    "Sources",
    "TikTokAds",
    "Warehouse",
    "config_path",
    "load",
    "parse",
]
