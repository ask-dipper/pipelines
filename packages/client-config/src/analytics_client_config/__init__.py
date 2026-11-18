"""The client configuration file: one per client, checked in, no secrets.

ADR 0030 gives each client a repository with one ``client.yaml``. Every toolkit
service reads it from ``ANALYTICS_CLIENT_CONFIG`` (default
``/etc/analytics/client.yaml``) and stops at startup if it does not parse.
Secrets never belong here; they stay in the environment file (ADR 0032).

``parse`` and ``load`` return a typed ``ClientConfig`` or raise ``ConfigError``
naming the file and the field. Unknown keys are errors, so a misspelled setting
never falls back to a default silently.
"""

import contextlib
import re
from collections.abc import Callable, Mapping
from dataclasses import dataclass, fields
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
# How a Shopify orders lookback reads its window.
Lookback = Literal["reread", "compare"]
LOOKBACKS: tuple[Lookback, ...] = ("reread", "compare")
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
    # A refresh rereads yesterday and today, a page or two of sales a day.
    "shopify_costs": "hourly",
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
    week; None registers none. ``lookback`` says how a lookback reads its
    window: ``reread`` reads every order changed in it, ``compare`` lists
    their change times first and reads only the orders raw lacks or holds at
    an older one."""

    schedule: Schedule | None
    refresh_workers: int
    history_start: datetime | None
    lookback: Lookback = "reread"


@dataclass(frozen=True)
class ShopifyCustomers:
    schedule: Schedule | None
    collect_tax_id: bool
    # Exact (namespace, key) pairs; empty collects no metafield values.
    approved_metafields: frozenset[tuple[str, str]]


@dataclass(frozen=True)
class Scheduled:
    """Options of a source whose only setting is its ``schedule``."""

    schedule: Schedule | None


@dataclass(frozen=True)
class ShopifyReport:
    """Daily report history uses shop-local date labels, not instants."""

    schedule: Schedule | None
    history_start: date | None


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


def captures_table(table: str) -> str:
    """The evidence table a ``snapshot`` capture of ``table`` appends to."""
    return f"{table}_captures"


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
class GoogleSheets:
    schedule: Refresh | None


@dataclass(frozen=True)
class Sources:
    """Listed sources are enabled. Sources without options hold no value."""

    shopify_orders: ShopifyOrders | None
    shopify_customers: ShopifyCustomers | None
    shopify_products: Scheduled | None
    shopify_inventory: Scheduled | None
    shopify_sessions: ShopifyReport | None
    shopify_landing_pages: ShopifyReport | None
    shopify_costs: ShopifyReport | None
    shopify_discounts: Scheduled | None
    klaviyo: Scheduled | None
    loop_returns: LoopReturns | None
    tiktok_ads: Scheduled | None
    ga4: Ga4 | None
    google_ads: Scheduled | None
    # ``schedule.start`` is the first insights day, in the ad account's zone.
    meta_ads: Scheduled | None
    # BigQuery connections by name; each is enabled as ``bigquery.<name>``.
    bigquery: Mapping[str, BigQueryConnection]
    google_sheets: GoogleSheets | None
    impact_radius: bool

    @property
    def enabled(self) -> tuple[str, ...]:
        """Names of the enabled sources, sorted."""
        names = [f"bigquery.{name}" for name in self.bigquery]
        for name in SOURCE_NAMES:
            value = cast(object, getattr(self, name))
            if name != "bigquery" and value not in (None, False):
                names.append(name)
        return tuple(sorted(names))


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


# The sources client.yaml may list, sorted.
SOURCE_NAMES = tuple(sorted(field.name for field in fields(Sources)))


class _Reader:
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

    def child(self, key: str) -> "_Reader":
        return _Reader(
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


def _lookback(reader: _Reader) -> Lookback:
    value = reader.raw("lookback") if reader.has("lookback") else "reread"
    for lookback in LOOKBACKS:
        if value == lookback:
            return lookback
    raise reader.error(f"must be one of {', '.join(LOOKBACKS)}", "lookback")


def _metafields(reader: _Reader) -> frozenset[tuple[str, str]]:
    value: object = reader.raw("approved_metafields") or []
    if not isinstance(value, list):
        raise reader.error("must be a list", "approved_metafields")
    pairs: set[tuple[str, str]] = set()
    for index, item in enumerate(cast(list[object], value)):
        path = ".".join(filter(None, (reader.path, "approved_metafields")))
        entry = _Reader(reader.origin, f"{path}[{index}]", item, reader.accepted)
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
            if spec.mode == "snapshot" and captures_table(table) in parsed:
                raise tables.error(
                    f"conflicts with the capture table of {table}",
                    captures_table(table),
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


def _shopify_orders(source: _Reader) -> ShopifyOrders:
    source.only("schedule", "refresh_workers", "history_start", "lookback")
    return ShopifyOrders(
        _schedule(source, LANES["shopify_orders"]),
        source.integer("refresh_workers", 4, minimum=1),
        source.instant("history_start") if source.has("history_start") else None,
        _lookback(source),
    )


def _shopify_customers(source: _Reader) -> ShopifyCustomers:
    source.only("schedule", "collect_tax_id", "approved_metafields")
    return ShopifyCustomers(
        _schedule(source, LANES["shopify_customers"]),
        source.boolean("collect_tax_id", False),
        _metafields(source),
    )


def _loop_returns(source: _Reader) -> LoopReturns:
    source.only("shop_id", "history_start", "max_removed_rows")
    return LoopReturns(
        source.text("shop_id", _SHOP_ID),
        source.instant("history_start"),
        source.integer("max_removed_rows", 0, minimum=0),
    )


def _ga4(source: _Reader) -> Ga4:
    source.only("history_start", "schedule")
    return Ga4(source.day("history_start"), _refresh(source, LANES["ga4"]))


def _google_sheets(source: _Reader) -> GoogleSheets:
    source.only("schedule")
    return GoogleSheets(_refresh(source, LANES["google_sheets"]))


def _scheduled(source: _Reader, lane: Lane) -> Scheduled:
    source.only("schedule")
    return Scheduled(_schedule(source, lane))


def _report(source: _Reader, lane: Lane) -> ShopifyReport:
    source.only("schedule", "history_start")
    return ShopifyReport(
        _schedule(source, lane),
        source.shop_day("history_start") if source.has("history_start") else None,
    )


def _sources(reader: _Reader) -> Sources:
    reader.only(*SOURCE_NAMES)

    def parsed[T](name: str, parse: Callable[[_Reader], T]) -> T | None:
        return parse(reader.child(name)) if reader.has(name) else None

    def scheduled(name: str) -> Scheduled | None:
        return parsed(name, lambda source: _scheduled(source, LANES[name]))

    def report(name: str) -> ShopifyReport | None:
        return parsed(name, lambda source: _report(source, LANES[name]))

    def listed(name: str) -> bool:
        """A source without options; listing it enables it."""
        if reader.has(name):
            reader.child(name).only()
        return reader.has(name)

    # Parsed ahead of the call, which fixes the order errors and settings appear in.
    orders = parsed("shopify_orders", _shopify_orders)
    customers = parsed("shopify_customers", _shopify_customers)
    loop = parsed("loop_returns", _loop_returns)
    ga4 = parsed("ga4", _ga4)
    sheets = parsed("google_sheets", _google_sheets)
    return Sources(
        shopify_orders=orders,
        shopify_customers=customers,
        shopify_products=scheduled("shopify_products"),
        shopify_inventory=scheduled("shopify_inventory"),
        shopify_sessions=report("shopify_sessions"),
        shopify_landing_pages=report("shopify_landing_pages"),
        shopify_costs=report("shopify_costs"),
        shopify_discounts=scheduled("shopify_discounts"),
        klaviyo=scheduled("klaviyo"),
        loop_returns=loop,
        tiktok_ads=scheduled("tiktok_ads"),
        ga4=ga4,
        google_ads=scheduled("google_ads"),
        meta_ads=scheduled("meta_ads"),
        bigquery=_bigquery(reader.child("bigquery")),
        google_sheets=sheets,
        impact_radius=listed("impact_radius"),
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
    root = _Reader(origin, "", document, accepted)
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
    "GoogleSheets",
    "Lane",
    "Lookback",
    "LoopReturns",
    "Refresh",
    "Schedule",
    "Scheduled",
    "ShopifyCustomers",
    "ShopifyOrders",
    "ShopifyReport",
    "SlackAlerts",
    "Sources",
    "Warehouse",
    "accepted_settings",
    "captures_table",
    "config_path",
    "load",
    "parse",
]
