"""The shape of each source's block in client.yaml, as JSON Schema (ADR 0049).

A tool that turns a source on, such as Dipper, checks the block it writes
against ``BLOCKS`` before it commits client.yaml, so a bad value is refused
with the setting's path instead of stopping every load at the next start. The
schemas describe a subset of what the parser accepts: instants are written
``2024-01-01T00:00:00Z`` or with an offset, days ``2024-01-01``. The parser
stays the final word on what a value means, such as whether a day exists.

``sources.<source>.<connection>`` is one named connection's block (ADR
0067), for BigQuery, Snowflake, VeraCore and Google Sheets, and
``pipes.<pipe>`` the listing of one of the client's own pipes (ADR 0050); the
others are keyed ``sources.<source>``. A test keeps every schema's settings equal to the
ones the parser accepts, and runs the parser and the schemas over the same
good and bad blocks.
"""

from analytics_client_config.lanes import LANES, PIPE_LANE, Cadence, in_lane
from analytics_client_config.schedules import AT, TIMED

type Schema = dict[str, object]

HISTORY_TRIM_SOURCES = frozenset(
    {
        "shopify_orders",
        "shopify_inventory_history",
        "shopify_sessions",
        "shopify_landing_pages",
    }
)

_NAME = r"^[a-z][a-z0-9_]*$"
_COLUMN = r"^[A-Za-z_][A-Za-z0-9_]*$"
_DAY = r"^\d{4}-\d{2}-\d{2}$"
_SNOWFLAKE_NAME = r"^[A-Za-z_][A-Za-z0-9_$]*$"


def _text(pattern: str, description: str) -> Schema:
    return {"type": "string", "pattern": pattern, "description": description}


def _day(description: str) -> Schema:
    return _text(_DAY, f"{description} A date, YYYY-MM-DD.")


def _object(
    properties: dict[str, Schema], required: tuple[str, ...] = (), *, empty: bool
) -> Schema:
    """A mapping of exactly these settings. ``empty`` also allows no value at
    all, as ``roster:`` lists a source with nothing set."""
    schema: Schema = {
        "type": ["object", "null"] if empty else "object",
        "additionalProperties": False,
        "properties": properties,
    }
    if required:
        schema["required"] = list(required)
    return schema


def _timed(cadences: tuple[Cadence, ...], description: str) -> Schema:
    """A ``schedule`` block: ``refresh`` among ``cadences`` and, when it is
    daily or weekly, an optional time of day ``at`` (ADR 0063)."""
    refresh: Schema = {"enum": list(cadences), "description": description}
    at = _text(
        f"^{AT.pattern}$",
        "The time of day a daily or weekly run starts, in the reporting time "
        'zone, on the 24-hour clock, such as "00:00". Unset, the toolkit picks it.',
    )
    schema = _object({"refresh": refresh, "at": at}, ("refresh",), empty=False)
    untimed = [cadence for cadence in cadences if cadence not in TIMED]
    if untimed:
        schema["if"] = {"properties": {"refresh": {"enum": untimed}}}
        schema["then"] = {"not": {"required": ["at"]}}
    return schema


def _schedule(source: str) -> Schema:
    return _timed(
        in_lane(LANES[source]),
        "How often the load runs, no faster than the source's lane.",
    )


def _refreshed(source: str) -> Schema:
    """A source of snapshot tables: an optional schedule without a start."""
    return _object({"schedule": _schedule(source)}, empty=True)


def _windowed(source: str, first_day: str, **more: Schema) -> Schema:
    """A source set by its first day and a schedule without a start."""
    if source in HISTORY_TRIM_SOURCES:
        more["retain_from"] = _day(
            "The earliest date retained by a confirmed history trim, in the "
            "reporting time zone. The history start cannot be earlier than this date."
        )
    return _object(
        {
            "history_start": _day(first_day),
            "schedule": _schedule(source),
            **more,
        },
        ("history_start",),
        empty=False,
    )


def _report(source: str) -> Schema:
    return _windowed(
        source, "The first day of report history, in the reporting time zone."
    )


_TABLE: Schema = {
    "type": ["object", "null"],
    "additionalProperties": False,
    "properties": {
        "window_column": _text(
            _COLUMN,
            "The date or timestamp column a load's window filters. "
            "Leave the table empty to read it in full and replace it.",
        ),
        "primary_key": {
            "type": "array",
            "minItems": 1,
            "items": {"type": "string", "pattern": _COLUMN},
            "description": "The columns that name a row; windowed rows merge on them.",
        },
        "prune_deletes": {
            "type": "boolean",
            "description": "Read every key of a windowed table to remove rows "
            "deleted at the source (default true). Turn it off for a table too "
            "large to list in full; deleted rows then stay in raw.",
        },
        "keep_history": {
            "type": "boolean",
            "description": "Keep every read of a snapshot, each stamped with "
            "_snapshot_at, instead of replacing the last.",
        },
    },
    "dependentRequired": {
        "window_column": ["primary_key"],
        "primary_key": ["window_column"],
        "prune_deletes": ["window_column"],
    },
    "not": {"type": "object", "required": ["window_column", "keep_history"]},
}

_TABLES: Schema = {
    "type": "object",
    "minProperties": 1,
    "propertyNames": {"pattern": _NAME},
    "additionalProperties": _TABLE,
    "description": "Each table or view to load, by its source name.",
}

_BIGQUERY = _object(
    {
        "project": _text(
            r"^[A-Za-z0-9][A-Za-z0-9_-]*$", "The project that holds the dataset."
        ),
        "dataset": _text(_COLUMN, "The dataset to read tables from."),
        "billing_project": _text(
            r"^[A-Za-z0-9][A-Za-z0-9_-]*$", "The project queries are billed to."
        ),
        "location": _text(r"^[A-Za-z0-9-]+$", "The dataset's location, such as US."),
        "history_start": _day(
            "The first day windowed tables load, in the reporting time zone."
        ),
        "schedule": _schedule("bigquery"),
        "tables": _TABLES,
    },
    ("project", "dataset", "billing_project", "location", "history_start", "tables"),
    empty=False,
)

_SNOWFLAKE = _object(
    {
        "database": _text(
            _SNOWFLAKE_NAME,
            "The database to read, or the database a data share is mounted as.",
        ),
        "schema": _text(_SNOWFLAKE_NAME, "The schema to read tables from."),
        "warehouse": _text(_SNOWFLAKE_NAME, "The warehouse that runs the reads."),
        "history_start": _day(
            "The first day windowed tables load, in the reporting time zone."
        ),
        "schedule": _schedule("snowflake"),
        "tables": _TABLES,
    },
    ("database", "schema", "warehouse", "history_start", "tables"),
    empty=False,
)

_SHEET: Schema = {
    "type": "object",
    "additionalProperties": False,
    "required": ["table", "spreadsheet_id", "tab_id"],
    "properties": {
        "table": _text(_NAME, "The raw table the tab loads into."),
        "spreadsheet_id": _text(
            r"^[A-Za-z0-9_-]+$", "The ID in the spreadsheet's URL."
        ),
        "tab_id": {
            "type": "integer",
            "minimum": 0,
            "description": "The tab's ID, the number after gid= in its URL. "
            "A rename leaves it as it was.",
        },
        "daily_snapshots": {
            "type": "boolean",
            "description": "Keep one copy of the tab per day, each stamped "
            "with _snapshot_date, instead of replacing the last read. Set it "
            "before the tab's first load, and leave it as it is after.",
        },
    },
}

_GOOGLE_SHEETS = _object(
    {
        "sheets": {
            "type": "array",
            "minItems": 1,
            "items": _SHEET,
            "description": "The tabs to load, each into its own table.",
        },
        "schedule": _schedule("google_sheets"),
    },
    ("sheets",),
    empty=False,
)

_LOOP_RETURNS = _object(
    {
        "shop_id": _text(
            r"^gid://shopify/Shop/[0-9]+$",
            "The Shopify store the returns belong to, such as gid://shopify/Shop/123.",
        ),
        "history_start": _day(
            "The first day of return history, in the reporting time zone."
        ),
        "schedule": _schedule("loop_returns"),
    },
    ("shop_id", "history_start"),
    empty=False,
)

_METAFIELD: Schema = {
    "type": "object",
    "additionalProperties": False,
    "required": ["namespace", "key"],
    "properties": {
        "namespace": _text(r"^[^*]+$", "The metafield's exact namespace."),
        "key": _text(r"^[^*]+$", "The metafield's exact key."),
    },
}

_PIPE = _object(
    {
        "schedule": _timed(
            in_lane(PIPE_LANE), "How often the pipe loads, hourly at the fastest."
        )
    },
    empty=True,
)

# Each source's block, and a pipe's, keyed by its path in client.yaml.
BLOCKS: dict[str, Schema] = {
    "pipes.<pipe>": _PIPE,
    "sources.bigquery.<connection>": _BIGQUERY,
    "sources.snowflake.<connection>": _SNOWFLAKE,
    "sources.ga4": _windowed(
        "ga4", "The first day of reports, in the reporting time zone."
    ),
    "sources.google_ads": _windowed(
        "google_ads", "The first day of reports, in the reporting time zone."
    ),
    "sources.google_search_console": _windowed(
        "google_search_console",
        "The first day of performance data, a Pacific day. Search Console "
        "keeps 16 months.",
    ),
    "sources.fairing": _windowed(
        "fairing", "The first day of survey responses, in the reporting time zone."
    ),
    "sources.google_sheets.<connection>": _GOOGLE_SHEETS,
    "sources.impact_radius": _windowed(
        "impact_radius", "The first day of actions, in the reporting time zone."
    ),
    "sources.klaviyo": _windowed(
        "klaviyo",
        "The first day of events, profiles and flow figures, in the reporting "
        "time zone.",
    ),
    "sources.loop_returns": _LOOP_RETURNS,
    "sources.meta_ads": _windowed(
        "meta_ads", "The first day of insights, in the ad account's time zone."
    ),
    "sources.northbeam": _windowed(
        "northbeam",
        "The first day of attributed ad performance, in the Northbeam "
        "account's time zone.",
    ),
    "sources.okendo": _refreshed("okendo"),
    "sources.postscript": _windowed(
        "postscript",
        "The first day of SMS subscriber changes, in the reporting time zone.",
    ),
    "sources.rivo": _windowed(
        "rivo",
        "The first day of loyalty points, redemptions, referrals and widget "
        "events, in the reporting time zone.",
    ),
    "sources.gorgias": _windowed(
        "gorgias",
        "The first day of tickets, messages, customers, events and surveys, "
        "in the reporting time zone.",
    ),
    "sources.roster": _windowed(
        "roster",
        "The first day of attributions, rewards and clicks, in the reporting "
        "time zone.",
    ),
    "sources.veracore.<connection>": _windowed(
        "veracore",
        "The first day of warehouse orders, packages and cancellations, in the "
        "reporting time zone.",
    ),
    "sources.shopify_costs": _report("shopify_costs"),
    "sources.shopify_gift_cards": _report("shopify_gift_cards"),
    "sources.shopify_store_credit_summaries": _report("shopify_store_credit_summaries"),
    "sources.shopify_store_credit_transactions": _report(
        "shopify_store_credit_transactions"
    ),
    "sources.shopify_subscriptions": _report("shopify_subscriptions"),
    "sources.shopify_customers": _windowed(
        "shopify_customers",
        "The first day of customer updates, in the reporting time zone.",
        collect_tax_id={"type": "boolean", "description": "Load tax IDs."},
        approved_metafields={
            "type": "array",
            "items": _METAFIELD,
            "description": "Exact metafields to load.",
        },
    ),
    "sources.shopify_discounts": _windowed(
        "shopify_discounts",
        "The first day of discount updates, in the reporting time zone.",
    ),
    "sources.shopify_inventory_history": _report("shopify_inventory_history"),
    "sources.shopify_inventory": _refreshed("shopify_inventory"),
    "sources.shopify_landing_pages": _report("shopify_landing_pages"),
    "sources.shopify_orders": _windowed(
        "shopify_orders",
        "The first day of order updates, in the reporting time zone.",
    ),
    "sources.shopify_products": _refreshed("shopify_products"),
    "sources.shopify_sessions": _report("shopify_sessions"),
    "sources.tiktok_ads": _windowed(
        "tiktok_ads", "The first day of reports, in the reporting time zone."
    ),
}
