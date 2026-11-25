"""The shape of each source's block in client.yaml, as JSON Schema (ADR 0049).

A tool that turns a source on, such as Dipper, checks the block it writes
against ``BLOCKS`` before it commits client.yaml, so a bad value is refused
with the setting's path instead of stopping every load at the next start. The
schemas describe a subset of what the parser accepts: instants are written
``2024-01-01T00:00:00Z`` or with an offset, days ``2024-01-01``. The parser
stays the final word on what a value means, such as whether a day exists.

``sources.bigquery.<connection>`` is one connection's block and
``pipes.<pipe>`` the listing of one of the client's own pipes (ADR 0050); the
others are keyed ``sources.<source>``. A test keeps every schema's settings equal to the
ones the parser accepts, and runs the parser and the schemas over the same
good and bad blocks.
"""

from analytics_client_config.lanes import LANES, PIPE_LANE, in_lane

type Schema = dict[str, object]

_NAME = r"^[a-z][a-z0-9_]*$"
_COLUMN = r"^[A-Za-z_][A-Za-z0-9_]*$"
_INSTANT = r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(Z|[+-]\d{2}:\d{2})$"
_DAY = r"^\d{4}-\d{2}-\d{2}$"


def _text(pattern: str, description: str) -> Schema:
    return {"type": "string", "pattern": pattern, "description": description}


def _instant(description: str) -> Schema:
    return _text(_INSTANT, f"{description} An instant with a UTC offset.")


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


def _schedule(source: str, *, start: bool) -> Schema:
    lane = LANES[source]
    refresh: Schema = {
        "enum": list(in_lane(lane)),
        "description": "How often the load runs, no faster than the source's lane.",
    }
    if not start:
        return _object({"refresh": refresh}, ("refresh",), empty=False)
    first = _instant("The first instant the schedule runs a load.")
    return _object(
        {"start": first, "refresh": refresh}, ("start", "refresh"), empty=False
    )


def _scheduled(source: str, **more: Schema) -> Schema:
    """A source whose settings are all optional, with a schedule taking a start."""
    return _object({"schedule": _schedule(source, start=True), **more}, empty=True)


def _report(source: str) -> Schema:
    history = _day("The first shop-local day of report history.")
    return _scheduled(source, history_start=history)


_TABLE: Schema = {
    "type": ["object", "null"],
    "additionalProperties": False,
    "properties": {
        "window_column": _text(
            _COLUMN,
            "The DATE, DATETIME or TIMESTAMP column a load's window filters. "
            "Leave the table empty to read it in full and replace it.",
        ),
        "primary_key": {
            "type": "array",
            "minItems": 1,
            "items": {"type": "string", "pattern": _COLUMN},
            "description": "The columns that name a row; windowed rows merge on them.",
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
    },
    "not": {"type": "object", "required": ["window_column", "keep_history"]},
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
        "schedule": _schedule("bigquery", start=False),
        "tables": {
            "type": "object",
            "minProperties": 1,
            "propertyNames": {"pattern": _NAME},
            "additionalProperties": _TABLE,
            "description": "Each table or view to load, by its source name.",
        },
    },
    ("project", "dataset", "billing_project", "location", "history_start", "tables"),
    empty=False,
)

_SHEET: Schema = {
    "type": "object",
    "additionalProperties": False,
    "required": ["table", "spreadsheet_id", "sheet_id", "columns"],
    "properties": {
        "table": _text(_NAME, "Loads <table>_rows and <table>_captures."),
        "spreadsheet_id": _text(
            r"^[A-Za-z0-9_-]+$", "The ID in the spreadsheet's URL."
        ),
        "sheet_id": {
            "type": "integer",
            "minimum": 0,
            "description": "The tab's numeric ID, gid= in its URL, 0 for the first.",
        },
        "columns": {
            "type": "object",
            "minProperties": 1,
            "propertyNames": {"minLength": 1},
            "additionalProperties": {"type": "string", "pattern": _NAME},
            "description": "Each exact source header, and the column it loads as.",
        },
        "text_columns": {
            "type": "array",
            "items": {"type": "string", "pattern": _NAME},
            "description": "Loaded columns that must hold text, never a number.",
        },
    },
}

_GOOGLE_SHEETS = _object(
    {
        "sheets": {
            "type": "array",
            "minItems": 1,
            "items": _SHEET,
            "description": "The tabs to capture, each into its own table.",
        },
        "schedule": _schedule("google_sheets", start=False),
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
        "schedule": _schedule("loop_returns", start=False),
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
        "schedule": _object(
            {
                "refresh": {
                    "enum": list(in_lane(PIPE_LANE)),
                    "description": "How often the pipe loads, hourly at the fastest.",
                }
            },
            ("refresh",),
            empty=False,
        )
    },
    empty=True,
)

# Each source's block, and a pipe's, keyed by its path in client.yaml.
BLOCKS: dict[str, Schema] = {
    "pipes.<pipe>": _PIPE,
    "sources.bigquery.<connection>": _BIGQUERY,
    "sources.ga4": _object(
        {
            "history_start": _day("The first day of reports, in the property's zone."),
            "schedule": _schedule("ga4", start=False),
        },
        ("history_start",),
        empty=False,
    ),
    "sources.google_ads": _scheduled("google_ads"),
    "sources.google_sheets": _GOOGLE_SHEETS,
    "sources.impact_radius": _object(
        {
            "history_start": _day(
                "The first day of actions, in the reporting time zone."
            ),
            "schedule": _schedule("impact_radius", start=False),
        },
        ("history_start",),
        empty=False,
    ),
    "sources.klaviyo": _scheduled("klaviyo"),
    "sources.loop_returns": _LOOP_RETURNS,
    "sources.meta_ads": _object(
        {
            "history_start": _day(
                "The first day of insights, in the ad account's time zone."
            ),
            "schedule": _schedule("meta_ads", start=False),
        },
        ("history_start",),
        empty=False,
    ),
    "sources.roster": _object(
        {
            "history_start": _day(
                "The first day of attributions, rewards and clicks, in the "
                "reporting time zone."
            ),
            "schedule": _schedule("roster", start=False),
        },
        ("history_start",),
        empty=False,
    ),
    "sources.shopify_costs": _report("shopify_costs"),
    "sources.shopify_gift_cards": _report("shopify_gift_cards"),
    "sources.shopify_store_credit_summaries": _report("shopify_store_credit_summaries"),
    "sources.shopify_store_credit_transactions": _report(
        "shopify_store_credit_transactions"
    ),
    "sources.shopify_subscriptions": _report("shopify_subscriptions"),
    "sources.shopify_customers": _scheduled(
        "shopify_customers",
        collect_tax_id={"type": "boolean", "description": "Load tax IDs."},
        approved_metafields={
            "type": "array",
            "items": _METAFIELD,
            "description": "Exact metafields to load.",
        },
    ),
    "sources.shopify_discounts": _scheduled("shopify_discounts"),
    "sources.shopify_inventory_history": _report("shopify_inventory_history"),
    "sources.shopify_inventory": _scheduled("shopify_inventory"),
    "sources.shopify_landing_pages": _report("shopify_landing_pages"),
    "sources.shopify_orders": _scheduled(
        "shopify_orders",
        refresh_workers={
            "type": "integer",
            "minimum": 1,
            "description": "Defaults to 4.",
        },
        history_start=_instant("Weekly history loads start from this instant's week."),
        lookback={"enum": ["reread", "compare"], "description": "Defaults to reread."},
    ),
    "sources.shopify_products": _scheduled("shopify_products"),
    "sources.shopify_sessions": _report("shopify_sessions"),
    "sources.tiktok_ads": _scheduled("tiktok_ads"),
}
