"""Source-shaped ShopifyQL reports and the last successful read of each day.

Session and landing-page rows are current snapshots, not individual visits or
revision history. Counts include bots; source bot classification is nullable
for historical unknowns. Cost rows hold the cost of goods Shopify recorded for
one sale when it sold. Inventory history rows hold Shopify's own daily
snapshot of an item's stock at a location. Each complete read replaces its
shop/day, including an empty result.
"""

from analytics_ingestion.shopify.columns import SHOP_ID, Tables
from analytics_ingestion.shopify.pipeline import Column

DATASET_DESCRIPTION = (
    "Shopify online-store report snapshots, grouped in the shop's calendar."
)
TABLE_DESCRIPTIONS = {
    "sessions": (
        "Session and funnel counts by shop, UTC hour, device, country, "
        "traffic, channel and bot classification."
    ),
    "landing_pages": (
        "Session, bounce, page-view and funnel counts by shop-local day, "
        "entry-page type, privacy-safe path and bot classification."
    ),
    "costs": (
        "Cost of goods Shopify recorded for each product sale when it sold, "
        "by shop, shop-local day and sale. A sale without a recorded cost has "
        "no row."
    ),
    "inventory_history": (
        "Units of each tracked inventory item at each location at the start "
        "and end of a shop-local day, from Shopify's own daily snapshots."
    ),
    "inventory_history_report_days": (
        "Last successful inventory history read per shop/day, including "
        "empty days; closed days can still be revised by Shopify."
    ),
    "costs_report_days": (
        "Last successful costs read per shop/day, including empty days; a "
        "refund adds a sale to the day it happens, not to the original day."
    ),
    "sessions_report_days": (
        "Last successful sessions read per shop/day, including empty days; "
        "closed days can still be revised by Shopify."
    ),
    "landing_pages_report_days": (
        "Last successful landing-page read per shop/day, including empty days; "
        "closed days can still be revised by Shopify."
    ),
}
DAY = Column(
    "day", "date", False, description="Calendar date in the shop's Shopify time zone."
)
METADATA = [
    Column(
        "_run_id", "text", False, description="Dagster run that last replaced this day."
    ),
    Column(
        "_observed_at",
        "timestamp",
        False,
        description=(
            "UTC instant the complete day finished extraction; not an event time."
        ),
    ),
    Column(
        "_api_version",
        "text",
        False,
        description="Pinned Shopify Admin API version used for this observation.",
    ),
    Column(
        "_extraction_revision",
        "bigint",
        False,
        description="Version of the query and parsing contract; currently 1.",
    ),
]
BOT = Column(
    "is_bot",
    "bool",
    description=(
        "Shopify bot classification: true for bot, false for human, null "
        "for unknown historical classification."
    ),
)
SESSIONS = Column(
    "sessions",
    "bigint",
    False,
    description=(
        "Number of online-store sessions, including bots according to "
        "is_bot; not distinct visitors."
    ),
)
CARTS = Column(
    "sessions_with_cart_additions",
    "bigint",
    False,
    description=(
        "Number of sessions with an addition to cart, not the number of items added."
    ),
)
CHECKOUTS = Column(
    "sessions_that_completed_checkout",
    "bigint",
    False,
    description="Number of sessions completing checkout, not the number of orders.",
)
SESSION_COLUMNS = [
    SHOP_ID,
    DAY,
    Column(
        "hour",
        "timestamp",
        False,
        description=(
            "UTC start of the hour Shopify reports, retaining repeated local "
            "hours at daylight-saving changes."
        ),
    ),
    Column(
        "device_type",
        "text",
        description="Shopify's device category for the session group.",
    ),
    Column(
        "country_code",
        "text",
        description="Shopify's session country code; no finer location is collected.",
    ),
    Column(
        "traffic_type",
        "text",
        description="Shopify traffic classification, such as direct, organic or paid.",
    ),
    Column(
        "marketing_channel",
        "text",
        description="Marketing channel Shopify attributes to the session group.",
    ),
    BOT,
    SESSIONS,
    CARTS,
    Column(
        "sessions_that_reached_checkout",
        "bigint",
        False,
        description=(
            "Number of sessions reaching checkout, whether or not they complete it."
        ),
    ),
    CHECKOUTS,
    *METADATA,
]
LANDING_COLUMNS = [
    SHOP_ID,
    DAY,
    Column(
        "landing_page_type",
        "text",
        description="Shopify's category of the page where a session starts.",
    ),
    Column(
        "landing_page_path",
        "text",
        description=(
            "Case-preserved public entry path without query or fragment; "
            "disallowed or missing paths become null and their counts are "
            "combined."
        ),
    ),
    BOT,
    SESSIONS,
    Column(
        "bounces",
        "bigint",
        False,
        description="Shopify's bounce count for sessions starting on this page.",
    ),
    Column(
        "pageviews",
        "bigint",
        False,
        description=(
            "All page views during sessions starting on this page, not just "
            "views of the entry page."
        ),
    ),
    CARTS,
    CHECKOUTS,
    *METADATA,
]
COST_COLUMNS = [
    SHOP_ID,
    DAY,
    Column(
        "sale_id",
        "text",
        False,
        description=(
            "Shopify sale identity: the sale_id of a row in the orders "
            "source's orders__agreements__sales."
        ),
    ),
    Column(
        "cost",
        "decimal",
        False,
        description=(
            "Cost of goods Shopify recorded for the sale when it happened, in "
            "currency_code. Zero is a recorded cost of zero; a sale with no "
            "recorded cost has no row."
        ),
    ),
    Column(
        "currency_code",
        "text",
        False,
        description="The shop's currency when the day was read, which cost is in.",
    ),
    *METADATA,
]
INVENTORY_HISTORY_COLUMNS = [
    SHOP_ID,
    DAY,
    Column(
        "inventory_item_id",
        "text",
        False,
        description=(
            "Shopify global ID of the inventory item: inventory_item_id in the "
            "inventory source's inventory_items."
        ),
    ),
    Column(
        "location_id",
        "text",
        False,
        description=(
            "Shopify global ID of the location: location_id in the inventory "
            "source's locations."
        ),
    ),
    Column(
        "starting_units",
        "bigint",
        description=(
            "Units of the item at the location at the start of the day; can be "
            "negative. Null when Shopify returned none."
        ),
    ),
    Column(
        "ending_units",
        "bigint",
        description=(
            "Units of the item at the location at the end of the day, or when "
            "the day was read if it had not ended; can be negative. Null when "
            "Shopify returned none."
        ),
    ),
    *METADATA,
]
EVIDENCE_COLUMNS = [
    SHOP_ID,
    DAY,
    Column(
        "run_id",
        "text",
        False,
        description="Dagster run that last completed this day's data load.",
    ),
    Column(
        "shop_time_zone",
        "text",
        False,
        description="Shopify IANA time zone used to interpret this day's bounds.",
    ),
    Column(
        "window_start",
        "timestamp",
        False,
        description="UTC instant of the shop-local midnight starting this day.",
    ),
    Column(
        "window_end",
        "timestamp",
        False,
        description=(
            "Requested day's end, capped at the run cutoff; not a source "
            "freshness guarantee."
        ),
    ),
    Column(
        "observed_at",
        "timestamp",
        False,
        description="UTC instant this day's extraction finished.",
    ),
    Column(
        "is_closed",
        "bool",
        False,
        description=(
            "Whether the requested day ended before the run cutoff; Shopify can "
            "still revise a closed day."
        ),
    ),
    Column(
        "rows_loaded",
        "bigint",
        False,
        description=(
            "Number of rows loaded for this day, after privacy normalization; "
            "zero is a successful empty result."
        ),
    ),
    Column(
        "api_version",
        "text",
        False,
        description="Pinned Shopify Admin API version used for this read.",
    ),
    Column(
        "extraction_revision",
        "bigint",
        False,
        description="Version of the query and parsing contract used for this read.",
    ),
]

# Every report dataset: each report writes its rows and its day evidence.
TABLES: Tables = {
    "costs": COST_COLUMNS,
    "costs_report_days": EVIDENCE_COLUMNS,
    "inventory_history": INVENTORY_HISTORY_COLUMNS,
    "inventory_history_report_days": EVIDENCE_COLUMNS,
    "sessions": SESSION_COLUMNS,
    "landing_pages": LANDING_COLUMNS,
    "sessions_report_days": EVIDENCE_COLUMNS,
    "landing_pages_report_days": EVIDENCE_COLUMNS,
}
