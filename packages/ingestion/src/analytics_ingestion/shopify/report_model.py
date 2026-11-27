"""Source-shaped ShopifyQL reports: sessions, landing pages, sale costs and
inventory history.

Session and landing-page rows are current snapshots, not individual visits or
revision history. Counts include bots; source bot classification is nullable
for historical unknowns. Cost rows hold the cost of goods Shopify recorded for
one sale when it sold. Inventory history rows hold Shopify's own daily
snapshot of an item's stock at a location. Each load replaces the shop/days
it read, including empty ones.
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
}
DAY = Column(
    "day", "date", False, description="Calendar date in the shop's Shopify time zone."
)
# A shop-local day is not a UTC day, so each row carries its bounds as UTC
# instants.
DAY_COLUMNS = [
    DAY,
    Column(
        "shop_time_zone",
        "text",
        False,
        description="Shopify IANA time zone of the shop, which defines day.",
    ),
    Column(
        "day_start",
        "timestamp",
        False,
        description="UTC instant of the shop-local midnight that starts day.",
    ),
    Column(
        "day_end",
        "timestamp",
        False,
        description="UTC instant of the shop-local midnight that ends day.",
    ),
    Column(
        "is_day_closed",
        "bool",
        False,
        description=(
            "Whether day had ended when it was read; an open day's figures are "
            "partial. Shopify can still revise a closed day."
        ),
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
    *DAY_COLUMNS,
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
]
LANDING_COLUMNS = [
    SHOP_ID,
    *DAY_COLUMNS,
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
]
COST_COLUMNS = [
    SHOP_ID,
    *DAY_COLUMNS,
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
]
INVENTORY_HISTORY_COLUMNS = [
    SHOP_ID,
    *DAY_COLUMNS,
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
]
# Each report's one table, in its own dataset.
TABLES: Tables = {
    "costs": COST_COLUMNS,
    "inventory_history": INVENTORY_HISTORY_COLUMNS,
    "sessions": SESSION_COLUMNS,
    "landing_pages": LANDING_COLUMNS,
}
