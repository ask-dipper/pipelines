"""How often each source's scheduled load can run (ADR 0040).

A client names a cadence in ``schedule.refresh``. Each source has a lane, the
fastest cadence its load can run at for most brands; a client may name that
cadence or any slower one.
"""

from collections.abc import Mapping
from typing import Literal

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
Lane = Literal["sub_hourly", "quarter_hourly", "hourly", "daily", "weekly"]
FASTEST: Mapping[Lane, Cadence] = {
    "sub_hourly": "every_5_minutes",
    "quarter_hourly": "every_15_minutes",
    "hourly": "hourly",
    "daily": "daily",
    "weekly": "weekly",
}
# Estimates from each load's cost and its source's limits, not measurements
# across brands. Sources that are not listed here have no schedule.
LANES: Mapping[str, Lane] = {
    # One query job per table, billed by bytes read; snapshots keep every read.
    "bigquery": "daily",
    # One query per table on the connection's warehouse, which bills while it
    # runs; vendor shares such as Heap's update a few times a day at most.
    "snowflake": "daily",
    # Reports are per day and each run rereads the last 14 days.
    "ga4": "daily",
    # Ad platforms report per day and restate recent days.
    "google_ads": "daily",
    "meta_ads": "daily",
    "tiktok_ads": "daily",
    # Google publishes performance data once a day, two to three days late,
    # and each run rereads the last four days.
    "google_search_console": "daily",
    # A capture is a few bounded reads of the configured tabs.
    "google_sheets": "sub_hourly",
    # A refresh rereads yesterday's and today's events, hundreds of thousands
    # on a large account, and every definition and membership.
    "klaviyo": "daily",
    # A refresh rereads yesterday and today and every contact, a quarter of
    # an hour or more.
    "roster": "daily",
    # A refresh rereads yesterday's and today's changed responses, then lists
    # every response's ID, a thousand a request at 100 requests a minute.
    "fairing": "daily",
    # Every run reads every review, 100 a request at two requests a second.
    "okendo": "daily",
    # A refresh rereads yesterday's and today's changed tickets, messages,
    # customers, events and surveys, and every user, team and tag.
    "gorgias": "daily",
    # A refresh rereads yesterday's and today's changed subscribers, 25 a
    # request, about 1,600 requests on a large shop; the IDs are weekly.
    "postscript": "daily",
    # A refresh rereads yesterday's and today's points, redemptions,
    # referrals, widget events and metrics, and every customer and setting.
    "rivo": "daily",
    # A refresh exports the last week of attributed ad performance, which
    # Northbeam reprocesses a few times a day; one export, then its files.
    "northbeam": "daily",
    # A refresh rereads yesterday's and today's changed returns, a few pages.
    "loop_returns": "hourly",
    # A refresh rereads yesterday's and today's changed discounts with every
    # code of each, which for a bulk discount is thousands of codes.
    "shopify_discounts": "daily",
    # A refresh rereads yesterday's and today's actions, a page.
    "impact_radius": "hourly",
    # A refresh rereads yesterday's and today's warehouse orders, packages and
    # cancellations, and every offer and its stock. VeraCore asks that
    # inventory be read after the day's orders, not through the day.
    "veracore": "daily",
    # After a day's first refresh, each reads only the orders changed since
    # the last one.
    "shopify_orders": "sub_hourly",
    # A refresh rereads yesterday's and today's changed customers and lists
    # every customer's ID, 250 a request.
    "shopify_customers": "daily",
    # Every run reads the whole catalog.
    "shopify_products": "hourly",
    # Every run reads every location's inventory levels.
    "shopify_inventory": "hourly",
    # A refresh rereads yesterday and today. Sessions are hourly rows that
    # Shopify fills in through the hour; each run is a few report queries
    # against the shop's ShopifyQL budget, which every report shares and
    # whose size Shopify does not publish.
    "shopify_sessions": "quarter_hourly",
    # Landing pages are daily rows.
    "shopify_landing_pages": "daily",
    # A refresh rereads yesterday and today, a page or two of sales a day.
    "shopify_costs": "hourly",
    # A refresh rereads yesterday and today: a few total rows a day, or a
    # page of store credit transactions.
    "shopify_gift_cards": "daily",
    "shopify_store_credit_summaries": "daily",
    "shopify_store_credit_transactions": "hourly",
    "shopify_subscriptions": "daily",
    # A refresh rereads yesterday and today, a few pages of item stock per
    # location a day.
    "shopify_inventory_history": "hourly",
}
# The lane of every pipe a client owns (ADR 0050). The toolkit knows neither
# what a run of one costs nor its tool's limits, so no pipe runs more often
# than hourly.
PIPE_LANE: Lane = "hourly"


def in_lane(lane: Lane) -> tuple[Cadence, ...]:
    """The cadences ``lane`` allows, fastest first."""
    return CADENCES[CADENCES.index(FASTEST[lane]) :]


def allowed(source: str) -> tuple[Cadence, ...]:
    """The cadences a client may name for ``source``, fastest first: its
    lane's fastest cadence and every slower one."""
    return in_lane(LANES[source])
