"""The GA4 raw tables: the toolkit's fixed daily reports, evidence and catalog.

Each report is one Data API request per day. A request may name at most nine
dimensions and ten metrics, and item-scoped fields (``item*``) cannot share a
request with session- or event-scoped ones, so each report keeps one scope.
Every report also has the ``date`` dimension. Columns carry their descriptions;
user counts are distinct users within one row, so they never add up across rows.
"""

from dataclasses import dataclass
from typing import Literal

from dlt.common.data_types import TDataType
from dlt.common.schema.typing import TColumnSchema, TTableSchemaColumns

DATASET = "raw_ga4"
DECIMAL_PRECISION = 38
DECIMAL_SCALE = 9

MetricType = Literal["bigint", "decimal"]


@dataclass(frozen=True)
class Dimension:
    api: str
    column: str
    description: str


@dataclass(frozen=True)
class Metric:
    """``bigint`` metrics must arrive as GA4 integers; others load as
    decimals rounded to nine places."""

    api: str
    column: str
    data_type: MetricType
    description: str


@dataclass(frozen=True)
class Report:
    table: str
    description: str
    dimensions: tuple[Dimension, ...]
    metrics: tuple[Metric, ...]


DATE = Dimension(
    "date",
    "date",
    "Report day in the property's time zone. A reread replaces every row of "
    "this report for the day.",
)
_USERS = "Distinct users in this row. Users are not additive across rows or days."
SESSIONS = Metric("sessions", "sessions", "bigint", "Sessions that started.")
ENGAGED = Metric(
    "engagedSessions",
    "engaged_sessions",
    "bigint",
    "Sessions that lasted over 10 seconds, had a key event or had two or more "
    "page or screen views.",
)
USERS = Metric("totalUsers", "total_users", "bigint", _USERS)
NEW_USERS = Metric(
    "newUsers",
    "new_users",
    "bigint",
    "Users whose first visit fell in this row. Users are not additive across "
    "rows or days.",
)
KEY_EVENTS = Metric(
    "keyEvents",
    "key_events",
    "decimal",
    "Key events, including modeled ones, so it can be fractional. Attribution "
    "can change for up to 12 days.",
)
PURCHASES = Metric(
    "ecommercePurchases",
    "ecommerce_purchases",
    "bigint",
    "Purchase events (transactions) attributed to this row.",
)
REVENUE = Metric(
    "purchaseRevenue",
    "purchase_revenue",
    "decimal",
    "Purchase revenue minus refunds, in the currency_code of this day's "
    "report_evidence row.",
)

REPORTS: tuple[Report, ...] = (
    Report(
        "traffic_acquisition",
        "Daily sessions, users and purchases by session source, medium and campaign.",
        (
            Dimension(
                "sessionSource",
                "session_source",
                "Source of the session, such as google or (direct).",
            ),
            Dimension(
                "sessionMedium",
                "session_medium",
                "Medium of the session, such as organic, cpc or (none).",
            ),
            Dimension(
                "sessionCampaignName",
                "session_campaign_name",
                "Campaign name of the session, or (not set).",
            ),
            Dimension(
                "sessionDefaultChannelGroup",
                "session_default_channel_group",
                "GA4's default channel group of the session, such as Paid Search.",
            ),
        ),
        (
            SESSIONS,
            ENGAGED,
            USERS,
            NEW_USERS,
            Metric(
                "screenPageViews",
                "screen_page_views",
                "bigint",
                "Page and screen views.",
            ),
            KEY_EVENTS,
            PURCHASES,
            REVENUE,
            Metric(
                "userEngagementDuration",
                "user_engagement_seconds",
                "decimal",
                "Seconds the site or app was in the foreground, summed over users.",
            ),
        ),
    ),
    Report(
        "landing_pages",
        "Daily sessions, users and purchases by landing page path. The query "
        "string is excluded because it can hold personal data.",
        (
            Dimension(
                "landingPage",
                "landing_page",
                "Path of the first page of the session, without the query string.",
            ),
        ),
        (SESSIONS, ENGAGED, USERS, NEW_USERS, KEY_EVENTS, PURCHASES, REVENUE),
    ),
    Report(
        "ecommerce_items",
        "Daily item views, add-to-carts, purchases and revenue by item.",
        (
            Dimension("itemId", "item_id", "Item ID sent with the ecommerce event."),
            Dimension("itemName", "item_name", "Item name sent with the event."),
            Dimension("itemBrand", "item_brand", "Item brand sent with the event."),
            Dimension(
                "itemCategory",
                "item_category",
                "First-level item category sent with the event.",
            ),
        ),
        (
            Metric(
                "itemsViewed", "items_viewed", "bigint", "Units of the item viewed."
            ),
            Metric(
                "itemsAddedToCart",
                "items_added_to_cart",
                "bigint",
                "Units of the item added to carts.",
            ),
            Metric(
                "itemsPurchased",
                "items_purchased",
                "bigint",
                "Units of the item purchased.",
            ),
            Metric(
                "itemRevenue",
                "item_revenue",
                "decimal",
                "Item revenue minus refunds, excluding tax and shipping, in the "
                "currency_code of this day's report_evidence row.",
            ),
        ),
    ),
    Report(
        "events",
        "Daily event counts and users by event name.",
        (Dimension("eventName", "event_name", "Name of the event."),),
        (
            Metric("eventCount", "event_count", "bigint", "Events recorded."),
            USERS,
            Metric(
                "eventValue",
                "event_value",
                "decimal",
                "Sum of the value parameter sent with the events.",
            ),
        ),
    ),
    Report(
        "devices_geo",
        "Daily sessions, users and purchases by device category and country.",
        (
            Dimension(
                "deviceCategory",
                "device_category",
                "Device type: desktop, mobile or tablet.",
            ),
            Dimension("country", "country", "Country of the user, from the IP."),
        ),
        (SESSIONS, ENGAGED, USERS, NEW_USERS, KEY_EVENTS, PURCHASES, REVENUE),
    ),
)

EVIDENCE_TABLE = "report_evidence"
DIMENSIONS_TABLE = "dimensions"
METRICS_TABLE = "metrics"

EVIDENCE_DESCRIPTION = (
    "One row per report, day and run: what the run read and whether GA4 "
    "withheld, grouped, sampled or truncated rows. Join reports by date to the "
    "latest evidence row of that report and day."
)
_EVIDENCE: dict[str, tuple[TDataType, bool, str]] = {
    "run_id": ("text", False, "Identity of the run that read this report day."),
    "report": ("text", False, "Report table name, such as traffic_acquisition."),
    "date": ("date", False, "Report day in the property's time zone."),
    "property_id": ("text", False, "Numeric GA4 property ID the run read."),
    "row_count": (
        "bigint",
        False,
        "Rows GA4 returned for the day. Zero leaves older rows of the day in place.",
    ),
    "subject_to_thresholding": (
        "bool",
        False,
        "GA4 may have withheld rows below its privacy thresholds.",
    ),
    "data_loss_from_other_row": (
        "bool",
        False,
        "GA4 grouped some dimension combinations into an (other) row.",
    ),
    "sampled": ("bool", False, "GA4 computed the day from a sample of events."),
    "truncation_reasons": (
        "text",
        True,
        "GA4's reasons for truncating the result, comma separated; null if none.",
    ),
    "time_zone": ("text", False, "Property time zone that defines the day."),
    "currency_code": (
        "text",
        False,
        "Property currency of the report's money metrics, as an ISO 4217 code.",
    ),
    "observed_at": ("timestamp", False, "UTC time the run received the day."),
}
DIMENSIONS_DESCRIPTION = (
    "The property's dimension catalog, including custom dimensions; replaced every run."
)
_DIMENSIONS: dict[str, tuple[TDataType, bool, str]] = {
    "api_name": ("text", False, "Name to request the dimension by."),
    "ui_name": ("text", True, "Name shown in the GA4 interface."),
    "description": ("text", True, "GA4's description of the dimension."),
    "category": ("text", True, "GA4 category, such as Traffic source."),
    "custom_definition": ("bool", False, "Defined by the property, not by GA4."),
    "deprecated_api_names": (
        "json",
        True,
        "Former names that still work, as a JSON list.",
    ),
}
METRICS_DESCRIPTION = (
    "The property's metric catalog, including custom metrics; replaced every run."
)
_METRICS: dict[str, tuple[TDataType, bool, str]] = {
    "api_name": ("text", False, "Name to request the metric by."),
    "ui_name": ("text", True, "Name shown in the GA4 interface."),
    "description": ("text", True, "GA4's description of the metric."),
    "category": ("text", True, "GA4 category, such as Ecommerce."),
    "type": ("text", True, "Value type, such as TYPE_INTEGER or TYPE_CURRENCY."),
    "expression": ("text", True, "Formula of a calculated metric."),
    "custom_definition": ("bool", False, "Defined by the property, not by GA4."),
    "deprecated_api_names": (
        "json",
        True,
        "Former names that still work, as a JSON list.",
    ),
    "blocked_reasons": (
        "json",
        True,
        "Why the credential cannot read the metric, such as missing cost "
        "access, as a JSON list.",
    ),
}


def _hints(columns: dict[str, tuple[TDataType, bool, str]]) -> TTableSchemaColumns:
    hints: TTableSchemaColumns = {}
    for name, (data_type, nullable, description) in columns.items():
        column: TColumnSchema = {
            "name": name,
            "data_type": data_type,
            "nullable": nullable,
            "description": description,
        }
        if data_type == "decimal":
            column["precision"] = DECIMAL_PRECISION
            column["scale"] = DECIMAL_SCALE
        hints[name] = column
    return hints


def report_columns(report: Report) -> TTableSchemaColumns:
    columns: dict[str, tuple[TDataType, bool, str]] = {
        DATE.column: ("date", False, DATE.description)
    }
    for dimension in report.dimensions:
        columns[dimension.column] = ("text", False, dimension.description)
    for metric in report.metrics:
        columns[metric.column] = (metric.data_type, False, metric.description)
    return _hints(columns)


EVIDENCE_COLUMNS = _hints(_EVIDENCE)
DIMENSIONS_COLUMNS = _hints(_DIMENSIONS)
METRICS_COLUMNS = _hints(_METRICS)
