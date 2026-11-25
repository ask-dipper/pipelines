"""Google Ads for one Ads account, one window of report days (ADR 0058).

``windowed(time_zone)`` is the source's public interface: its manifest,
``TABLES``, for ``kit.windowed.load``. It imports no orchestrator.

Contract: Google Ads API v26 over REST, read through dlt's REST client. Every
read is one GAQL query sent to ``customers/{id}/googleAds:search``, which
returns up to 10,000 rows a page and a ``nextPageToken`` until the last page.
A service account that is a user on the Ads account authorizes the reads,
with no developer token (Google retired them; the service account's Cloud
project sets API access); a manager's ``login_customer_id`` is sent when set.
Google retires v26 in about October 2027; upgrade the version before then.

* ``customer``, ``campaigns``, ``ad_groups`` and ``ads`` are snapshot tables:
  a load reads each in full, including removed ones, and replaces it.
* The daily reports in ``REPORTS`` are windowed on ``date`` (GAQL
  ``segments.date``), a day in the Ads account's time zone. A window
  ``[start, end)`` reads every day it touches in ``time_zone``, the caller's
  reporting time zone, which should be the account's. Rows merge on their
  resource IDs, every selected segment and ``date``, so reading a day again
  replaces it. Google keeps attributing conversions to past days for the
  conversion window, 30 days by default, so a caller rereads the
  ``LATE_DAYS`` before today to see them. A row Google stops returning is
  not removed. ``ad_daily`` does not add up to ``campaign_daily``:
  Performance Max campaigns have no ad rows.

Google answers failures with an HTTP error and a JSON ``error``; those fail the
load with Google's error codes, messages and request ID. A row without one of
its table's keys also fails the load before anything is saved. dlt's session
retries rate limits (HTTP 429, ``RESOURCE_EXHAUSTED``) and server errors.
Only the fields below are kept, all as source text: Google sends 64-bit
integers, such as ``cost_micros``, as strings, and other numbers and lists
are kept as their JSON text.
"""

import json
from collections.abc import Iterator, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import cast
from urllib.parse import urlsplit
from zoneinfo import ZoneInfo

import dlt
import requests
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.helpers.rest_client.paginators import JSONResponseCursorPaginator
from dlt.sources.helpers.rest_client.typing import Hooks
from google.auth.credentials import Credentials
from google.auth.transport.requests import Request
from requests.auth import AuthBase

from analytics_ingestion.kit.google import service_account_credentials
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.schema import text_columns, with_table
from analytics_ingestion.kit.settings_file import json_value, text_value
from analytics_ingestion.kit.windowed import Table, WindowedSource
from analytics_ingestion.settings_forms import GOOGLE_ADS

SOURCE = "google_ads"
DATASET = "raw_google_ads"
VERSION = "v26"
BASE_URL = f"https://googleads.googleapis.com/{VERSION}/"
SCOPE = "https://www.googleapis.com/auth/adwords"
WINDOW_FIELD = "date"
# Google's default conversion window: how far back a report day still changes.
LATE_DAYS = 30

# Column -> (GAQL field, description); a column is the field's loaded name.
Fields = dict[str, tuple[str, str]]


@dataclass(frozen=True)
class Query:
    """One table's GAQL resource and fields, and its key columns."""

    resource: str
    fields: Fields
    key: tuple[str, ...]
    description: str


ENTITIES: dict[str, Query] = {
    "customer": Query(
        "customer",
        {
            "customer_id": ("customer.id", "Google Ads account identity; merge key."),
            "descriptive_name": ("customer.descriptive_name", "Account name."),
            "currency_code": (
                "customer.currency_code",
                "Account currency of every cost and micros amount.",
            ),
            "time_zone": (
                "customer.time_zone",
                "Account time zone, which defines every report date.",
            ),
            "status": ("customer.status", "Account status, such as ENABLED."),
            "manager": (
                "customer.manager",
                "Whether the account is a manager account.",
            ),
            "test_account": ("customer.test_account", "Whether it is a test account."),
        },
        ("customer_id",),
        "The Google Ads account, read in full by each load.",
    ),
    "campaigns": Query(
        "campaign",
        {
            "campaign_id": ("campaign.id", "Google Ads campaign identity; merge key."),
            "campaign_name": ("campaign.name", "Campaign name at extraction."),
            "status": (
                "campaign.status",
                "Status the advertiser set: ENABLED, PAUSED or REMOVED.",
            ),
            "serving_status": (
                "campaign.serving_status",
                "Whether the campaign serves.",
            ),
            "primary_status": (
                "campaign.primary_status",
                "Google's overall delivery status for the campaign.",
            ),
            "advertising_channel_type": (
                "campaign.advertising_channel_type",
                "Campaign type, such as SEARCH, SHOPPING or PERFORMANCE_MAX.",
            ),
            "advertising_channel_sub_type": (
                "campaign.advertising_channel_sub_type",
                "Campaign subtype, refining the channel type.",
            ),
            "bidding_strategy_type": (
                "campaign.bidding_strategy_type",
                "Bidding strategy, such as MAXIMIZE_CONVERSION_VALUE.",
            ),
            "start_date_time": (
                "campaign.start_date_time",
                "Campaign start, in the account time zone, as source text.",
            ),
            "end_date_time": (
                "campaign.end_date_time",
                "Campaign end, in the account time zone, as source text.",
            ),
            "budget_amount_micros": (
                "campaign_budget.amount_micros",
                "Budget per budget period in millionths of the account currency.",
            ),
        },
        ("campaign_id",),
        "Google Ads campaigns, including removed ones, read in full by each load.",
    ),
    "ad_groups": Query(
        "ad_group",
        {
            "ad_group_id": ("ad_group.id", "Google Ads ad group identity; merge key."),
            "campaign_id": ("campaign.id", "Campaign that contains the ad group."),
            "ad_group_name": ("ad_group.name", "Ad group name at extraction."),
            "status": (
                "ad_group.status",
                "Status the advertiser set: ENABLED, PAUSED or REMOVED.",
            ),
            "type": ("ad_group.type", "Ad group type, such as SEARCH_STANDARD."),
            "cpc_bid_micros": (
                "ad_group.cpc_bid_micros",
                "Maximum cost per click in millionths of the account currency.",
            ),
        },
        ("ad_group_id",),
        "Google Ads ad groups, including removed ones, read in full by each load.",
    ),
    "ads": Query(
        "ad_group_ad",
        {
            "ad_group_id": ("ad_group.id", "Ad group that contains the ad; merge key."),
            "ad_id": (
                "ad_group_ad.ad.id",
                "Google Ads ad identity, unique within its ad group; merge key.",
            ),
            "campaign_id": ("campaign.id", "Campaign that contains the ad."),
            "ad_name": (
                "ad_group_ad.ad.name",
                "Ad name, which only some ad types have.",
            ),
            "ad_type": (
                "ad_group_ad.ad.type",
                "Ad type, such as RESPONSIVE_SEARCH_AD.",
            ),
            "status": (
                "ad_group_ad.status",
                "Status the advertiser set: ENABLED, PAUSED or REMOVED.",
            ),
            "approval_status": (
                "ad_group_ad.policy_summary.approval_status",
                "Policy approval status, such as APPROVED or DISAPPROVED.",
            ),
            "final_urls": (
                "ad_group_ad.ad.final_urls",
                "Landing page URLs, as a JSON list.",
            ),
        },
        ("ad_group_id", "ad_id"),
        "Google Ads ads, including removed ones, read in full by each load.",
    ),
}

DATE: Fields = {
    "date": ("segments.date", "Report day in the account time zone; merge key."),
}
METRICS: Fields = {
    "impressions": ("metrics.impressions", "Times an ad was shown."),
    "clicks": ("metrics.clicks", "Clicks on an ad."),
    "cost_micros": (
        "metrics.cost_micros",
        "Cost in millionths of the account currency, as source text.",
    ),
    "conversions": (
        "metrics.conversions",
        (
            "Conversions counted for bidding, attributed to the click or view day; "
            "fractional under data-driven attribution."
        ),
    ),
    "conversions_value": (
        "metrics.conversions_value",
        "Value of the conversions column, in the account currency.",
    ),
    "all_conversions": (
        "metrics.all_conversions",
        "All conversions, including those not counted for bidding.",
    ),
    "all_conversions_value": (
        "metrics.all_conversions_value",
        "Value of all conversions, in the account currency.",
    ),
    "view_through_conversions": (
        "metrics.view_through_conversions",
        "Conversions after an ad was shown but not clicked.",
    ),
}


def _report(
    resource: str, keys: Fields, description: str, without: tuple[str, ...] = ()
) -> Query:
    """A daily report of ``resource``: every metric except ``without``."""
    kept = {name: field for name, field in METRICS.items() if name not in without}
    return Query(resource, {**keys, **DATE, **kept}, (*keys, "date"), description)


CAMPAIGN_KEY: Fields = {
    "campaign_id": ("campaign.id", "Campaign of the row; merge key."),
}
REPORTS: dict[str, Query] = {
    "campaign_daily": _report(
        "campaign",
        CAMPAIGN_KEY,
        "Daily performance by campaign, the only report with all Performance Max "
        "spend.",
    ),
    "ad_daily": _report(
        "ad_group_ad",
        {
            "ad_group_id": ("ad_group.id", "Ad group of the ad; merge key."),
            "ad_id": ("ad_group_ad.ad.id", "Ad of the row; merge key."),
        },
        "Daily performance by ad; Performance Max has no ad rows, so it does not "
        "add up to campaign_daily.",
    ),
    "shopping_product_daily": _report(
        "shopping_performance_view",
        {
            **CAMPAIGN_KEY,
            "product_item_id": (
                "segments.product_item_id",
                "Merchant Center product item ID; merge key.",
            ),
        },
        "Daily Shopping and Performance Max performance by campaign and product.",
        # Google refuses view-through conversions on this view
        # (PROHIBITED_METRIC_IN_SELECT_OR_WHERE_CLAUSE).
        without=("view_through_conversions",),
    ),
    "keyword_daily": _report(
        "keyword_view",
        {
            "ad_group_id": ("ad_group.id", "Ad group of the keyword; merge key."),
            "criterion_id": (
                "ad_group_criterion.criterion_id",
                "Keyword criterion ID, unique within its ad group; merge key.",
            ),
            "keyword_text": (
                "ad_group_criterion.keyword.text",
                "Keyword text at extraction.",
            ),
            "match_type": (
                "ad_group_criterion.keyword.match_type",
                "Keyword match type: EXACT, PHRASE or BROAD.",
            ),
        },
        "Daily performance by keyword.",
    ),
    "geo_daily": _report(
        "geographic_view",
        {
            **CAMPAIGN_KEY,
            "country_criterion_id": (
                "geographic_view.country_criterion_id",
                (
                    "Country geo target constant ID, such as 2840 for the United "
                    "States; merge key."
                ),
            ),
            "location_type": (
                "geographic_view.location_type",
                (
                    "Whether the country is where the user was or what they showed "
                    "interest in; merge key."
                ),
            ),
        },
        "Daily performance by campaign and country.",
    ),
}


class GoogleAdsError(requests.HTTPError):
    """Google answered with an error; the message never includes a token.

    It carries the response, so dlt's session retries a 429 or server error."""


class GoogleAuth(AuthBase):
    """Adds a bearer token, refreshing the service-account token when due."""

    def __init__(self, credentials: Credentials) -> None:
        self.credentials = credentials

    def __call__(self, request: requests.PreparedRequest) -> requests.PreparedRequest:
        if not self.credentials.valid:
            self.credentials.refresh(Request())  # pyright: ignore[reportUnknownMemberType]  # google-auth credential methods are untyped.
        self.credentials.apply(request.headers)  # pyright: ignore[reportUnknownMemberType]  # google-auth credential methods are untyped.
        return request


def _dicts(found: object) -> list[dict[str, object]]:
    if not isinstance(found, list):
        return []
    return [
        cast(dict[str, object], item)
        for item in cast(list[object], found)
        if isinstance(item, dict)
    ]


def _failures(error: Mapping[str, object]) -> list[str]:
    """Each Google Ads error code and message, then the request ID, from the
    ``GoogleAdsFailure`` details; the top-level message is often generic."""
    found: list[str] = []
    request_ids: list[str] = []
    for detail in _dicts(error.get("details")):
        for failure in _dicts(detail.get("errors")):
            code = failure.get("errorCode")
            codes = (
                ",".join(
                    f"{kind}={name}"
                    for kind, name in cast(dict[str, object], code).items()
                )
                if isinstance(code, dict)
                else ""
            )
            found.append(f"{codes}: {failure.get('message', '')}".strip(": "))
        if isinstance(request_id := detail.get("requestId"), str):
            request_ids.append(f"request {request_id}")
    return found + request_ids


def check(response: requests.Response, *_: object, **__: object) -> None:
    """Raise Google's error status, message and error details; never the
    request headers."""
    if response.ok:
        return
    try:
        body = cast(object, response.json())
    except ValueError:
        body = None
    error = (
        cast(dict[str, object], body).get("error") if isinstance(body, dict) else None
    )
    details = cast(dict[str, object], error) if isinstance(error, dict) else {}
    path = urlsplit(response.url).path
    raise GoogleAdsError(
        "; ".join(
            [
                (
                    f"Google Ads {path} returned HTTP {response.status_code} "
                    f"{details.get('status', '')}: "
                    f"{details.get('message', response.reason)}"
                ),
                *_failures(details),
            ]
        ),
        response=response,
    )


def columns(table: Query) -> TTableSchemaColumns:
    return text_columns({name: d for name, (_, d) in table.fields.items()}, table.key)


def query(table: Query, where: str = "") -> str:
    selected = ", ".join(field for field, _ in table.fields.values())
    return f"SELECT {selected} FROM {table.resource} {where}".strip()


def _camel(part: str) -> str:
    head, *rest = part.split("_")
    return head + "".join(word.title() for word in rest)


def value(row: Mapping[str, object], field: str) -> str | None:
    """The REST value of a GAQL field as text; ``None`` when Google omits it."""
    found: object = row
    for part in field.split("."):
        if not isinstance(found, dict):
            return None
        found = cast(Mapping[str, object], found).get(_camel(part))
    if found is None or isinstance(found, str):
        return found
    return json.dumps(found)


def _row(name: str, table: Query, row: Mapping[str, object]) -> dict[str, str | None]:
    """The row's fields as text; a row without one of the table's keys fails."""
    kept = {column: value(row, field) for column, (field, _) in table.fields.items()}
    # A missing key would fail only at normalize, leaving an extracted
    # package behind that the next load would trip over.
    for column in table.key:
        if kept[column] is None:
            raise ValueError(
                f"Google Ads {name} row has no {column} ({table.fields[column][0]})"
            )
    return kept


# The manifest: what this source can load, for any orchestrator.
TABLES = (
    *(Table(name, spec.key, None, spec.description) for name, spec in ENTITIES.items()),
    *(
        Table(name, spec.key, WINDOW_FIELD, spec.description)
        for name, spec in REPORTS.items()
    ),
)

CUSTOMER_COLUMN: TTableSchemaColumns = {
    "customer_id": {
        "data_type": "text",
        "nullable": False,
        "description": "Google Ads account the row belongs to.",
    }
}


def windowed(time_zone: str) -> WindowedSource:
    """Google Ads behind the ``kit.windowed`` interface; a window's days are
    the days it touches in ``time_zone``."""

    def window(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        return read(env, days(start, end, time_zone))

    return WindowedSource(SOURCE, TABLES, pipeline, window)


def days(start: datetime, end: datetime, time_zone: str) -> tuple[date, date]:
    """The first and last day ``[start, end)`` touches in ``time_zone``."""
    zone = ZoneInfo(time_zone)
    last = end - timedelta(microseconds=1)
    return start.astimezone(zone).date(), last.astimezone(zone).date()


def pipeline(env: Mapping[str, str]) -> Pipeline:
    """The account's pipeline; its state belongs to the account and destination."""
    customer = text_value(GOOGLE_ADS.read(env), "customer_id")
    return target(env, SOURCE).source_pipeline(DATASET, scope=customer)


def read(env: Mapping[str, str], between: tuple[date, date]) -> DltSource:
    """Every snapshot table in full, and each report's days ``between``, both
    included. Settings are checked before any request."""
    settings = GOOGLE_ADS.read(env)
    headers: dict[str, str] = {}
    customer = text_value(settings, "customer_id")
    if "login_customer_id" in settings:
        headers["login-customer-id"] = text_value(settings, "login_customer_id")
    credentials = service_account_credentials(
        json_value(settings, "service_account"),
        SCOPE,
        f"{SOURCE}.json service_account",
    )
    client = RESTClient(
        base_url=BASE_URL,
        headers=headers,
        auth=GoogleAuth(credentials),
        paginator=JSONResponseCursorPaginator(
            cursor_path="nextPageToken", cursor_body_path="pageToken"
        ),
        data_selector="results",
    )
    hooks: Hooks = {"response": [check]}
    path = f"customers/{customer}/googleAds:search"
    first, last = between
    window = f"WHERE segments.date BETWEEN '{first}' AND '{last}'"

    def resource(name: str, table: Query, where: str = "") -> DltResource:
        def pages() -> Iterator[list[dict[str, object]]]:
            body = {"query": query(table, where)}
            for page in client.paginate(path, method="POST", json=body, hooks=hooks):
                found = cast(list[Mapping[str, object]], page)
                yield [
                    {"customer_id": customer, **_row(name, table, row)} for row in found
                ]

        made = dlt.resource(
            with_table(pages),
            name=name,
            primary_key=table.key,
            write_disposition="merge" if where else "replace",
            columns={**CUSTOMER_COLUMN, **columns(table)},
        )
        made.apply_hints(additional_table_hints={"description": table.description})
        return made

    return google_ads(
        [
            *(resource(name, table) for name, table in ENTITIES.items()),
            *(resource(name, table, window) for name, table in REPORTS.items()),
        ]
    )


@dlt.source(name=SOURCE, max_table_nesting=0)
def google_ads(resources: list[DltResource]) -> list[DltResource]:
    return resources
