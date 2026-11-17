"""Google Ads through dlt's REST client, for one Ads account.

Contract: Google Ads API v26 over REST. Every read is one GAQL query sent to
``customers/{id}/googleAds:search``, which returns up to 10,000 rows a page and
a ``nextPageToken`` until the last page. A service account that is a user on
the Ads account authorizes the reads, with a developer token; a manager
account's ``login_customer_id`` is sent when set. Google retires v26 in about
October 2027, so the version needs an upgrade before then.

* ``customer``, ``campaigns``, ``ad_groups`` and ``ads`` are read in full on
  every run, including removed ones, and merge on their Google ID. An ad ID is
  unique only within its ad group, so ads merge on both. Nothing is deleted.
* The daily reports in ``REPORTS`` merge on their resource IDs, every selected
  segment and ``date``, a day in the Ads account's time zone; "today" is the
  day in client.yaml's ``reporting_time_zone``. Google keeps attributing
  conversions to past days for the conversion window, 30 days by default, so
  every run re-reads the ``LOOKBACK_DAYS`` days before the last day the report
  covered (``kit.window``). The first run starts at the day of
  ``schedule.start`` in client.yaml, or ``LOOKBACK_DAYS`` days back without a
  schedule; no read starts before ``schedule.start``, and a start after today
  reads no report. After missed runs the next run catches up from the last
  covered day, at most ``MAX_DAYS`` per run. A row
  Google stops returning is not removed. ``ad_daily`` does not add up to
  ``campaign_daily``: Performance Max campaigns have no ad rows.

Google answers failures with an HTTP error and a JSON ``error``; those fail the
run with Google's error codes, messages and request ID, and the next run
repeats the window. A row without one of its table's keys also fails the run
before anything is saved. dlt's session retries rate limits (HTTP 429,
``RESOURCE_EXHAUSTED``) and server errors. A load that fails after the read
keeps its package, with the new covered day, and the next run loads it before
it reads again. Only the fields below are
kept, all as source text: Google sends 64-bit integers, such as
``cost_micros``, as strings, and other numbers and lists are kept as their
JSON text.
"""

import json
from collections.abc import Callable, Iterator, Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime
from typing import cast
from urllib.parse import urlsplit

import dlt
import requests
from analytics_client_config import load
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.extract.resource import DltResource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.helpers.rest_client.paginators import JSONResponseCursorPaginator
from dlt.sources.helpers.rest_client.typing import Hooks
from google.auth.credentials import Credentials
from google.auth.transport.requests import Request
from requests.auth import AuthBase

from analytics_ingestion.client import not_listed
from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.dagster import Metadata
from analytics_ingestion.kit.google import service_account_credentials
from analytics_ingestion.kit.runtime import mapping, read_settings, target, text
from analytics_ingestion.kit.schema import text_columns, with_table
from analytics_ingestion.kit.window import COVERED, local_day, reread_window
from analytics_ingestion.kit.writes import open_writes, row_counts

SOURCE = "google_ads"
DATASET = "raw_google_ads"
VERSION = "v26"
BASE_URL = f"https://googleads.googleapis.com/{VERSION}/"
SCOPE = "https://www.googleapis.com/auth/adwords"
LOOKBACK_DAYS = 30
MAX_DAYS = 180

# Column -> (GAQL field, description); a column is the field's loaded name.
Fields = dict[str, tuple[str, str]]
Rows = Callable[[], Iterator[list[dict[str, object]]]]


@dataclass(frozen=True)
class Table:
    resource: str
    fields: Fields
    key: tuple[str, ...]
    description: str


ENTITIES: dict[str, Table] = {
    "customer": Table(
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
        "The Google Ads account, read in full each run and merged on its ID.",
    ),
    "campaigns": Table(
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
        "Google Ads campaigns, including removed ones, merged on campaign_id.",
    ),
    "ad_groups": Table(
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
        "Google Ads ad groups, including removed ones, merged on ad_group_id.",
    ),
    "ads": Table(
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
        "Google Ads ads, including removed ones, merged on ad_group_id and ad_id.",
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


def _report(resource: str, keys: Fields, description: str) -> Table:
    return Table(
        resource,
        {**keys, **DATE, **METRICS},
        (*keys, "date"),
        description,
    )


CAMPAIGN_KEY: Fields = {
    "campaign_id": ("campaign.id", "Campaign of the row; merge key."),
}
REPORTS: dict[str, Table] = {
    "campaign_daily": _report(
        "campaign",
        CAMPAIGN_KEY,
        "Daily performance by campaign, the only report with all Performance Max "
        "spend; recent days are re-read each run.",
    ),
    "ad_daily": _report(
        "ad_group_ad",
        {
            "ad_group_id": ("ad_group.id", "Ad group of the ad; merge key."),
            "ad_id": ("ad_group_ad.ad.id", "Ad of the row; merge key."),
        },
        "Daily performance by ad; Performance Max has no ad rows, so it does not "
        "add up to campaign_daily. Recent days are re-read each run.",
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
        "Daily Shopping and Performance Max performance by campaign and product; "
        "recent days are re-read each run.",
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
        "Daily performance by keyword; recent days are re-read each run.",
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
        "Daily performance by campaign and country; recent days are re-read each run.",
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


def columns(table: Table) -> TTableSchemaColumns:
    return text_columns({name: d for name, (_, d) in table.fields.items()}, table.key)


def query(table: Table, where: str = "") -> str:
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


def numeric(settings: Mapping[str, object], key: str) -> str:
    found = text(settings, SOURCE, key)
    if not (found.isdigit() and len(found) == 10):
        raise ValueError(
            f"{SOURCE}.json {key} must be the 10-digit account ID without dashes"
        )
    return found


def load_google_ads(  # noqa: PLR0915  # existing complexity; split when next changed
    env: Mapping[str, str],
    *,
    session: requests.Session | None = None,
    credentials: Credentials | None = None,
    now: datetime | None = None,
) -> Metadata:
    """One run: every entity plus each report's window. Tests supply
    ``session`` and ``credentials``."""
    destination = target(env, SOURCE)
    settings = read_settings(env, SOURCE)
    developer_token = text(settings, SOURCE, "developer_token")
    customer = numeric(settings, "customer_id")
    login = (
        numeric(settings, "login_customer_id")
        if "login_customer_id" in settings
        else None
    )
    info = mapping(settings, SOURCE, "service_account")
    if credentials is None:
        credentials = service_account_credentials(
            info, SCOPE, f"{SOURCE}.json service_account"
        )
    config = load(env)
    options = config.sources.google_ads
    if options is None:
        raise ValueError(not_listed(SOURCE, env))
    zone = config.reporting_time_zone
    started = now or datetime.now(UTC)
    today = local_day(started, zone)
    first = (
        None if options.schedule is None else local_day(options.schedule.start, zone)
    )
    headers = {"developer-token": developer_token}
    if login is not None:
        headers["login-customer-id"] = login
    client = RESTClient(
        base_url=BASE_URL,
        headers=headers,
        auth=GoogleAuth(credentials),
        paginator=JSONResponseCursorPaginator(
            cursor_path="nextPageToken", cursor_body_path="pageToken"
        ),
        data_selector="results",
        # Live runs keep dlt's default session, which retries and times out.
        session=cast(requests.Session, session),
    )
    hooks: Hooks = {"response": [check]}
    path = f"customers/{customer}/googleAds:search"

    def pages(
        name: str, table: Table, where: str = ""
    ) -> Iterator[list[dict[str, object]]]:
        body = {"query": query(table, where)}
        for page in client.paginate(path, method="POST", json=body, hooks=hooks):
            found: list[dict[str, object]] = []
            for row in cast(list[Mapping[str, object]], page):
                kept = {
                    column: value(row, field)
                    for column, (field, _) in table.fields.items()
                }
                # A missing key would fail only at normalize, after the state
                # was saved, leaving a package no later run could load.
                for column in table.key:
                    if kept[column] is None:
                        raise ValueError(
                            f"Google Ads {name} row has no {column} "
                            f"({table.fields[column][0]})"
                        )
                found.append({"customer_id": customer, **kept})
            yield found

    def resource(name: str, table: Table, rows: Rows) -> DltResource:
        made = dlt.resource(
            with_table(rows),
            name=name,
            primary_key=table.key,
            write_disposition="merge",
            columns={**CUSTOMER_COLUMN, **columns(table)},
        )
        made.apply_hints(additional_table_hints={"description": table.description})
        return made

    def entity(name: str) -> DltResource:
        table = ENTITIES[name]
        return resource(name, table, lambda: pages(name, table))

    windows: dict[str, tuple[str, str]] = {}

    def report(name: str) -> DltResource:
        table = REPORTS[name]

        def rows() -> Iterator[list[dict[str, object]]]:
            state = dlt.current.resource_state()
            covered = cast(object, state.get(COVERED))
            days = reread_window(
                first,
                date.fromisoformat(str(covered)) if covered else None,
                today,
                lookback=LOOKBACK_DAYS,
                max_days=MAX_DAYS,
            )
            if days is None:
                return
            start, end = days
            windows[name] = (start.isoformat(), end.isoformat())
            where = f"WHERE segments.date BETWEEN '{start}' AND '{end}'"
            yield from pages(name, table, where)
            # The state saves with this package: a failed read saves nothing
            # and the next run repeats the window; a failed load keeps the
            # package, which the next run loads before it reads again.
            state[COVERED] = end.isoformat()

        return resource(name, table, rows)

    resources = [
        *(entity(name) for name in ENTITIES),
        *(report(name) for name in REPORTS),
    ]
    pipeline = destination.source_pipeline(DATASET, scope=customer)
    writes = open_writes(pipeline)
    info_ = writes.run(resources)
    _publish_coverage(pipeline, windows, started, zone)
    counts = row_counts(pipeline)
    metadata: Metadata = {
        f"{name}_rows": counts.get(name, 0) for name in (*ENTITIES, *REPORTS)
    }
    for name, (start, end) in windows.items():
        metadata[f"{name}_from"] = start
        metadata[f"{name}_through"] = end
    metadata["load_ids"] = list(info_.loads_ids)
    return metadata


def _publish_coverage(
    pipeline: Pipeline,
    windows: Mapping[str, tuple[str, str]],
    started: datetime,
    zone: str,
) -> None:
    """Complete as far as the report that has caught up least; nothing while
    any report has no day to read yet."""
    covered = (
        min(date.fromisoformat(end) for _, end in windows.values())
        if len(windows) == len(REPORTS)
        else None
    )
    coverage.publish_days(pipeline, SOURCE, covered, zone, started=started)


CUSTOMER_COLUMN: TTableSchemaColumns = {
    "customer_id": {
        "data_type": "text",
        "nullable": False,
        "description": "Google Ads account the row belongs to.",
    }
}
