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
  conversion window, 30 days by default, so a caller rereads the 30 days
  before today (the declaration's ``rerun_days``) to see them. A row Google
  stops returning is not removed. ``ad_daily`` does not add up to ``campaign_daily``:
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
from datetime import date, datetime
from functools import partial
from typing import cast
from urllib.parse import urlsplit

import dlt
import requests
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.helpers.rest_client.paginators import JSONResponseCursorPaginator
from dlt.sources.helpers.rest_client.typing import Hooks

from analytics_ingestion.google_ads.source_declaration import SETTINGS as GOOGLE_ADS
from analytics_ingestion.google_ads.tables import (
    CUSTOMER_COLUMN,
    ENTITIES,
    REPORTS,
    TABLES,
    Query,
    columns,
    query,
)
from analytics_ingestion.kit.google import GoogleAuth, service_account_credentials
from analytics_ingestion.kit.runtime import dataset_name, target
from analytics_ingestion.kit.schema import with_table
from analytics_ingestion.kit.settings_file import json_value, text_value
from analytics_ingestion.kit.windowed import (
    WindowedSource,
    WindowRead,
    read_days,
)

SOURCE = "google_ads"
VERSION = "v26"
BASE_URL = f"https://googleads.googleapis.com/{VERSION}/"
SCOPE = "https://www.googleapis.com/auth/adwords"


class GoogleAdsError(requests.HTTPError):
    """Google answered with an error; the message never includes a token.

    It carries the response, so dlt's session retries a 429 or server error."""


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


def windowed(time_zone: str) -> WindowedSource:
    """Google Ads behind the ``kit.windowed`` interface; a window's days are
    the days it touches in ``time_zone``."""

    def window(env: Mapping[str, str], start: datetime, end: datetime) -> WindowRead:
        return read_days(partial(read, env), start, end, time_zone)

    return WindowedSource(SOURCE, TABLES, pipeline, window)


def pipeline(env: Mapping[str, str]) -> Pipeline:
    """The account's pipeline; its state belongs to the account and destination."""
    customer = text_value(GOOGLE_ADS.read(env), "customer_id")
    return target(env, SOURCE).source_pipeline(dataset_name(SOURCE), scope=customer)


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

        return dlt.resource(
            with_table(pages),
            name=name,
            primary_key=table.key,
            write_disposition="merge" if where else "replace",
            columns={**CUSTOMER_COLUMN, **columns(table)},
        )

    return google_ads(
        [
            *(resource(name, table) for name, table in ENTITIES.items()),
            *(resource(name, table, window) for name, table in REPORTS.items()),
        ]
    )


@dlt.source(name=SOURCE, max_table_nesting=0)
def google_ads(resources: list[DltResource]) -> list[DltResource]:
    return resources
