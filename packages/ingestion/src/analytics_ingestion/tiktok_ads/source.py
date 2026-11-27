"""TikTok Ads for one advertiser account, one window of report days (ADR 0058).

``windowed(time_zone)`` is the source's public interface: its manifest,
``TABLES``, for ``kit.windowed.load``. It imports no orchestrator.

Contract: TikTok API for Business v1.3, authorized by a long-term advertiser
access token, which does not expire until the advertiser revokes it. It uses
dlt's REST client rather than the declarative REST API source because a window
splits into report chunks and errors arrive in the response body.

TikTok leaves deleted campaigns, ad groups and ads out of both entity lists
and reports unless asked, so every request asks for all statuses.

* ``LISTINGS`` are snapshot tables, each read in full and replaced by every
  load: campaigns, ad groups and ads (deleted ones included), the creative
  library's videos and images, the identities ads post as, and the TikTok
  posts the account may promote as Spark Ads. An ad's image IDs land in the
  nested table ``ads__image_ids``.
* ``REPORTS`` are ad-level reports windowed on their time: the basic report
  by day, with video engagement, the same by hour, and audience reports by
  day split by age and gender, device platform, and placement. A window
  ``[start, end)`` reads every day it touches in ``time_zone``, the caller's
  reporting time zone, which should be the account's; days and hours are in
  the account's time zone. Rows merge on their dimensions, deleted ads'
  delivery included, so reading a day again replaces it. TikTok keeps
  updating attributed conversions for days afterwards, so a caller rereads
  the ``LATE_DAYS`` before today. A request spans at most ``CHUNK_DAYS``
  days, TikTok's limit for daily reports, or one day for the hourly report.
  A row TikTok stops returning is not removed.

TikTok reports most errors with HTTP 200 and a nonzero ``code`` in the body,
including rate limits; those fail the load. dlt's session retries HTTP rate
limits and server errors. Only the fields below are kept, all as source text.
"""

from collections.abc import Callable, Iterator, Mapping
from datetime import date, datetime, timedelta
from typing import cast
from urllib.parse import urlsplit

import dlt
import requests
from dlt.extract.hints import make_hints
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.helpers.rest_client.paginators import PageNumberPaginator
from dlt.sources.helpers.rest_client.typing import Hooks

from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.schema import text_columns, with_table
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.kit.windowed import Table, WindowedSource, local_days
from analytics_ingestion.settings_forms import TIKTOK_ADS
from analytics_ingestion.tiktok_ads.listings import LIST, LISTINGS, PAGE_SIZE
from analytics_ingestion.tiktok_ads.reports import REPORTS, Report

SOURCE = "tiktok_ads"
DATASET = "raw_tiktok_ads"
BASE_URL = "https://business-api.tiktok.com/open_api/v1.3/"
# How far back TikTok still updates attributed conversions.
LATE_DAYS = 7
CHUNK_DAYS = 30
REPORT = "ad_daily_report"
# Reads one endpoint's pages for the advertiser:
# (path, params, page size, data selector) -> pages of rows.
Pages = Callable[
    [str, Mapping[str, object], int, str], Iterator[list[dict[str, object]]]
]


class TikTokError(RuntimeError):
    """TikTok answered with a nonzero ``code``; the message names the request."""


def check(response: requests.Response, *_: object, **__: object) -> None:
    """Raise on TikTok's in-body errors; messages never include the token."""
    response.raise_for_status()
    body = cast(object, response.json())
    values = cast(dict[str, object], body) if isinstance(body, dict) else {}
    code = values.get("code")
    if code != 0:
        message = values.get("message")
        path = urlsplit(response.url).path
        raise TikTokError(f"TikTok {path} returned code {code}: {message}")


# The manifest: what this source can load, for any orchestrator.
TABLES = (
    *(
        Table(
            name,
            (listing.key,),
            None,
            listing.description,
            nested={f"{name}__{child}": [("value", "text")] for child in listing.lists},
        )
        for name, listing in LISTINGS.items()
    ),
    *(
        Table(name, report.key, report.window_field, report.description)
        for name, report in REPORTS.items()
    ),
)


def windowed(time_zone: str) -> WindowedSource:
    """TikTok Ads behind the ``kit.windowed`` interface; a window's days are
    the days it touches in ``time_zone``."""

    def window(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        return read(env, local_days(start, end, time_zone))

    return WindowedSource(SOURCE, TABLES, pipeline, window)


def pipeline(env: Mapping[str, str]) -> Pipeline:
    """The advertiser's pipeline; its state belongs to the account and
    destination."""
    advertiser = text_value(TIKTOK_ADS.read(env), "advertiser_id")
    return target(env, SOURCE).source_pipeline(DATASET, scope=advertiser)


def read(env: Mapping[str, str], between: tuple[date, date]) -> DltSource:
    """Every listing in full, and each report's days ``between``, both
    included. Settings are checked before any request."""
    settings = TIKTOK_ADS.read(env)
    token = text_value(settings, "access_token")
    advertiser = text_value(settings, "advertiser_id")
    client = RESTClient(
        base_url=BASE_URL,
        headers={"Access-Token": token},
        paginator=PageNumberPaginator(
            base_page=1, page_param="page", total_path="data.page_info.total_page"
        ),
    )
    hooks: Hooks = {"response": [check]}

    def pages(
        path: str, params: Mapping[str, object], page_size: int, selector: str
    ) -> Iterator[list[dict[str, object]]]:
        query = {"advertiser_id": advertiser, "page_size": page_size, **params}
        for page in client.paginate(
            path, params=query, hooks=hooks, data_selector=selector
        ):
            yield cast(list[dict[str, object]], page)

    return tiktok_ads(
        [
            *(_listing(name, pages) for name in LISTINGS),
            *(
                _report(name, report, pages, (advertiser, between))
                for name, report in REPORTS.items()
            ),
        ]
    )


def chunks(
    between: tuple[date, date], days: int = CHUNK_DAYS
) -> Iterator[tuple[date, date]]:
    """``between`` cut into spans of at most ``days`` days, both ends
    included, oldest first."""
    first, last = between
    while first <= last:
        end = min(last, first + timedelta(days=days - 1))
        yield first, end
        first = end + timedelta(days=1)


@dlt.source(name=SOURCE, max_table_nesting=1)
def tiktok_ads(resources: list[DltResource]) -> list[DltResource]:
    return resources


def _report(
    name: str, report: Report, pages: Pages, read: tuple[str, tuple[date, date]]
) -> DltResource:
    """One report for the advertiser's days, in chunks TikTok accepts."""
    advertiser, between = read

    def rows() -> Iterator[list[dict[str, object]]]:
        for first, last in chunks(between, report.chunk_days):
            params = report.params(first, last)
            for page in pages("report/integrated/get/", params, PAGE_SIZE, LIST):
                yield [report.row(advertiser, found) for found in page]

    return dlt.resource(
        with_table(rows),
        name=name,
        primary_key=report.key,
        write_disposition="merge",
        columns=text_columns(report.fields, report.key),
    )


def _listing(name: str, pages: Pages) -> DltResource:
    """One list endpoint, read in full and replaced."""
    listing = LISTINGS[name]

    def rows() -> Iterator[list[dict[str, object]]]:
        for page in pages(
            listing.path, listing.params, listing.page_size, listing.selector
        ):
            yield [listing.row(row) for row in page]

    return dlt.resource(
        with_table(rows),
        name=name,
        primary_key=listing.key,
        write_disposition="replace",
        columns=text_columns(listing.fields, (listing.key,)),
        nested_hints={
            child: make_hints(
                columns=text_columns({"value": about}),
                additional_table_hints={"description": about},
            )
            for child, about in listing.lists.items()
        },
    )
