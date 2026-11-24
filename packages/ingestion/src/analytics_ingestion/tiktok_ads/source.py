"""TikTok Ads through dlt's REST client, for one advertiser account.

Contract: TikTok API for Business v1.3, authorized by a long-term advertiser
access token, which does not expire until the advertiser revokes it. It uses
dlt's REST client rather than the declarative REST API source because the
report window comes from saved state, splits into chunks, and errors arrive
in the response body.

TikTok leaves deleted campaigns, ad groups and ads out of both entity lists
and reports unless asked, so every request asks for all statuses.

* ``LISTINGS`` are read in full on every run and merge on their TikTok ID:
  campaigns, ad groups and ads (deleted ones included), the creative library's
  videos and images, the identities ads post as, and the TikTok posts the
  account may promote as Spark Ads. Nothing is deleted. An ad's image IDs load
  as the child table ``ads__image_ids``.
* ``REPORTS`` are ad-level reports by day, merged on their dimensions and
  including deleted ads' delivery: the basic report, with video engagement,
  and audience reports by age and gender, device platform, and placement.
  Every report in a run reads the same days. Days are in the advertiser
  account's time zone; "today" is the day in client.yaml's
  ``reporting_time_zone``. A run given ``start`` and ``end`` reads just those
  days and moves no saved state. Otherwise, since TikTok keeps
  updating attributed conversions for days afterwards, it re-reads the
  ``LOOKBACK_DAYS`` days before the last day it covered (``kit.window``). The
  first run starts at the day of ``schedule.start`` in client.yaml, or
  ``LOOKBACK_DAYS`` days back without a schedule, and no run reads before it.
  After missed runs the next run catches up from the last covered day, at most
  ``MAX_DAYS`` per run. Requests span at most ``CHUNK_DAYS`` days, TikTok's
  limit for daily reports. A row TikTok stops returning is not removed.

TikTok reports most errors with HTTP 200 and a nonzero ``code`` in the body,
including rate limits; those fail the run, and the next run repeats the
window. Only the fields below are kept, all as source text.
"""

from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime
from typing import cast
from urllib.parse import urlsplit

import dlt
import requests
from analytics_client_config import load
from dlt.extract.hints import make_hints
from dlt.extract.resource import DltResource
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.helpers.rest_client.paginators import PageNumberPaginator
from dlt.sources.helpers.rest_client.typing import Hooks

from analytics_ingestion.client import not_listed
from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.dagster import Metadata
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.schema import text_columns, with_table
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.kit.tables import ensure_nested_tables
from analytics_ingestion.kit.window import (
    DayRequest,
    Days,
    Reread,
    covered_day,
    covered_through,
    local_day,
    split_days,
    window_metadata,
)
from analytics_ingestion.kit.writes import open_writes, row_counts
from analytics_ingestion.settings_forms import TIKTOK_ADS
from analytics_ingestion.tiktok_ads.listings import (
    LIST,
    LISTINGS,
    PAGE_SIZE,
)
from analytics_ingestion.tiktok_ads.reports import REPORTS

SOURCE = "tiktok_ads"
DATASET = "raw_tiktok_ads"
BASE_URL = "https://business-api.tiktok.com/open_api/v1.3/"
LOOKBACK_DAYS = 7
CHUNK_DAYS = 30
MAX_DAYS = 180
REREAD = Reread(lookback=LOOKBACK_DAYS, max_days=MAX_DAYS)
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


def load_tiktok_ads(
    env: Mapping[str, str],
    request: DayRequest | None = None,
    *,
    session: requests.Session | None = None,
    now: datetime | None = None,
) -> Metadata:
    """One run: every listing plus each report over the same days, recent or
    the ``request``; tests supply ``session``."""
    destination = target(env, SOURCE)
    settings = TIKTOK_ADS.read(env)
    token = text_value(settings, "access_token")
    advertiser = text_value(settings, "advertiser_id")
    config = load(env)
    options = config.sources.tiktok_ads
    if options is None:
        raise ValueError(not_listed(SOURCE, env))
    zone = config.reporting_time_zone
    started = now or datetime.now(UTC)
    today = local_day(started, zone)
    first = (
        None if options.schedule is None else local_day(options.schedule.start, zone)
    )
    client = RESTClient(
        base_url=BASE_URL,
        headers={"Access-Token": token},
        paginator=PageNumberPaginator(
            base_page=1, page_param="page", total_path="data.page_info.total_page"
        ),
        # Live runs keep dlt's default session, which retries and times out.
        session=cast(requests.Session, session),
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

    # Every report reads the same days: the first to start decides them from
    # the saved state, before any report saves the new end.
    window: dict[str, Days | None] = {}

    def days() -> Days | None:
        if "days" not in window:
            covered = covered_through(dlt.current.source_state(), SOURCE)
            window["days"] = REREAD.days(request, first, covered, today)
        return window["days"]

    resources = [
        *(_listing(name, pages) for name in LISTINGS),
        *(_report(name, pages, days, advertiser) for name in REPORTS),
    ]
    pipeline = destination.source_pipeline(DATASET, scope=advertiser)
    writes = open_writes(pipeline)
    info = writes.run(resources)
    # dlt creates a child table only once a row needs it.
    ensure_nested_tables(
        pipeline,
        {
            f"{name}__{child}": [("value", "text")]
            for name, listing in LISTINGS.items()
            for child in listing.lists
        },
    )
    read = window.get("days")
    coverage.publish_days(pipeline, SOURCE, covered_day(read), zone, started=started)
    counts = row_counts(pipeline)
    return {
        **{f"{name}_rows": counts.get(name, 0) for name in (*LISTINGS, *REPORTS)},
        **window_metadata(read),
        "load_ids": list(info.loads_ids),
    }


def _report(
    name: str, pages: Pages, days: Callable[[], Days | None], advertiser: str
) -> DltResource:
    """One report over the run's days, in chunks TikTok accepts."""
    spec = REPORTS[name]

    def rows() -> Iterator[list[dict[str, object]]]:
        read = days()
        if read is None:
            return  # schedule.start is in the future; nothing is covered.
        for start, end in split_days(read.start, read.end, CHUNK_DAYS):
            params = spec.params(start, end)
            for page in pages("report/integrated/get/", params, PAGE_SIZE, LIST):
                yield [spec.row(advertiser, found) for found in page]
        # State loads with the package, so a failed run repeats the window.
        read.save(dlt.current.source_state())

    return described(
        dlt.resource(
            with_table(rows),
            name=name,
            primary_key=spec.key,
            write_disposition="merge",
            columns=text_columns(spec.fields, spec.key),
        ),
        spec.description,
    )


def _listing(name: str, pages: Pages) -> DltResource:
    """One list endpoint, read in full."""
    listing = LISTINGS[name]

    def rows() -> Iterator[list[dict[str, object]]]:
        for page in pages(
            listing.path, listing.params, listing.page_size, listing.selector
        ):
            yield [listing.row(row) for row in page]

    return described(
        dlt.resource(
            with_table(rows),
            name=name,
            primary_key=listing.key,
            write_disposition="merge",
            columns=text_columns(listing.fields, (listing.key,)),
            nested_hints={
                child: make_hints(
                    columns=text_columns({"value": about}),
                    additional_table_hints={"description": about},
                )
                for child, about in listing.lists.items()
            },
        ),
        listing.description,
    )


def described(resource: DltResource, description: str) -> DltResource:
    resource.apply_hints(additional_table_hints={"description": description})
    return resource
