"""Google Search Console for one property, one window of days (ADR 0058).

``windowed()`` is the source's public interface: its manifest, ``TABLES``,
for ``kit.windowed.load``. It imports no orchestrator. ``read`` is one dlt
``rest_api`` config over the Search Console API (``webmasters/v3``) for the
property ``google_search_console.json`` names, read with its read-only
service account.

* **Performance reports** are windowed on ``date``. Each reads the Search
  Analytics ``query`` method for the Pacific days the window touches, since
  Search Console labels its days in America/Los_Angeles, with fresh data
  included (``dataState: all``). dlt pages with ``startRow`` and ``rowLimit``
  until a page is empty, and replaces each day it read: rows merge on the
  property and day (``delete-insert``), so a day read again, as its fresh
  numbers become final, keeps only its latest rows. Search Console revises
  its last two or three days, so a caller rereads the 4 days before today
  (the declaration's ``rerun_days``).

  - ``site_daily``: by country and device. Google's accurate totals.
  - ``page_daily``: by page, country and device, aggregated by page.
  - ``query_daily``: by query, page, country and device. Google leaves out
    anonymized queries and keeps at most 50,000 rows a day, so its sums are
    below ``site_daily``.
  - ``search_appearance_daily``: by search appearance, such as rich results.
    Search Console groups search appearance with no other dimension, so it is
    read one day at a time.

* **Sites and sitemaps** are snapshots: the property with the service
  account's permission level, and its submitted sitemaps, replaced by every
  load that includes them.
"""

from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import date, datetime, timedelta
from functools import partial
from typing import cast
from urllib.parse import quote

import dlt
from dlt.common.data_types.typing import TDataType
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.rest_client.paginators import (
    OffsetPaginator,
    SinglePagePaginator,
)
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig

from analytics_ingestion.google_search_console.source_declaration import (
    SETTINGS as GOOGLE_SEARCH_CONSOLE,
)
from analytics_ingestion.kit.google import GoogleAuth, service_account_credentials
from analytics_ingestion.kit.runtime import dataset_name, target
from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import json_value, text_value
from analytics_ingestion.kit.windowed import (
    Table,
    WindowedSource,
    WindowRead,
    read_days,
)

SOURCE = "google_search_console"
SCOPE = "https://www.googleapis.com/auth/webmasters.readonly"
BASE_URL = "https://www.googleapis.com/webmasters/v3/"
# Search Console's days are Pacific days.
PACIFIC = "America/Los_Angeles"
PAGE_SIZE = 25_000
DAYS = "days"

# Each windowed report: its table, the dimensions it groups by after date,
# and Search Console's aggregation type.
REPORTS: dict[str, tuple[tuple[str, ...], str]] = {
    "site_daily": (("country", "device"), "byProperty"),
    "page_daily": (("page", "country", "device"), "byPage"),
    "query_daily": (("query", "page", "country", "device"), "auto"),
}
APPEARANCE = "search_appearance_daily"
SITES = "sites"
SITEMAPS = "sitemaps"
WINDOWED = (*REPORTS, APPEARANCE)

# Search Console's dimension name for each column.
DIMENSIONS = {
    "country": "country",
    "device": "device",
    "page": "page",
    "query": "query",
    "search_appearance": "searchAppearance",
}
_ABOUT: dict[str, tuple[TDataType, str]] = {
    "site_url": ("text", "The Search Console property, as the settings name it."),
    "date": ("date", "The Pacific-time day Search Console reports."),
    "country": ("text", "The searcher's country, ISO 3166-1 alpha-3, lowercase."),
    "device": ("text", "DESKTOP, MOBILE or TABLET."),
    "page": ("text", "The canonical URL shown in results."),
    "query": ("text", "The search query."),
    "search_appearance": ("text", "The result type, such as a rich result."),
    "clicks": ("bigint", "Clicks from Google Search results."),
    "impressions": ("bigint", "Times a result was shown."),
    "ctr": ("double", "Clicks over impressions, 0 to 1."),
    "position": ("double", "Average topmost position, 1 is first."),
}
METRICS = ("clicks", "impressions", "ctr", "position")
SITEMAP: dict[str, tuple[TDataType, str]] = {
    "site_url": _ABOUT["site_url"],
    "path": ("text", "The sitemap's URL."),
    "type": ("text", "The sitemap's format, such as sitemap or rssFeed."),
    "is_sitemaps_index": ("bool", "Whether it is an index of other sitemaps."),
    "is_pending": ("bool", "Whether Google has yet to process it."),
    "last_submitted": ("timestamp", "When it was last submitted."),
    "last_downloaded": ("timestamp", "When Google last downloaded it."),
    "warnings": ("bigint", "Warnings Google found in it."),
    "errors": ("bigint", "Errors Google found in it."),
    "contents": ("json", "URLs submitted and indexed, by content type."),
}
SITEMAP_KEY = ("site_url", "path")
_DESCRIPTIONS = {
    "site_daily": "Clicks, impressions, CTR and position by day, country and "
    "device: Google's accurate property totals.",
    "page_daily": "Clicks, impressions, CTR and position by day, page, country "
    "and device.",
    "query_daily": "Clicks, impressions, CTR and position by day, query, page, "
    "country and device; anonymized queries are left out.",
    APPEARANCE: "Clicks, impressions, CTR and position by day and search "
    "appearance, such as rich results.",
}


def keys(table: str) -> tuple[str, ...]:
    """The columns that name a row of a windowed table."""
    if table == APPEARANCE:
        return ("site_url", "date", "search_appearance")
    return ("site_url", "date", *REPORTS[table][0])


def column_hints(table: str) -> TTableSchemaColumns:
    """Every column of a windowed table, its key columns not null."""
    names = (*keys(table), *METRICS)
    return columns({name: _ABOUT[name] for name in names}, keys(table))


# The manifest: what this source can load, for any orchestrator.
TABLES = (
    *(Table(name, keys(name), "date", _DESCRIPTIONS[name]) for name in WINDOWED),
    Table(
        SITES,
        ("site_url",),
        None,
        "The property and the service account's permission level on it.",
    ),
    Table(SITEMAPS, SITEMAP_KEY, None, "The property's submitted sitemaps."),
)


def windowed() -> WindowedSource:
    """Search Console behind the ``kit.windowed`` interface; a window's days
    are the Pacific days it touches."""

    def window(env: Mapping[str, str], start: datetime, end: datetime) -> WindowRead:
        return read_days(partial(read, env), start, end, PACIFIC)

    return WindowedSource(SOURCE, TABLES, pipeline, window)


def pipeline(env: Mapping[str, str]) -> Pipeline:
    """The property's pipeline; its state belongs to the property and
    destination."""
    site_url = text_value(GOOGLE_SEARCH_CONSOLE.read(env), "site_url")
    return target(env, SOURCE).source_pipeline(dataset_name(SOURCE), scope=site_url)


def read(env: Mapping[str, str], between: tuple[date, date]) -> DltSource:
    """Every report for the Pacific days ``between``, both included, and the
    property's sites and sitemaps. Settings are checked before any request."""
    settings = GOOGLE_SEARCH_CONSOLE.read(env)
    site_url = text_value(settings, "site_url")
    credentials = service_account_credentials(
        json_value(settings, "service_account"),
        SCOPE,
        f"{SOURCE}.json service_account",
    )
    first, last = between
    site = f"sites/{quote(site_url, safe='')}"
    query = f"{site}/searchAnalytics/query"
    pages = OffsetPaginator(
        limit=PAGE_SIZE,
        offset_body_path="startRow",
        limit_body_path="rowLimit",
        total_path=None,
        stop_after_empty_page=True,
    )

    def report(table: str, dimensions: tuple[str, ...], kind: str) -> EndpointResource:
        body = {
            "startDate": first.isoformat(),
            "endDate": last.isoformat(),
            "dimensions": ["date", *(DIMENSIONS[name] for name in dimensions)],
            "type": "web",
            "aggregationType": kind,
            "dataState": "all",
        }
        return {
            "name": table,
            "endpoint": {
                "path": query,
                "method": "POST",
                "json": body,
                "data_selector": "rows",
                "paginator": pages,
            },
            "processing_steps": [{"map": _row(site_url, ("date", *dimensions))}],
        }

    appearance: EndpointResource = {
        "name": APPEARANCE,
        "endpoint": {
            "path": query,
            "method": "POST",
            "json": {
                "startDate": f"{{resources.{DAYS}.day}}",
                "endDate": f"{{resources.{DAYS}.day}}",
                "dimensions": ["searchAppearance"],
                "type": "web",
                "dataState": "all",
            },
            "data_selector": "rows",
            "paginator": pages,
        },
        "include_from_parent": ["day"],
        "processing_steps": [{"map": _appearance(site_url)}],
    }
    config: RESTAPIConfig = {
        "client": {"base_url": BASE_URL, "auth": GoogleAuth(credentials)},
        "resources": [
            *(report(table, *spec) for table, spec in REPORTS.items()),
            _days(first, last),
            appearance,
            {
                "name": SITES,
                "endpoint": {
                    "path": site,
                    "data_selector": "$",
                    "paginator": SinglePagePaginator(),
                },
            },
            {
                "name": SITEMAPS,
                "endpoint": {
                    "path": f"{site}/sitemaps",
                    "data_selector": "sitemap",
                    "paginator": SinglePagePaginator(),
                },
                "processing_steps": [{"map": _with_site(site_url)}],
            },
        ],
    }
    return google_search_console(rest_api_resources(config))


@dlt.source(name=SOURCE, max_table_nesting=0)
def google_search_console(resources: Sequence[DltResource]) -> Iterator[DltResource]:
    for resource in resources:
        if resource.name in WINDOWED:
            yield resource.apply_hints(
                write_disposition={"disposition": "merge", "strategy": "delete-insert"},
                primary_key=list(keys(resource.name)),
                merge_key=["site_url", "date"],
                columns=column_hints(resource.name),
            )
        elif resource.name == SITEMAPS:
            yield resource.apply_hints(
                write_disposition="replace",
                primary_key=list(SITEMAP_KEY),
                columns=columns(SITEMAP, SITEMAP_KEY),
            )
        elif resource.name == SITES:
            yield resource.apply_hints(write_disposition="replace")


def _days(first: date, last: date) -> DltResource:
    """One item per Pacific day, which the search appearance report reads
    one at a time. It loads no table of its own."""

    @dlt.resource(name=DAYS, selected=False)
    def days() -> Iterator[list[dict[str, str]]]:
        # One page of items, as a rest_api parent yields them.
        count = (last - first).days + 1
        yield [{"day": (first + timedelta(days=n)).isoformat()} for n in range(count)]

    return days()


Row = Callable[[Mapping[str, object]], dict[str, object]]


def _row(site_url: str, names: tuple[str, ...]) -> Row:
    def row(record: Mapping[str, object]) -> dict[str, object]:
        values = cast(list[str], record["keys"])
        return {
            "site_url": site_url,
            **dict(zip(names, values, strict=True)),
            **_metrics(record),
        }

    return row


def _with_site(site_url: str) -> Row:
    def row(record: Mapping[str, object]) -> dict[str, object]:
        return {"site_url": site_url, **record}

    return row


def _appearance(site_url: str) -> Row:
    def row(record: Mapping[str, object]) -> dict[str, object]:
        (appearance,) = cast(list[str], record["keys"])
        return {
            "site_url": site_url,
            "date": record[f"_{DAYS}_day"],
            "search_appearance": appearance,
            **_metrics(record),
        }

    return row


def _metrics(record: Mapping[str, object]) -> dict[str, object]:
    return {
        "clicks": round(cast(float, record["clicks"])),
        "impressions": round(cast(float, record["impressions"])),
        "ctr": record["ctr"],
        "position": record["position"],
    }
