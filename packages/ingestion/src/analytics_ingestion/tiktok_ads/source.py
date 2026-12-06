"""TikTok Ads for one advertiser account, one window of report days (ADR 0058).

``windowed(time_zone)`` is the source's public interface: its manifest,
``TABLES``, for ``kit.windowed.load``. It imports no orchestrator.

Contract: TikTok API for Business v1.3, authorized by a long-term advertiser
access token, which does not expire until the advertiser revokes it. It uses
dlt's REST client rather than the declarative REST API source because a window
splits into report chunks and errors arrive in the response body.

TikTok leaves deleted campaigns, ad groups and ads out of both entity lists
and reports unless asked, so every request asks for all statuses.

* ``campaigns``, ``ad_groups`` and ``ads`` are snapshot tables: a load reads
  each in full, deleted ones included, and replaces it.
* ``ad_daily_report`` is the basic ad-level report by day, windowed on
  ``stat_time_day``, a day in the advertiser account's time zone. A window
  ``[start, end)`` reads every day it touches in ``time_zone``, the caller's
  reporting time zone, which should be the account's. Rows merge on ad ID and
  day, deleted ads' delivery included, so reading a day again replaces it.
  TikTok keeps updating attributed conversions for days afterwards, so a
  caller rereads the 7 days before today (the declaration's
  ``rerun_days``). Requests span at most
  ``CHUNK_DAYS`` days, TikTok's limit for daily reports. A row TikTok stops
  returning is not removed.

TikTok reports most errors with HTTP 200 and a nonzero ``code`` in the body,
including rate limits; those fail the load. dlt's session retries HTTP rate
limits and server errors. Only the fields below are kept, all as source text.
"""

import json
from collections.abc import Callable, Iterator, Mapping
from datetime import date, datetime, timedelta
from functools import partial
from typing import cast
from urllib.parse import urlsplit

import dlt
import requests
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.helpers.rest_client.paginators import PageNumberPaginator
from dlt.sources.helpers.rest_client.typing import Hooks

from analytics_ingestion.kit.runtime import dataset_name, target
from analytics_ingestion.kit.schema import text_columns, with_table
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.kit.windowed import (
    Table,
    WindowedSource,
    WindowRead,
    read_days,
)
from analytics_ingestion.tiktok_ads.source_declaration import SETTINGS as TIKTOK_ADS

SOURCE = "tiktok_ads"
BASE_URL = "https://business-api.tiktok.com/open_api/v1.3/"
PAGE_SIZE = 1000
CHUNK_DAYS = 30
REPORT = "ad_daily_report"
# Entity lists and the ad report include deleted objects only when asked.
ALL_ENTITIES = json.dumps({"primary_status": "STATUS_ALL"})
ALL_ADS = json.dumps(
    [{"field_name": "ad_status", "filter_type": "IN", "filter_value": '["STATUS_ALL"]'}]
)
ENTITY_FIELDS: dict[str, dict[str, str]] = {
    "campaigns": {
        "campaign_id": "TikTok campaign identity; merge key.",
        "advertiser_id": "Advertiser account that owns the campaign.",
        "campaign_name": "Campaign name at extraction.",
        "objective_type": "Advertising objective, such as WEB_CONVERSIONS.",
        "budget_mode": "Budget type, such as BUDGET_MODE_DAY or BUDGET_MODE_INFINITE.",
        "budget": "Campaign budget in the account currency, as source text.",
        "operation_status": "Status the advertiser set: ENABLE, DISABLE or DELETE.",
        "secondary_status": "Delivery status TikTok reports for the campaign.",
        "create_time": "Creation time text, in UTC.",
        "modify_time": "Last modification time text, in UTC.",
    },
    "ad_groups": {
        "adgroup_id": "TikTok ad group identity; merge key.",
        "campaign_id": "Campaign that contains the ad group.",
        "advertiser_id": "Advertiser account that owns the ad group.",
        "adgroup_name": "Ad group name at extraction.",
        "placement_type": "Placement selection, automatic or chosen by hand.",
        "optimization_goal": "Event the ad group optimizes delivery for.",
        "billing_event": "Event the advertiser is charged for, such as CPM.",
        "bid_type": "Bidding strategy.",
        "bid_price": "Bid in the account currency, as source text.",
        "budget_mode": "Budget type, such as BUDGET_MODE_DAY or BUDGET_MODE_TOTAL.",
        "budget": "Ad group budget in the account currency, as source text.",
        "schedule_type": "Whether the ad group runs continuously or between dates.",
        "schedule_start_time": "Delivery start time text, in UTC.",
        "schedule_end_time": "Delivery end time text, in UTC.",
        "operation_status": "Status the advertiser set: ENABLE, DISABLE or DELETE.",
        "secondary_status": "Delivery status TikTok reports for the ad group.",
        "create_time": "Creation time text, in UTC.",
        "modify_time": "Last modification time text, in UTC.",
    },
    "ads": {
        "ad_id": "TikTok ad identity; merge key.",
        "adgroup_id": "Ad group that contains the ad.",
        "campaign_id": "Campaign that contains the ad.",
        "advertiser_id": "Advertiser account that owns the ad.",
        "ad_name": "Ad name at extraction.",
        "ad_format": "Creative format, such as SINGLE_VIDEO.",
        "ad_text": "Caption shown with the ad.",
        "call_to_action": "Call-to-action button text code.",
        "landing_page_url": "Destination URL the ad links to.",
        "video_id": "TikTok video identity used by the ad, if any.",
        "identity_id": "Identity (account) the ad is posted as.",
        "operation_status": "Status the advertiser set: ENABLE, DISABLE or DELETE.",
        "secondary_status": "Delivery status TikTok reports for the ad.",
        "create_time": "Creation time text, in UTC.",
        "modify_time": "Last modification time text, in UTC.",
    },
}
ENTITY_PATHS = {
    "campaigns": "campaign/get/",
    "ad_groups": "adgroup/get/",
    "ads": "ad/get/",
}
ENTITY_KEYS = {"campaigns": "campaign_id", "ad_groups": "adgroup_id", "ads": "ad_id"}
ENTITY_DESCRIPTIONS = {
    "campaigns": "TikTok campaigns, deleted ones included, read in full by each load.",
    "ad_groups": "TikTok ad groups, deleted ones included, read in full by each load.",
    "ads": "TikTok ads, deleted ones included, read in full by each load.",
}

REPORT_DIMENSIONS: dict[str, str] = {
    "ad_id": "Ad the metrics belong to; part of the merge key.",
    "stat_time_day": (
        "Day text in the advertiser account's time zone; part of the merge key."
    ),
}
REPORT_METRICS: dict[str, str] = {
    "spend": "Amount spent that day in the account currency, as source text.",
    "impressions": "Times the ad was shown that day, as source text.",
    "clicks": "Destination clicks that day, as source text.",
    "reach": (
        "Unique users who saw the ad that day, as source text; not additive "
        "across days."
    ),
    "conversion": "Conversions for the ad group's optimization event, as source text.",
    "complete_payment": "Purchase events attributed to the ad, as source text.",
    "video_play_actions": "Video plays that day, as source text.",
    "video_views_p100": "Video plays to completion that day, as source text.",
    "likes": "Likes on the ad that day, as source text.",
    "comments": "Comments on the ad that day, as source text.",
    "shares": "Shares of the ad that day, as source text.",
}
REPORT_FIELDS = {
    "advertiser_id": "Advertiser account the report was read for.",
    **REPORT_DIMENSIONS,
    **REPORT_METRICS,
}
# Reads one endpoint's pages for the advertiser: (path, params) -> pages of rows.
Pages = Callable[[str, dict[str, object]], Iterator[list[dict[str, object]]]]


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
        Table(name, (ENTITY_KEYS[name],), None, ENTITY_DESCRIPTIONS[name])
        for name in ENTITY_FIELDS
    ),
    Table(
        REPORT,
        ("ad_id", "stat_time_day"),
        "stat_time_day",
        "TikTok basic ad report by advertiser day, deleted ads included, merged "
        "on ad_id and stat_time_day.",
    ),
)


def windowed(time_zone: str) -> WindowedSource:
    """TikTok Ads behind the ``kit.windowed`` interface; a window's days are
    the days it touches in ``time_zone``."""

    def window(env: Mapping[str, str], start: datetime, end: datetime) -> WindowRead:
        return read_days(partial(read, env), start, end, time_zone)

    return WindowedSource(SOURCE, TABLES, pipeline, window)


def pipeline(env: Mapping[str, str]) -> Pipeline:
    """The advertiser's pipeline; its state belongs to the account and
    destination."""
    advertiser = text_value(TIKTOK_ADS.read(env), "advertiser_id")
    return target(env, SOURCE).source_pipeline(dataset_name(SOURCE), scope=advertiser)


def read(env: Mapping[str, str], between: tuple[date, date]) -> DltSource:
    """Every entity in full, and the report's days ``between``, both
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
        data_selector="data.list",
    )
    hooks: Hooks = {"response": [check]}

    def pages(
        path: str, params: dict[str, object]
    ) -> Iterator[list[dict[str, object]]]:
        query = {"advertiser_id": advertiser, "page_size": PAGE_SIZE, **params}
        for page in client.paginate(path, params=query, hooks=hooks):
            yield cast(list[dict[str, object]], page)

    def report() -> Iterator[list[dict[str, object]]]:
        for first, last in chunks(between):
            params: dict[str, object] = {
                "report_type": "BASIC",
                "data_level": "AUCTION_AD",
                "dimensions": json.dumps(list(REPORT_DIMENSIONS)),
                "metrics": json.dumps(list(REPORT_METRICS)),
                "filtering": ALL_ADS,
                "start_date": first.isoformat(),
                "end_date": last.isoformat(),
            }
            for page in pages("report/integrated/get/", params):
                yield [
                    {
                        "advertiser_id": advertiser,
                        **{d: _part(row, "dimensions", d) for d in REPORT_DIMENSIONS},
                        **{m: _part(row, "metrics", m) for m in REPORT_METRICS},
                    }
                    for row in page
                ]

    return tiktok_ads(
        [
            *(_entity(name, pages) for name in ENTITY_FIELDS),
            dlt.resource(
                with_table(report),
                name=REPORT,
                primary_key=("ad_id", "stat_time_day"),
                write_disposition="merge",
                columns=text_columns(REPORT_FIELDS, ("ad_id", "stat_time_day")),
            ),
        ]
    )


def chunks(between: tuple[date, date]) -> Iterator[tuple[date, date]]:
    """``between`` cut into spans of at most ``CHUNK_DAYS`` days, both ends
    included, oldest first."""
    first, last = between
    while first <= last:
        end = min(last, first + timedelta(days=CHUNK_DAYS - 1))
        yield first, end
        first = end + timedelta(days=1)


@dlt.source(name=SOURCE, max_table_nesting=0)
def tiktok_ads(resources: list[DltResource]) -> list[DltResource]:
    return resources


def _entity(name: str, pages: Pages) -> DltResource:
    """One entity list, read in full with every status."""
    fields = ENTITY_FIELDS[name]

    def rows() -> Iterator[list[dict[str, object]]]:
        for page in pages(ENTITY_PATHS[name], {"filtering": ALL_ENTITIES}):
            yield [{field: row.get(field) for field in fields} for row in page]

    return dlt.resource(
        with_table(rows),
        name=name,
        primary_key=ENTITY_KEYS[name],
        write_disposition="replace",
        columns=text_columns(fields, (ENTITY_KEYS[name],)),
    )


def _part(row: Mapping[str, object], group: str, name: str) -> object:
    values = row.get(group)
    return (
        cast(Mapping[str, object], values).get(name)
        if isinstance(values, dict)
        else None
    )
