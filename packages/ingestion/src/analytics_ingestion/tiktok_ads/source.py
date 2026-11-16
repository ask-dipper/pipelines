"""TikTok Ads through dlt's REST client, for one advertiser account.

Contract: TikTok API for Business v1.3, authorized by a long-term advertiser
access token, which does not expire until the advertiser revokes it. It uses
dlt's REST client rather than the declarative REST API source because the
report window comes from resource state, splits into chunks, and errors arrive
in the response body.

TikTok leaves deleted campaigns, ad groups and ads out of both entity lists
and reports unless asked, so every request asks for all statuses.

* ``campaigns``, ``ad_groups`` and ``ads`` are read in full on every run,
  deleted ones included, and merge on their TikTok ID. Nothing is deleted.
* ``ad_daily_report`` is the basic ad-level report by day, merged on ad ID and
  day, including deleted ads' delivery. Days are in the advertiser account's
  time zone; "today" is the day in client.yaml's ``reporting_time_zone``.
  TikTok keeps updating attributed conversions for days afterwards, so every
  run re-reads the ``LOOKBACK_DAYS`` days before the last day it covered
  (``kit.window``). The first run starts at the day of ``schedule.start`` in
  client.yaml, or ``LOOKBACK_DAYS`` days back without a schedule, and no run
  reads before it. After missed runs the next run catches up from the last
  covered day, at most ``MAX_DAYS`` per run. Requests span at most ``CHUNK``
  days, TikTok's limit for daily reports. A row TikTok stops returning is not
  removed.

TikTok reports most errors with HTTP 200 and a nonzero ``code`` in the body,
including rate limits; those fail the run, and the next run repeats the
window. Only the fields below are kept, all as source text.
"""

import json
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from typing import cast
from urllib.parse import urlsplit

import dlt
import requests
from analytics_client_config import load
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.extract.resource import DltResource
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.helpers.rest_client.paginators import PageNumberPaginator
from dlt.sources.helpers.rest_client.typing import Hooks

from analytics_ingestion.client import not_listed
from analytics_ingestion.kit.dagster import Metadata
from analytics_ingestion.kit.runtime import read_settings, target, text
from analytics_ingestion.kit.window import COVERED, local_day, reread_window
from analytics_ingestion.kit.writes import open_writes

SOURCE = "tiktok_ads"
DATASET = "raw_tiktok_ads"
BASE_URL = "https://business-api.tiktok.com/open_api/v1.3/"
PAGE_SIZE = 1000
LOOKBACK_DAYS = 7
CHUNK = timedelta(days=30)
MAX_DAYS = 180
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
    "campaigns": "TikTok campaigns, read in full each run and merged on campaign_id.",
    "ad_groups": "TikTok ad groups, read in full each run and merged on adgroup_id.",
    "ads": "TikTok ads, read in full each run and merged on ad_id.",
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


class TikTokError(RuntimeError):
    """TikTok answered with a nonzero ``code``; the message names the request."""


def columns(fields: Mapping[str, str], keys: tuple[str, ...]) -> TTableSchemaColumns:
    return {
        name: {"data_type": "text", "nullable": name not in keys, "description": text_}
        for name, text_ in fields.items()
    }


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


def windows(start: date, end: date) -> Iterator[tuple[date, date]]:
    """Inclusive day ranges of at most ``CHUNK`` days covering ``start``..``end``."""
    while start <= end:
        stop = min(start + CHUNK - timedelta(days=1), end)
        yield start, stop
        start = stop + timedelta(days=1)


def load_tiktok_ads(
    env: Mapping[str, str],
    *,
    session: requests.Session | None = None,
    now: datetime | None = None,
) -> Metadata:
    """One run: every entity plus the report window; tests supply ``session``."""
    destination = target(env, SOURCE)
    settings = read_settings(env, SOURCE)
    token = text(settings, SOURCE, "access_token")
    advertiser = text(settings, SOURCE, "advertiser_id")
    if not advertiser.isdigit():
        raise ValueError(f"{SOURCE}.json advertiser_id must be a numeric string")
    config = load(env)
    options = config.sources.tiktok_ads
    if options is None:
        raise ValueError(not_listed(SOURCE, env))
    zone = config.reporting_time_zone
    today = local_day(now or datetime.now(UTC), zone)
    first = (
        None if options.schedule is None else local_day(options.schedule.start, zone)
    )
    client = RESTClient(
        base_url=BASE_URL,
        headers={"Access-Token": token},
        paginator=PageNumberPaginator(
            base_page=1, page_param="page", total_path="data.page_info.total_page"
        ),
        data_selector="data.list",
        # Live runs keep dlt's default session, which retries and times out.
        session=cast(requests.Session, session),  # pyright: ignore[reportArgumentType]
    )
    hooks: Hooks = {"response": [check]}

    def pages(
        path: str, params: dict[str, object]
    ) -> Iterator[list[dict[str, object]]]:
        query = {"advertiser_id": advertiser, "page_size": PAGE_SIZE, **params}
        for page in client.paginate(path, params=query, hooks=hooks):
            yield cast(list[dict[str, object]], page)

    def entity(name: str) -> DltResource:
        fields = ENTITY_FIELDS[name]

        def rows() -> Iterator[list[dict[str, object]]]:
            for page in pages(ENTITY_PATHS[name], {"filtering": ALL_ENTITIES}):
                yield [{field: row.get(field) for field in fields} for row in page]

        return described(
            dlt.resource(
                rows,
                name=name,
                primary_key=ENTITY_KEYS[name],
                write_disposition="merge",
                columns=columns(fields, (ENTITY_KEYS[name],)),
            ),
            ENTITY_DESCRIPTIONS[name],
        )

    window: dict[str, str] = {}

    def report() -> Iterator[list[dict[str, object]]]:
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
            return  # schedule.start is in the future; nothing is covered yet.
        start, end = days
        window.update(start=start.isoformat(), end=end.isoformat())
        for chunk_start, chunk_end in windows(start, end):
            params: dict[str, object] = {
                "report_type": "BASIC",
                "data_level": "AUCTION_AD",
                "dimensions": json.dumps(list(REPORT_DIMENSIONS)),
                "metrics": json.dumps(list(REPORT_METRICS)),
                "filtering": ALL_ADS,
                "start_date": chunk_start.isoformat(),
                "end_date": chunk_end.isoformat(),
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
        # State loads with the package, so a failed run repeats the window.
        state[COVERED] = end.isoformat()

    resources = [
        *(entity(name) for name in ENTITY_FIELDS),
        described(
            dlt.resource(
                report,
                name="ad_daily_report",
                primary_key=("ad_id", "stat_time_day"),
                write_disposition="merge",
                columns=columns(REPORT_FIELDS, ("ad_id", "stat_time_day")),
            ),
            "TikTok basic ad report by advertiser day; recent days are re-read "
            "each run and merged on ad_id and stat_time_day.",
        ),
    ]
    pipeline = destination.pipeline("tiktok_ads", DATASET)
    writes = open_writes(pipeline)
    info = writes.run(resources)
    trace = pipeline.last_trace
    normalized = trace.last_normalize_info if trace else None
    counts = normalized.row_counts if normalized else {}
    return {
        **{
            f"{name}_rows": counts.get(name, 0)
            for name in (*ENTITY_FIELDS, "ad_daily_report")
        },
        "report_start": window.get("start", ""),
        "report_end": window.get("end", ""),
        "load_ids": list(info.loads_ids),
    }


def described(resource: DltResource, description: str) -> DltResource:
    resource.apply_hints(additional_table_hints={"description": description})
    return resource


def _part(row: Mapping[str, object], group: str, name: str) -> object:
    values = row.get(group)
    return (
        cast(Mapping[str, object], values).get(name)
        if isinstance(values, dict)
        else None
    )
