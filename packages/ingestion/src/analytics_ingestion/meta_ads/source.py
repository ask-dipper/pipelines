"""Meta Ads through the Marketing API (Graph API v27.0), read with dlt's REST client.

Contract: one ad account from ``meta_ads.json``. Each run reads the account,
and every campaign, ad set, ad and ad creative, including archived and deleted
ones; each table merges on ``id``. Daily ad-level insights merge on
(``ad_id``, ``date_start``); conversions, their values and their costs land in
child tables, one row per action type, with one column per attribution window.

Insights window: the first run starts at ``history_start``, the date of
client.yaml's ``schedule.start``, or 28 days back without a schedule. Each
later run starts the day after the last loaded day, or 28 days back from the
account's today if that is earlier, because Meta revises conversions after the
fact. A run reads at most 90 days, so a long history loads over several runs.
The last loaded day lives in dlt state and advances only with a committed load,
so a failed run never skips days. Dates are in the ad account's time zone and
money is in the ad account's currency. Nothing is deleted.

Meta reports throttling as HTTP 400, which dlt does not retry. A throttled run
fails with Meta's message, and the next run resumes from the last loaded day.
"""

import hashlib
import json
import re
from collections.abc import Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from typing import cast
from zoneinfo import ZoneInfo

import dlt
import requests
from dlt.common.data_types.typing import TDataType
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.extract.hints import make_hints
from dlt.extract.resource import DltResource
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.auth import BearerTokenAuth
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator

from analytics_ingestion.kit.dagster import Metadata
from analytics_ingestion.kit.runtime import read_settings, target, text
from analytics_ingestion.kit.writes import open_writes

SOURCE = "meta_ads"
DATASET = "raw_meta_ads"
API = "https://graph.facebook.com/v27.0/"
PAGE_SIZE = 500
REREAD = timedelta(days=28)
MAX_WINDOW = timedelta(days=90)
# Meta keeps about 37 months of insights and rejects older start dates.
RETENTION = timedelta(days=1080)
# Meta stopped returning the 7d_view and 28d_view windows on 2026-01-12.
WINDOWS = {"1d_click": "click_1d", "7d_click": "click_7d", "1d_view": "view_1d"}
# Meta's throttling error codes; the request may succeed later.
THROTTLED = {4, 17, 32, 613, *range(80000, 80015)}

CAMPAIGN_STATUSES = [
    "ACTIVE",
    "PAUSED",
    "DELETED",
    "ARCHIVED",
    "IN_PROCESS",
    "WITH_ISSUES",
]
AD_SET_STATUSES = [*CAMPAIGN_STATUSES, "CAMPAIGN_PAUSED"]
AD_STATUSES = [
    *AD_SET_STATUSES,
    "ADSET_PAUSED",
    "PENDING_REVIEW",
    "DISAPPROVED",
    "PREAPPROVED",
    "PENDING_BILLING_INFO",
]

Fields = dict[str, tuple[TDataType, str]]

ACCOUNT: Fields = {
    "id": ("text", "Ad account identity with the act_ prefix; merge key."),
    "account_id": ("text", "Ad account number without the act_ prefix."),
    "name": ("text", "Ad account name at extraction."),
    "currency": ("text", "ISO currency code of every money value in this account."),
    "timezone_name": ("text", "Time zone that insights dates are reported in."),
    "timezone_offset_hours_utc": (
        "decimal",
        "Offset of that time zone from UTC, in hours.",
    ),
    "account_status": ("bigint", "Meta's account status code; 1 is active."),
    "disable_reason": ("bigint", "Meta's reason code when the account is disabled."),
    "created_time": ("timestamp", "When the ad account was created."),
}
BUDGETS: Fields = {
    "daily_budget": (
        "bigint",
        "Daily budget in the currency's minor units, such as cents.",
    ),
    "lifetime_budget": ("bigint", "Lifetime budget in the currency's minor units."),
    "budget_remaining": ("bigint", "Budget left in the currency's minor units."),
}
CAMPAIGN: Fields = {
    "id": ("text", "Campaign identity; merge key."),
    "account_id": ("text", "Ad account number without the act_ prefix."),
    "name": ("text", "Campaign name at extraction."),
    "objective": ("text", "Campaign objective, such as OUTCOME_SALES."),
    "status": (
        "text",
        "Status the advertiser set: ACTIVE, PAUSED, DELETED or ARCHIVED.",
    ),
    "effective_status": ("text", "Delivery status after parent and review states."),
    "buying_type": ("text", "Buying type, such as AUCTION."),
    "bid_strategy": ("text", "Bid strategy for campaign budgets."),
    **BUDGETS,
    "spend_cap": ("bigint", "Spend limit in the currency's minor units."),
    "special_ad_categories": ("json", "Special ad categories the campaign declares."),
    "start_time": ("timestamp", "When the campaign starts delivering."),
    "stop_time": ("timestamp", "When the campaign stops delivering."),
    "created_time": ("timestamp", "When the campaign was created."),
    "updated_time": ("timestamp", "When the campaign last changed."),
}
AD_SET: Fields = {
    "id": ("text", "Ad set identity; merge key."),
    "account_id": ("text", "Ad account number without the act_ prefix."),
    "campaign_id": ("text", "Campaign that holds the ad set."),
    "name": ("text", "Ad set name at extraction."),
    "status": (
        "text",
        "Status the advertiser set: ACTIVE, PAUSED, DELETED or ARCHIVED.",
    ),
    "effective_status": ("text", "Delivery status after parent and review states."),
    "optimization_goal": (
        "text",
        "What delivery optimizes for, such as OFFSITE_CONVERSIONS.",
    ),
    "billing_event": ("text", "What the advertiser pays for, such as IMPRESSIONS."),
    "bid_strategy": ("text", "Bid strategy for the ad set."),
    "bid_amount": ("bigint", "Bid cap in the currency's minor units."),
    **BUDGETS,
    "destination_type": ("text", "Where the ad sends people, such as WEBSITE."),
    "promoted_object": ("json", "The pixel, event or object the ad set promotes."),
    "attribution_spec": ("json", "Attribution windows the ad set optimizes for."),
    "targeting": ("json", "Audience targeting specification."),
    "start_time": ("timestamp", "When the ad set starts delivering."),
    "end_time": ("timestamp", "When the ad set stops delivering."),
    "created_time": ("timestamp", "When the ad set was created."),
    "updated_time": ("timestamp", "When the ad set last changed."),
}
AD: Fields = {
    "id": ("text", "Ad identity; merge key."),
    "account_id": ("text", "Ad account number without the act_ prefix."),
    "campaign_id": ("text", "Campaign that holds the ad."),
    "adset_id": ("text", "Ad set that holds the ad."),
    "creative_id": ("text", "Ad creative the ad shows."),
    "name": ("text", "Ad name at extraction."),
    "status": (
        "text",
        "Status the advertiser set: ACTIVE, PAUSED, DELETED or ARCHIVED.",
    ),
    "effective_status": ("text", "Delivery status after parent and review states."),
    "tracking_specs": ("json", "Pixels and events that track the ad's conversions."),
    "created_time": ("timestamp", "When the ad was created."),
    "updated_time": ("timestamp", "When the ad last changed."),
}
CREATIVE: Fields = {
    "id": ("text", "Ad creative identity; merge key."),
    "account_id": ("text", "Ad account number without the act_ prefix."),
    "name": ("text", "Ad creative name at extraction."),
    "status": ("text", "Creative status, such as ACTIVE or DELETED."),
    "object_type": ("text", "Kind of creative, such as SHARE or VIDEO."),
    "title": ("text", "Headline text."),
    "body": ("text", "Primary text."),
    "call_to_action_type": ("text", "Call-to-action button, such as SHOP_NOW."),
    "link_url": ("text", "Destination link."),
    "url_tags": ("text", "Query string Meta appends to the destination link."),
    "effective_object_story_id": ("text", "Page post that the creative publishes."),
    "object_story_spec": ("json", "Page post specification: link, media and text."),
    "asset_feed_spec": ("json", "Dynamic creative assets: texts, images and links."),
}
INSIGHT: Fields = {
    "ad_id": ("text", "Ad the row measures; merge key with date_start."),
    "date_start": ("date", "Day measured, in the ad account's time zone; merge key."),
    "date_stop": ("date", "Last day measured; equals date_start for daily rows."),
    "account_id": ("text", "Ad account number without the act_ prefix."),
    "campaign_id": ("text", "Campaign that holds the ad."),
    "adset_id": ("text", "Ad set that holds the ad."),
    "account_currency": ("text", "ISO currency code of the money values."),
    "spend": ("decimal", "Amount spent, in the account currency."),
    "impressions": ("bigint", "Times the ad was on screen."),
    "reach": ("bigint", "People who saw the ad at least once that day."),
    "frequency": ("decimal", "Average impressions per person reached."),
    "clicks": ("bigint", "All clicks on the ad."),
    "unique_clicks": ("bigint", "People who clicked the ad."),
    "inline_link_clicks": ("bigint", "Clicks on links that lead to destinations."),
    "ctr": ("decimal", "Clicks divided by impressions, as a percentage."),
    "cpc": ("decimal", "Spend per click, in the account currency."),
    "cpm": ("decimal", "Spend per 1,000 impressions, in the account currency."),
    "cpp": ("decimal", "Spend per 1,000 people reached, in the account currency."),
}
ACTION_LISTS = {
    "actions": "Conversions and other actions credited to the ad that day.",
    "action_values": "Value of the actions credited to the ad, in account currency.",
    "cost_per_action_type": "Spend per action, in the account currency.",
}
ACTION: Fields = {
    "action_type": ("text", "Action type, such as purchase or link_click."),
    "value": ("decimal", "Meta's headline figure for the action type."),
    "click_1d": ("decimal", "Figure for actions within 1 day of a click."),
    "click_7d": ("decimal", "Figure for actions within 7 days of a click."),
    "view_1d": ("decimal", "Figure for actions within 1 day of a view."),
}
OBJECTS = {
    # table: (edge, fields, statuses, description)
    "campaigns": (
        "campaigns",
        CAMPAIGN,
        CAMPAIGN_STATUSES,
        "Every campaign, merged on id.",
    ),
    "ad_sets": ("adsets", AD_SET, AD_SET_STATUSES, "Every ad set, merged on id."),
    "ads": ("ads", AD, AD_STATUSES, "Every ad, merged on id."),
    "ad_creatives": ("adcreatives", CREATIVE, None, "Every ad creative, merged on id."),
}
DESCRIPTIONS = {
    "ad_accounts": "The ad account, merged on id.",
    **{table: spec[3] for table, spec in OBJECTS.items()},
    "ad_insights": "Daily ad-level delivery and spend, merged on ad_id and date_start.",
    **{f"ad_insights__{name}": text_ for name, text_ in ACTION_LISTS.items()},
}


class MetaApiError(RuntimeError):
    """Meta rejected a request; the message is Meta's, without the request URL."""


Row = dict[str, object]


def columns(fields: Fields, *keys: str) -> TTableSchemaColumns:
    return {
        name: {"data_type": kind, "nullable": name not in keys, "description": about}
        for name, (kind, about) in fields.items()
    }


def body(response: requests.Response) -> object:
    """Meta's JSON body, or None when the body is not JSON."""
    try:
        value: object = response.json()  # pyright: ignore[reportAny] JSON boundary parsed by callers.
    except ValueError:
        return None
    return value


def as_record(value: object) -> Row | None:
    """A JSON object keyed by field name, or None for any other value."""
    if not isinstance(value, dict):
        return None
    return {str(key): item for key, item in cast(dict[object, object], value).items()}


def record(value: object, what: str) -> Row:
    row = as_record(value)
    if row is None:
        raise MetaApiError(f"Meta returned {what} that is not a JSON object")
    return row


def keep(row: Mapping[str, object], fields: Fields) -> Row:
    return {name: row.get(name) for name in fields}


def object_row(value: object, table: str, fields: Fields) -> Row:
    row = record(value, f"a {table} row")
    kept = keep(row, fields)
    if "creative_id" in fields:
        # Requested as creative{id}; Meta nests the identity.
        creative = row.get("creative")
        kept["creative_id"] = (
            record(creative, "an ad creative").get("id") if creative else None
        )
    return kept


def check(response: requests.Response) -> None:
    """Raise Meta's own error text, which dlt hides by default."""
    if response.ok:
        return
    fields = as_record((as_record(body(response)) or {}).get("error"))
    if fields is None:
        raise MetaApiError(f"Meta API returned HTTP {response.status_code}")
    code = fields.get("code")
    message = (
        f"Meta API returned HTTP {response.status_code}: {fields.get('message')} "
        f"(code {code}, subcode {fields.get('error_subcode')}, "
        f"trace {fields.get('fbtrace_id')})"
    )
    if code in THROTTLED:
        message += (
            ". Meta is throttling this ad account; the next run resumes "
            "from the last loaded day"
        )
    raise MetaApiError(message)


def checked(session: requests.Session) -> requests.Session:
    """Check each final response after dlt's retries of 429 and 5xx answers.

    A response hook would run inside each attempt and stop those retries."""
    send = session.send

    def send_checked(
        request: requests.PreparedRequest, **kwargs: object
    ) -> requests.Response:
        response = send(request, **kwargs)  # pyright: ignore[reportArgumentType] requests types its keyword arguments loosely.
        check(response)
        return response

    session.send = send_checked  # pyright: ignore[reportAttributeAccessIssue] dlt wraps send the same way for retries.
    return session


def insights_window(
    history_start: date, today: date, loaded_through: date | None
) -> tuple[date, date]:
    """The days one run reads, inclusive."""
    since = history_start
    if loaded_through is not None:
        since = max(since, min(loaded_through + timedelta(days=1), today - REREAD))
    since = max(since, today - RETENTION)
    return since, min(today, since + MAX_WINDOW - timedelta(days=1))


def action_rows(entries: object) -> list[Row]:
    if not isinstance(entries, list):
        return []
    rows: list[Row] = []
    for value in cast(list[object], entries):
        entry = record(value, "an action")
        row: Row = {
            "action_type": entry.get("action_type"),
            "value": entry.get("value"),
        }
        row |= {column: entry.get(window) for window, column in WINDOWS.items()}
        rows.append(row)
    return rows


def insight_row(value: object) -> Row:
    row = record(value, "an insights row")
    return keep(row, INSIGHT) | {
        name: action_rows(row.get(name)) for name in ACTION_LISTS
    }


def stored_day(state: Mapping[str, object], key: str) -> date | None:
    value = state.get(key)
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError(f"{SOURCE} dlt state {key} must be an ISO date")
    return date.fromisoformat(value)


@dlt.source(name=SOURCE, max_table_nesting=1)
def meta_ads(
    client: RESTClient, account: Row, history_start: date, today: date
) -> list[DltResource]:
    account_path = str(account["id"])
    state: dict[str, object] = dlt.current.source_state()
    since, until = insights_window(
        history_start, today, stored_day(state, "loaded_through")
    )

    def pages(path: str, params: Row) -> Iterator[list[object]]:
        for page in client.paginate(
            f"{account_path}/{path}",
            params={**params, "limit": PAGE_SIZE},
            data_selector="data",
            # The session checks responses; dlt's own check hides Meta's text.
            hooks={"response": []},
        ):
            yield list[object](page)

    resources = [
        dlt.resource(
            [keep(account, ACCOUNT)],
            name="ad_accounts",
            primary_key="id",
            write_disposition="merge",
            columns=columns(ACCOUNT, "id"),
        )
    ]
    for table, (edge, fields, statuses, _) in OBJECTS.items():
        requested = [name for name in fields if name != "creative_id"]
        if "creative_id" in fields:
            requested.append("creative{id}")
        params: Row = {"fields": ",".join(requested)}
        if statuses is not None:
            params["effective_status"] = json.dumps(statuses)

        def objects(
            table: str = table,
            edge: str = edge,
            params: Row = params,
            fields: Fields = fields,
        ) -> Iterator[list[Row]]:
            for page in pages(edge, params):
                yield [object_row(row, table, fields) for row in page]

        resources.append(
            dlt.resource(
                objects(),
                name=table,
                primary_key="id",
                write_disposition="merge",
                columns=columns(fields, "id"),
            )
        )

    def insights() -> Iterator[list[Row]]:
        if since > until:
            return  # The schedule starts in the future.
        params: Row = {
            "level": "ad",
            "time_increment": 1,
            "time_range": json.dumps(
                {"since": since.isoformat(), "until": until.isoformat()}
            ),
            "fields": ",".join(
                [name for name in INSIGHT if name not in ("date_start", "date_stop")]
                + list(ACTION_LISTS)
            ),
            "action_attribution_windows": json.dumps(list(WINDOWS)),
            # Insights leave out archived and deleted ads unless asked.
            "filtering": json.dumps(
                [
                    {
                        "field": "ad.effective_status",
                        "operator": "IN",
                        "value": AD_STATUSES,
                    }
                ]
            ),
        }
        for page in pages("insights", params):
            yield [insight_row(row) for row in page]
        # Committed with this run's load package, never before it.
        written: dict[str, object] = dlt.current.source_state()
        written["loaded_through"] = until.isoformat()
        written["window_start"] = since.isoformat()

    resources.append(
        dlt.resource(
            insights(),
            name="ad_insights",
            primary_key=["ad_id", "date_start"],
            write_disposition="merge",
            columns=columns(INSIGHT, "ad_id", "date_start"),
            nested_hints={
                name: make_hints(
                    columns=columns(ACTION, "action_type"),
                    additional_table_hints={
                        "description": DESCRIPTIONS[f"ad_insights__{name}"]
                    },
                )
                for name in ACTION_LISTS
            },
        )
    )
    for resource in resources:
        resource.apply_hints(
            additional_table_hints={"description": DESCRIPTIONS[resource.name]}
        )
    return resources


def pipeline_name(environment: str, account: str, identity: tuple[str, str]) -> str:
    """One state directory per environment, ad account and destination."""
    key = "|".join((environment, account, *identity, DATASET))
    return "meta_ads_" + hashlib.sha256(key.encode()).hexdigest()[:24]


def load_meta_ads(
    env: Mapping[str, str],
    *,
    history_start: date | None,
    session: requests.Session | None = None,
    now: datetime | None = None,
) -> Metadata:
    """One run: every object, then the next insights window. Tests supply
    ``session`` and ``now``."""
    destination = target(env, SOURCE)
    settings = read_settings(env, SOURCE)
    token = text(settings, SOURCE, "access_token")
    account_id = text(settings, SOURCE, "ad_account_id")
    if not re.fullmatch(r"act_\d+", account_id):
        raise ValueError(f"{SOURCE}.json ad_account_id must look like act_1234")
    pipeline = destination.pipeline(
        pipeline_name(destination.environment, account_id, destination.identity),
        DATASET,
    )
    writes = open_writes(pipeline)
    # The window reads saved progress before dlt's run would restore it, so a
    # lost local state folder first takes the state the warehouse holds.
    pipeline.sync_destination()
    # Live runs use dlt's default session, which retries and times out.
    client = RESTClient(
        base_url=API,
        auth=BearerTokenAuth(token),
        paginator=JSONLinkPaginator(next_url_path="paging.next"),
        session=checked(session or Client(raise_for_status=False).session),
    )
    response = client.get(account_id, params={"fields": ",".join(ACCOUNT)})
    account = record(body(response), "an ad account")
    zone = account.get("timezone_name")
    if account.get("id") != account_id or not isinstance(zone, str):
        raise MetaApiError(f"Meta returned no id and timezone_name for {account_id}")
    today = (now or datetime.now(UTC)).astimezone(ZoneInfo(zone)).date()
    first = today - REREAD if history_start is None else history_start
    source = meta_ads(client, account, first, today)
    info = writes.run(source)
    since = stored_day(source.state, "window_start")
    until = stored_day(source.state, "loaded_through")
    window: Metadata = (
        {}
        if since is None or until is None
        else {"window_start": since.isoformat(), "window_end": until.isoformat()}
    )
    trace = pipeline.last_trace
    normalized = trace.last_normalize_info if trace else None
    counts = normalized.row_counts if normalized else {}
    return {
        **{f"{table}_rows": counts.get(table, 0) for table in DESCRIPTIONS},
        **window,
        "load_ids": list(info.loads_ids),
    }
