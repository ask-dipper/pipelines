"""Meta Ads through the Marketing API (Graph API v27.0), read with dlt's REST client.

Contract: one ad account from ``meta_ads.json``. Each run reads the account,
and every campaign, ad set, ad, ad creative, library image and library video,
including archived ones; Meta does not list deleted ones. Each table merges
on ``id``. Daily ad-level insights merge on (``ad_id``, ``date_start``);
conversions, their values and their costs land in child tables, one row per
action type, with one column per attribution window. The same days are read
again split by each ``BREAKDOWNS`` entry, one table per breakdown merged on
its values too; the hourly breakdown skips days older than Meta's
``HOURLY_RETENTION``. Video metrics keep the ``video_view`` figure of each of
Meta's video lists.

Insights window (``kit.window``): days are in the ad account's time zone,
which Meta reports, so "today" and the day of client.yaml's ``schedule.start``
are read in that zone. The first run starts at the schedule start, or
``REREAD_DAYS`` days back without a schedule. Because Meta revises conversions
after the fact, each later run rereads the ``REREAD_DAYS`` days before the
last covered day. No run starts before the schedule start or Meta's
``RETENTION``, and a run reads at most ``MAX_DAYS`` days, so a long history
loads over several runs. The last covered day lives in dlt state and advances
only with a committed load, so a failed run never skips days. Money is in the
ad account's currency. Nothing is deleted.

Meta reports throttling as HTTP 400, which dlt does not retry. A throttled run
fails with Meta's message, and the next run resumes from the last loaded day.
"""

import json
from collections.abc import Callable, Collection, Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from typing import cast

import dlt
import requests
from analytics_client_config import load
from dlt.common.typing import TTableNames
from dlt.extract.hints import TResourceNestedHints, make_hints
from dlt.extract.resource import DltResource
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.auth import BearerTokenAuth
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator

from analytics_ingestion.client import not_listed
from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.dagster import Metadata
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.schema import columns, with_table
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.kit.window import (
    DayRequest,
    Days,
    Reread,
    covered_day,
    covered_through,
    local_day,
    window_metadata,
)
from analytics_ingestion.kit.writes import open_writes, row_counts
from analytics_ingestion.meta_ads.actions import (
    ACTION,
    ACTION_LISTS,
    WINDOWS,
    ensure_action_tables,
)
from analytics_ingestion.meta_ads.fields import (
    ACCOUNT,
    AD_STATUSES,
    BREAKDOWN_ACTIONS,
    BREAKDOWN_FIELDS,
    BREAKDOWNS,
    DESCRIPTIONS,
    INSIGHT,
    OBJECTS,
    VIDEO,
    Fields,
    breakdown_fields,
)
from analytics_ingestion.settings_forms import META_ADS

SOURCE = "meta_ads"
DATASET = "raw_meta_ads"
API = "https://graph.facebook.com/v27.0/"
PAGE_SIZE = 500
NOT_REQUESTED = {"date_start", "date_stop", *BREAKDOWN_FIELDS}
# Creatives carry large specs; Meta answers a 500-row page with HTTP 500
# "Please reduce the amount of data".
SMALL_PAGES = {"ad_creatives": 50}
REREAD_DAYS = 28
MAX_DAYS = 90
REREAD = Reread(lookback=REREAD_DAYS, max_days=MAX_DAYS)
# Meta keeps about 37 months of insights and rejects older start dates.
RETENTION = timedelta(days=1080)
# Meta keeps 13 months of hourly insights and returns nothing older.
HOURLY_RETENTION = timedelta(days=390)
# Meta's throttling error codes; the request may succeed later.
THROTTLED = {4, 17, 32, 613, *range(80000, 80015)}


class MetaApiError(RuntimeError):
    """Meta rejected a request; the message is Meta's, without the request URL."""


Row = dict[str, object]
Pages = Callable[[str, Row], Iterator[list[object]]]


def body(response: requests.Response) -> object:
    """Meta's JSON body, or None when the body is not JSON."""
    try:
        value: object = response.json()  # pyright: ignore[reportAny] JSON boundary parsed by callers.
    except ValueError:
        return None
    return value


def record(value: object, what: str) -> Row:
    row = json_object(value)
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
    fields = json_object((json_object(body(response)) or {}).get("error"))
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
        response = send(request, **kwargs)
        check(response)
        return response

    session.send = send_checked
    return session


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


def video_views(entries: object) -> object:
    """The ``video_view`` figure from one of Meta's video metric lists."""
    if not isinstance(entries, list):
        return None
    for value in cast(list[object], entries):
        entry = record(value, "a video metric")
        if entry.get("action_type") == "video_view":
            return entry.get("value")
    return None


def insight_row(value: object, fields: Fields, lists: Collection[str]) -> Row:
    row = record(value, "an insights row")
    kept = keep(row, fields)
    kept |= {name: video_views(row.get(name)) for name in VIDEO if name in fields}
    return kept | {name: action_rows(row.get(name)) for name in lists}


def insight_params(
    fields: Fields, lists: Collection[str], since: date, until: date
) -> Row:
    """Daily ad-level insights for ``fields``, including archived ads."""
    params: Row = {
        "level": "ad",
        "time_increment": 1,
        "time_range": json.dumps(
            {"since": since.isoformat(), "until": until.isoformat()}
        ),
        "fields": ",".join(
            # Meta returns dates and breakdown values on each row unasked and
            # rejects them as fields.
            [name for name in fields if name not in NOT_REQUESTED] + sorted(lists)
        ),
        # Insights leave out archived ads unless asked.
        "filtering": json.dumps(
            [{"field": "ad.effective_status", "operator": "IN", "value": AD_STATUSES}]
        ),
    }
    if lists:
        params["action_attribution_windows"] = json.dumps(list(WINDOWS))
    return params


def action_hints(
    lists: Collection[str],
) -> dict[TTableNames, TResourceNestedHints]:
    return {
        name: make_hints(
            columns=columns(ACTION, ("action_type",)),
            additional_table_hints={"description": ACTION_LISTS[name]},
        )
        for name in lists
    }


def _breakdown(
    table: str, pages: Pages, window: Days | None, today: date
) -> DltResource:
    """The window's insights split by one ``BREAKDOWNS`` entry."""
    names, rich, _ = BREAKDOWNS[table]
    fields = breakdown_fields(table)
    lists = BREAKDOWN_ACTIONS if rich else set[str]()

    def insights() -> Iterator[list[Row]]:
        if window is None:
            return
        since = window.start
        if not rich:
            since = max(since, today - HOURLY_RETENTION)
        if since > window.end:
            return
        params = insight_params(fields, lists, since, window.end)
        params["breakdowns"] = ",".join(names)
        for page in pages("insights", params):
            yield [insight_row(row, fields, lists) for row in page]

    return dlt.resource(
        with_table(insights),
        name=table,
        primary_key=["ad_id", "date_start", *names],
        write_disposition="merge",
        columns=columns(fields, ("ad_id", "date_start", *names)),
        nested_hints=action_hints(lists),
    )


def _objects(table: str, pages: Pages) -> DltResource:
    """Every object of one ``OBJECTS`` table, whatever its status."""
    edge, fields, statuses, _ = OBJECTS[table]
    requested = [name for name in fields if name != "creative_id"]
    if "creative_id" in fields:
        requested.append("creative{id}")
    params: Row = {"fields": ",".join(requested)}
    if table in SMALL_PAGES:
        params["limit"] = SMALL_PAGES[table]
    if statuses is not None:
        params["effective_status"] = json.dumps(statuses)

    def objects() -> Iterator[list[Row]]:
        for page in pages(edge, params):
            yield [object_row(row, table, fields) for row in page]

    return dlt.resource(
        with_table(objects),
        name=table,
        primary_key="id",
        write_disposition="merge",
        columns=columns(fields, ("id",)),
    )


@dlt.source(name=SOURCE, max_table_nesting=1)
def meta_ads(
    client: RESTClient,
    account: Row,
    choose: Callable[[date | None], Days | None],
    today: date,
) -> list[DltResource]:
    """``choose`` turns the last covered day into the days this run reads."""
    account_path = str(account["id"])
    state: dict[str, object] = dlt.current.source_state()
    window = choose(covered_through(state, SOURCE))

    def pages(path: str, params: Row) -> Iterator[list[object]]:
        for page in client.paginate(
            f"{account_path}/{path}",
            params={"limit": PAGE_SIZE, **params},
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
            columns=columns(ACCOUNT, ("id",)),
        )
    ]
    resources += [_objects(table, pages) for table in OBJECTS]

    def insights() -> Iterator[list[Row]]:
        if window is None:
            return  # The schedule starts in the future.
        params = insight_params(INSIGHT, ACTION_LISTS, window.start, window.end)
        for page in pages("insights", params):
            yield [insight_row(row, INSIGHT, ACTION_LISTS) for row in page]
        # Committed with this run's load package, never before it.
        window.save(dlt.current.source_state())

    resources.append(
        dlt.resource(
            with_table(insights),
            name="ad_insights",
            primary_key=["ad_id", "date_start"],
            write_disposition="merge",
            columns=columns(INSIGHT, ("ad_id", "date_start")),
            nested_hints=action_hints(ACTION_LISTS),
        )
    )
    resources += [_breakdown(table, pages, window, today) for table in BREAKDOWNS]
    for resource in resources:
        resource.apply_hints(
            additional_table_hints={"description": DESCRIPTIONS[resource.name]}
        )
    return resources


def load_meta_ads(
    env: Mapping[str, str],
    request: DayRequest | None = None,
    *,
    session: requests.Session | None = None,
    now: datetime | None = None,
) -> Metadata:
    """One run: every object, then insights for recent days or the
    ``request``. Tests supply ``session`` and ``now``."""
    options = load(env).sources.meta_ads
    if options is None:
        raise ValueError(not_listed(SOURCE, env))
    schedule = options.schedule
    destination = target(env, SOURCE)
    settings = META_ADS.read(env)
    token = text_value(settings, "access_token")
    account_id = text_value(settings, "ad_account_id")
    pipeline = destination.source_pipeline(DATASET, scope=account_id)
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
    started = now or datetime.now(UTC)
    today = local_day(started, zone)
    # Meta rejects start dates older than its retention.
    first = (
        None
        if schedule is None
        else max(local_day(schedule.start, zone), today - RETENTION)
    )
    read: list[Days] = []

    def choose(covered: date | None) -> Days | None:
        days = REREAD.days(request, first, covered, today)
        read.extend(() if days is None else (days,))
        return days

    info = writes.run(meta_ads(client, account, choose, today))
    ensure_action_tables(pipeline, [t for t in DESCRIPTIONS if "__" in t])
    days = next(iter(read), None)
    coverage.publish_days(pipeline, SOURCE, covered_day(days), zone, started=started)
    counts = row_counts(pipeline)
    return {
        **{f"{table}_rows": counts.get(table, 0) for table in DESCRIPTIONS},
        **window_metadata(days),
        "load_ids": list(info.loads_ids),
    }
