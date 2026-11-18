"""Meta Ads through the Marketing API (Graph API v27.0), read with dlt's REST client.

Contract: one ad account from ``meta_ads.json``. Each run reads the account,
and every campaign, ad set, ad and ad creative, including archived and deleted
ones; each table merges on ``id``. Daily ad-level insights merge on
(``ad_id``, ``date_start``); conversions, their values and their costs land in
child tables, one row per action type, with one column per attribution window.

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
import re
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from typing import cast

import dlt
import requests
from analytics_client_config import load
from dlt.extract.hints import make_hints
from dlt.extract.resource import DltResource
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.auth import BearerTokenAuth
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator

from analytics_ingestion.client import not_listed
from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.dagster import Metadata
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import read_settings, target, text
from analytics_ingestion.kit.schema import columns, with_table
from analytics_ingestion.kit.window import (
    COVERED,
    DayRequest,
    Days,
    Reread,
    covered_day,
    local_day,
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
    DESCRIPTIONS,
    INSIGHT,
    OBJECTS,
    Fields,
)

SOURCE = "meta_ads"
DATASET = "raw_meta_ads"
API = "https://graph.facebook.com/v27.0/"
PAGE_SIZE = 500
REREAD_DAYS = 28
MAX_DAYS = 90
REREAD = Reread(lookback=REREAD_DAYS, max_days=MAX_DAYS)
# Meta keeps about 37 months of insights and rejects older start dates.
RETENTION = timedelta(days=1080)
# Meta's throttling error codes; the request may succeed later.
THROTTLED = {4, 17, 32, 613, *range(80000, 80015)}


class MetaApiError(RuntimeError):
    """Meta rejected a request; the message is Meta's, without the request URL."""


Row = dict[str, object]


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
    client: RESTClient, account: Row, choose: Callable[[date | None], Days | None]
) -> list[DltResource]:
    """``choose`` turns the last covered day into the days this run reads."""
    account_path = str(account["id"])
    state: dict[str, object] = dlt.current.source_state()
    window = choose(stored_day(state, COVERED))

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
            columns=columns(ACCOUNT, ("id",)),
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
                with_table(objects),
                name=table,
                primary_key="id",
                write_disposition="merge",
                columns=columns(fields, ("id",)),
            )
        )

    def insights() -> Iterator[list[Row]]:
        if window is None:
            return  # The schedule starts in the future.
        since, until = window.start, window.end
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
        window.save(dlt.current.source_state())

    resources.append(
        dlt.resource(
            with_table(insights),
            name="ad_insights",
            primary_key=["ad_id", "date_start"],
            write_disposition="merge",
            columns=columns(INSIGHT, ("ad_id", "date_start")),
            nested_hints={
                name: make_hints(
                    columns=columns(ACTION, ("action_type",)),
                    additional_table_hints={"description": about},
                )
                for name, about in ACTION_LISTS.items()
            },
        )
    )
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
    settings = read_settings(env, SOURCE)
    token = text(settings, SOURCE, "access_token")
    account_id = text(settings, SOURCE, "ad_account_id")
    if not re.fullmatch(r"act_\d+", account_id):
        raise ValueError(f"{SOURCE}.json ad_account_id must look like act_1234")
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

    info = writes.run(meta_ads(client, account, choose))
    ensure_action_tables(pipeline)
    days = next(iter(read), None)
    coverage.publish_days(pipeline, SOURCE, covered_day(days), zone, started=started)
    window: Metadata = (
        {}
        if days is None
        else {
            "window_start": days.start.isoformat(),
            "window_end": days.end.isoformat(),
        }
    )
    counts = row_counts(pipeline)
    return {
        **{f"{table}_rows": counts.get(table, 0) for table in DESCRIPTIONS},
        **window,
        "load_ids": list(info.loads_ids),
    }
