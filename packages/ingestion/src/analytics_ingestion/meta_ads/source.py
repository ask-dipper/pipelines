"""Meta Ads for one window, through the Marketing API (Graph API v27.0) and
dlt's REST client (ADR 0058).

``META_ADS`` is the source's public interface: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator and keeps no cursor.

``read`` reads one ad account from ``meta_ads.json``:

* **The account** is a snapshot, one row replaced on every read. Its time
  zone is the one insights days are counted in.
* **Campaigns, ad sets and ads** changed in ``[start, end)``, filtered on
  Meta's ``updated_time``, archived ones included. Meta rejects ``DELETED``
  as a status filter, so deleted objects are not listed.
* **Every id** Meta lists now for each of those three, in snapshots
  (``LISTED``) replaced on every read, each row with the time the listing
  began. Meta keeps a deleted object, as ``DELETED``, but lists it no more:
  staging marks one that a later listing left out deleted, keeping its row
  for the insights that name it.
* **Creatives, library images and library videos** are read by id through
  the ads of the window: the creative each ad shows, then the images and
  videos those creatives name. Changing an ad's creative changes the ad, so
  the window finds every creative in use. A video Meta will not show this
  token is left out.
* **Insights** for the ad account days the window touches: daily ad
  insights, then the same days split by each ``BREAKDOWNS`` entry, one table
  each. Each request asks for one day, in small pages: Meta answers bigger
  ones with HTTP 500, code 1. Actions and action values land in nested
  tables, one row per action type, with one column per attribution window;
  video metrics keep the ``video_view`` figure of each of Meta's lists. Meta
  keeps 13 months of hourly insights and returns nothing for an older start,
  so the hourly read starts no earlier than ``HOURLY_RETENTION`` ago.

Every table merges on its key, so reading a window twice is harmless. Money
is in the ad account's currency. Nothing is deleted from raw.

dlt retries HTTP 429 and 5xx answers, and Meta's passing faults (codes 1
and 2), which Meta may send as HTTP 400. Meta reports throttling as HTTP 400,
which dlt does not retry: the window fails with Meta's message, and the
consumer retries it.
"""

import json
from collections.abc import Callable, Collection, Iterable, Iterator, Mapping
from datetime import UTC, date, datetime, timedelta
from typing import cast
from zoneinfo import ZoneInfo

import dlt
import requests
from dlt.common.typing import TTableNames
from dlt.extract.hints import TResourceNestedHints, make_hints
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.auth import BearerTokenAuth
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator

from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.schema import columns, with_table
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.meta_ads.actions import (
    ACTION,
    ACTION_LISTS,
    WINDOWS,
    ensure_action_tables,
)
from analytics_ingestion.meta_ads.fields import (
    ACCOUNT,
    AD_STATUSES,
    ASSETS,
    BREAKDOWN_ACTIONS,
    BREAKDOWN_FIELDS,
    BREAKDOWNS,
    DESCRIPTIONS,
    INSIGHT,
    LISTED,
    OBJECTS,
    VIDEO,
    Fields,
    breakdown_fields,
    listed_fields,
)
from analytics_ingestion.meta_ads.graph import (
    MetaApiError,
    Row,
    body,
    by_id,
    checked,
    keep,
    record,
    transient,
)
from analytics_ingestion.settings_forms import META_ADS as SETTINGS

SOURCE = "meta_ads"
DATASET = "raw_meta_ads"
API = "https://graph.facebook.com/v27.0/"
# Meta answers big pages, of insights especially, with HTTP 500.
PAGE_SIZE = 100
# Meta answers bigger pages of ads, and lookups of more ids, with HTTP 500
# "Please reduce the amount of data"; 50 is also Meta's limit for ids.
SMALL_PAGE = 50
NOT_REQUESTED = {"date_start", "date_stop", *BREAKDOWN_FIELDS}
# Meta keeps 13 months of hourly insights and returns nothing older.
HOURLY_RETENTION = timedelta(days=390)
Pages = Callable[[str, Row], Iterator[list[object]]]
Lookup = Callable[[str, Collection[str], Fields], list[Row]]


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


def insight_pages(
    pages: Pages, params: Callable[[date], Row], since: date, until: date
) -> Iterator[list[object]]:
    """Insights pages for each day from ``since`` to ``until``, one request
    a day; Meta answers bigger requests with HTTP 500."""
    day = since
    while day <= until:
        yield from pages("insights", params(day))
        day += timedelta(days=1)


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


def updated_between(start: datetime, end: datetime) -> str:
    """Meta's filter for objects updated in ``[start, end)``, in whole seconds."""
    since, until = int(start.timestamp()), int(end.timestamp())
    return json.dumps(
        [
            {"field": "updated_time", "operator": "GREATER_THAN", "value": since - 1},
            {"field": "updated_time", "operator": "LESS_THAN", "value": until},
        ]
    )


def _objects(table: str, pages: Pages, start: datetime, end: datetime) -> DltResource:
    """One ``OBJECTS`` table: the objects updated in the window."""
    edge, fields, statuses, _ = OBJECTS[table]
    requested = [name for name in fields if name != "creative_id"]
    if "creative_id" in fields:
        requested.append("creative{id}")
    params: Row = {
        "fields": ",".join(requested),
        "effective_status": json.dumps(statuses),
        "filtering": updated_between(start, end),
        "limit": SMALL_PAGE if table == "ads" else PAGE_SIZE,
    }

    def objects() -> Iterator[list[Row]]:
        for page in pages(edge, params):
            rows = [keep(record(row, f"a {table} row"), fields) for row in page]
            for row, found in zip(rows, page, strict=True):
                if "creative_id" in fields:
                    # Requested as creative{id}; Meta nests the identity.
                    creative = json_object(record(found, "an ad").get("creative"))
                    row["creative_id"] = (
                        None if creative is None else creative.get("id")
                    )
            yield rows

    return dlt.resource(
        with_table(objects),
        name=table,
        primary_key="id",
        write_disposition="merge",
        columns=columns(fields, ("id",)),
    )


def _ids(table: str, pages: Pages) -> DltResource:
    """One ``LISTED`` table: every id of its objects Meta lists now."""
    objects, name = LISTED[table]
    edge, _, statuses, _ = OBJECTS[objects]
    fields = listed_fields(name)
    params: Row = {"fields": "id", "effective_status": json.dumps(statuses)}

    def ids() -> Iterator[list[Row]]:
        began = datetime.now(UTC)
        for page in pages(edge, params):
            yield [
                {"id": record(row, f"a {objects} row").get("id"), "listed_at": began}
                for row in page
            ]

    return dlt.resource(
        with_table(ids),
        name=table,
        primary_key="id",
        write_disposition="replace",
        columns=columns(fields, ("id",)),
    )


def _texts(values: Iterable[object]) -> set[str]:
    return {value for value in values if isinstance(value, str) and value}


def _spec(row: Mapping[str, object], name: str) -> Row:
    return json_object(row.get(name)) or {}


def _listed(spec: Mapping[str, object], name: str, field: str) -> list[object]:
    entries = spec.get(name)
    if not isinstance(entries, list):
        return []
    return [
        (json_object(entry) or {}).get(field) for entry in cast(list[object], entries)
    ]


def image_hashes(creative: Mapping[str, object]) -> set[str]:
    """Every library image a creative names, as its hash."""
    story = _spec(creative, "object_story_spec")
    return _texts(
        [
            creative.get("image_hash"),
            _spec(story, "link_data").get("image_hash"),
            _spec(story, "video_data").get("image_hash"),
            *_listed(_spec(story, "link_data"), "child_attachments", "image_hash"),
            *_listed(_spec(creative, "asset_feed_spec"), "images", "hash"),
        ]
    )


def video_ids(creative: Mapping[str, object]) -> set[str]:
    """Every library video a creative names."""
    story = _spec(creative, "object_story_spec")
    return _texts(
        [
            creative.get("video_id"),
            _spec(story, "video_data").get("video_id"),
            *_listed(_spec(story, "link_data"), "child_attachments", "video_id"),
            *_listed(_spec(creative, "asset_feed_spec"), "videos", "video_id"),
        ]
    )


def _assets(table: str, lookup: Lookup) -> DltResource:
    """One ``ASSETS`` table, read by id through its parent's rows."""
    _, fields, _ = ASSETS[table]

    def ids(parent: list[Row]) -> set[str]:
        if table == "ad_creatives":
            return _texts(row.get("creative_id") for row in parent)
        named = image_hashes if table == "ad_images" else video_ids
        return {found for row in parent for found in named(row)}

    def assets(parent: list[Row]) -> Iterator[object]:
        wanted = sorted(ids(parent))
        for at in range(0, len(wanted), SMALL_PAGE):
            yield lookup(table, wanted[at : at + SMALL_PAGE], fields)
        # Create the table even when the parent's page names nothing.
        yield dlt.mark.materialize_table_schema()

    return dlt.transformer(
        assets,
        name=table,
        primary_key="id",
        write_disposition="merge",
        columns=columns(fields, ("id",)),
    )


def _breakdown(table: str, pages: Pages, since: date, until: date) -> DltResource:
    """The window's insights split by one ``BREAKDOWNS`` entry."""
    names, rich, _ = BREAKDOWNS[table]
    fields = breakdown_fields(table)
    lists = BREAKDOWN_ACTIONS if rich else set[str]()

    def insights() -> Iterator[list[Row]]:
        first = since
        if not rich:
            first = max(since, datetime.now(UTC).date() - HOURLY_RETENTION)

        def params(day: date) -> Row:
            asked = insight_params(fields, lists, day, day)
            return asked | {"breakdowns": ",".join(names)}

        for page in insight_pages(pages, params, first, until):
            yield [insight_row(row, fields, lists) for row in page]

    return dlt.resource(
        with_table(insights),
        name=table,
        primary_key=["ad_id", "date_start", *names],
        write_disposition="merge",
        columns=columns(fields, ("ad_id", "date_start", *names)),
        nested_hints=action_hints(lists),
    )


def account_days(account: Row, start: datetime, end: datetime) -> tuple[date, date]:
    """The ad account days that ``[start, end)`` touches, inclusive."""
    zone = account.get("timezone_name")
    if not isinstance(zone, str):
        raise MetaApiError(f"Meta returned no timezone_name for {account.get('id')}")
    local = ZoneInfo(zone)
    last = end - timedelta(microseconds=1)
    return start.astimezone(local).date(), last.astimezone(local).date()


@dlt.source(name=SOURCE, max_table_nesting=1)
def meta_ads(
    client: RESTClient, account: Row, start: datetime, end: datetime
) -> list[DltResource]:
    account_path = str(account["id"])
    since, until = account_days(account, start, end)

    def pages(path: str, params: Row) -> Iterator[list[object]]:
        for page in client.paginate(
            f"{account_path}/{path}",
            params={"limit": PAGE_SIZE, **params},
            data_selector="data",
            # The session checks responses; dlt's own check hides Meta's text.
            hooks={"response": []},
        ):
            yield list[object](page)

    def lookup(table: str, ids: Collection[str], fields: Fields) -> list[Row]:
        if table == "ad_images":
            found = [
                record(row, "an ad image")
                for page in pages(
                    "adimages",
                    {"hashes": json.dumps(list(ids)), "fields": ",".join(fields)},
                )
                for row in page
            ]
            return [keep(row, fields) for row in found]
        return [keep(row, fields) for row in by_id(client, table, ids, fields)]

    ads = _objects("ads", pages, start, end)
    creatives = ads | _assets("ad_creatives", lookup)
    resources = [
        dlt.resource(
            [keep(account, ACCOUNT)],
            name="ad_accounts",
            primary_key="id",
            write_disposition="replace",
            columns=columns(ACCOUNT, ("id",)),
        ),
        _objects("campaigns", pages, start, end),
        _objects("ad_sets", pages, start, end),
        ads,
        *(_ids(table, pages) for table in LISTED),
        creatives,
        creatives | _assets("ad_images", lookup),
        creatives | _assets("ad_videos", lookup),
    ]

    def insights() -> Iterator[list[Row]]:
        def params(day: date) -> Row:
            return insight_params(INSIGHT, ACTION_LISTS, day, day)

        for page in insight_pages(pages, params, since, until):
            yield [insight_row(row, INSIGHT, ACTION_LISTS) for row in page]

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
    resources += [_breakdown(table, pages, since, until) for table in BREAKDOWNS]
    return resources


def windowed_source(session: Callable[[], requests.Session]) -> windowed.WindowedSource:
    """Meta Ads behind the ``kit.windowed`` interface; ``session`` opens the
    HTTP session each read uses, so tests can answer for Meta."""

    def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        settings = SETTINGS.read(env)
        token = text_value(settings, "access_token")
        account_id = text_value(settings, "ad_account_id")
        client = RESTClient(
            base_url=API,
            auth=BearerTokenAuth(token),
            paginator=JSONLinkPaginator(next_url_path="paging.next"),
            session=checked(session()),
        )
        response = client.get(account_id, params={"fields": ",".join(ACCOUNT)})
        account = record(body(response), "an ad account")
        if account.get("id") != account_id:
            raise MetaApiError(f"Meta returned no ad account {account_id}")
        return meta_ads(client, account, start, end)

    return windowed.WindowedSource(SOURCE, TABLES, pipeline, read)


def pipeline(env: Mapping[str, str]) -> Pipeline:
    """The account's pipeline, with every nested action table in place, so
    staging finds one empty rather than missing; dlt creates a nested table
    only when a row first needs it."""
    account_id = text_value(SETTINGS.read(env), "ad_account_id")
    opened = target(env, SOURCE).source_pipeline(DATASET, scope=account_id)
    with opened.sql_client() as client:
        if not client.has_dataset():
            client.create_dataset()
    ensure_action_tables(opened, [name for name in DESCRIPTIONS if "__" in name])
    return opened


def _table(name: str) -> windowed.Table:
    about = DESCRIPTIONS[name]
    if name == "ad_accounts" or name in LISTED:
        return windowed.Table(name, ("id",), None, about)
    if name in OBJECTS:
        return windowed.Table(name, ("id",), "updated_time", about)
    if name in ASSETS:
        # Read through the parent's rows, so the parent's update time.
        parent = ASSETS[name][0]
        return windowed.Table(name, ("id",), "updated_time", about, parent=parent)
    keys = ("ad_id", "date_start", *BREAKDOWNS.get(name, ((),))[0])
    return windowed.Table(name, keys, "date_start", about)


# The manifest: what this source can load, for any orchestrator. Nested
# action tables come with the table they belong to.
TABLES = tuple(_table(name) for name in DESCRIPTIONS if "__" not in name)
META_ADS = windowed_source(
    lambda: Client(raise_for_status=False, retry_condition=transient).session
)
