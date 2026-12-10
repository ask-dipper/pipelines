"""Meta Ads for one window, through the Marketing API (Graph API v27.0) and
dlt's REST client (ADR 0058).

``META_ADS_OBJECTS``, ``META_ADS_INSIGHTS``, ``META_ADS_BREAKDOWNS``, and
``META_ADS_HOURLY`` are the four sources' public interfaces behind
``kit.windowed.load``. They import no orchestrator and keep no cursor.

Each source reads one ad account from ``meta_ads.json`` (fetching the account
object so insight sources know ``timezone_name``; only ``meta_ads_objects``
writes ``ad_accounts``):

* **``meta_ads_objects``**: the account snapshot, campaigns, ad sets, and ads
  changed in ``[start, end)`` (filtered on ``updated_time``, archived ones
  included), every listed id snapshot (``LISTED``) so staging detects deleted
  objects, and creatives, library images, and library videos read by id through
  the window's ads.
* **``meta_ads_insights``**: daily ad-level delivery, spend, video metrics, and
  nested action tables (``actions``, ``action_values``, ``cost_per_action_type``)
  for the ad account days the window touches.
* **``meta_ads_breakdowns``**: daily ad delivery split by age/gender,
  platform/placement, and device platform, with nested ``actions`` and
  ``action_values``.
* **``meta_ads_hourly``**: hourly ad delivery in the account's time zone. Meta
  keeps 13 months of hourly insights and returns nothing for older days, so
  hourly reads refuse windows starting earlier than ``HOURLY_RETENTION`` ago.

Every table merges on its key (except snapshots, which replace), so reading a
window twice is harmless. Money is in the ad account's currency. Nothing is
deleted from raw.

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
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.auth import BearerTokenAuth
from dlt.sources.helpers.rest_client.client import RESTClient
from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator

from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.schema import columns, with_table
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.meta_ads.actions import ACTION_COLUMNS, ACTION_LISTS
from analytics_ingestion.meta_ads.fields import (
    ACCOUNT,
    ASSETS,
    BREAKDOWN_ACTIONS,
    BREAKDOWN_TABLES,
    BREAKDOWNS,
    BREAKDOWNS_SOURCE,
    DESCRIPTIONS,
    HOURLY_SOURCE,
    HOURLY_TABLES,
    INSIGHT,
    INSIGHTS_SOURCE,
    LISTED,
    LISTING,
    LISTINGS,
    LISTINGS_DESCRIPTION,
    OBJECTS,
    OBJECTS_SOURCE,
    SOURCE_TABLES,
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
from analytics_ingestion.meta_ads.insights import (
    Pages,
    action_hints,
    insight_pages,
    insight_params,
    insight_row,
)
from analytics_ingestion.meta_ads.source_declaration import SETTINGS

API = "https://graph.facebook.com/v27.0/"
# Objects come 100 to a page; insights ask for ``insights.INSIGHTS_PAGE``.
PAGE_SIZE = 100
# Meta answers bigger pages of ads, and lookups of more ids, with HTTP 500
# "Please reduce the amount of data"; 50 is also Meta's limit for ids.
SMALL_PAGE = 50
# Meta keeps 13 months of hourly insights and returns nothing older.
HOURLY_RETENTION = timedelta(days=390)
Lookup = Callable[[str, Collection[str], Fields], list[Row]]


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

    def ids() -> Iterator[object]:
        began = datetime.now(UTC)
        for page in pages(edge, params):
            yield [
                {"id": record(row, f"a {objects} row").get("id"), "listed_at": began}
                for row in page
            ]
        # Written once every page is read, so a failed listing records nothing.
        yield dlt.mark.with_table_name(
            {"listed_table": table, "listed_at": began}, LISTINGS
        )

    listing = dlt.resource(with_table(ids), name=table)
    # A table variant starts from the resource's hints, so declare it before
    # the ids table's own: none of them reach the listings table.
    _ = listing.apply_hints(
        table_name=LISTINGS,
        write_disposition="merge",
        primary_key="listed_table",
        columns=columns(LISTING, ("listed_table",)),
        additional_table_hints={"description": LISTINGS_DESCRIPTION},
        create_table_variant=True,
    )
    return listing.apply_hints(
        primary_key="id", write_disposition="replace", columns=columns(fields, ("id",))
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
        def params(day: date) -> Row:
            asked = insight_params(fields, lists, day, day)
            return asked | {"breakdowns": ",".join(names)}

        for page in insight_pages(pages, params, since, until):
            yield [insight_row(row, fields, lists) for row in page]

    return dlt.resource(
        with_table(insights),
        name=table,
        primary_key=["ad_id", "date_start", *names],
        write_disposition="merge",
        columns=columns(fields, ("ad_id", "date_start", *names)),
        nested_hints=action_hints(lists),
        # Each breakdown waits on Meta for most of its read, so the tables
        # are read side by side.
        parallelized=True,
    )


def account_days(account: Row, start: datetime, end: datetime) -> tuple[date, date]:
    """The ad account days that ``[start, end)`` touches, inclusive."""
    zone = account.get("timezone_name")
    if not isinstance(zone, str):
        raise MetaApiError(f"Meta returned no timezone_name for {account.get('id')}")
    return windowed.local_days(start, end, zone)


def _insights_resource(pages: Pages, since: date, until: date) -> DltResource:
    def insights() -> Iterator[list[Row]]:
        def params(day: date) -> Row:
            return insight_params(INSIGHT, ACTION_LISTS, day, day)

        for page in insight_pages(pages, params, since, until):
            yield [insight_row(row, INSIGHT, ACTION_LISTS) for row in page]

    return dlt.resource(
        with_table(insights),
        name="ad_insights",
        primary_key=["ad_id", "date_start"],
        write_disposition="merge",
        columns=columns(INSIGHT, ("ad_id", "date_start")),
        nested_hints=action_hints(ACTION_LISTS),
    )


def _object_resources(
    account: Row, pages: Pages, lookup: Lookup, window: tuple[datetime, datetime]
) -> list[DltResource]:
    start, end = window
    ads = _objects("ads", pages, start, end)
    creatives = ads | _assets("ad_creatives", lookup)
    return [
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


def _check_hourly_retention(since: date, account_zone: str) -> None:
    """Refuse hourly windows earlier than Meta's 390-day retention window so
    callers never mark unqueried partitions as loaded or covered."""
    local_today = datetime.now(UTC).astimezone(ZoneInfo(account_zone)).date()
    cutoff = local_today - HOURLY_RETENTION
    if since < cutoff:
        raise ValueError(
            f"{HOURLY_SOURCE} cannot read {since.isoformat()} ({account_zone}): "
            f"Meta keeps hourly insights from {cutoff.isoformat()} "
            f"{account_zone} onward ({HOURLY_RETENTION.days} days); set "
            f"history_start to a reporting_time_zone date whose midnight is at "
            f"or after {cutoff.isoformat()} 00:00 {account_zone}."
        )


def meta_ads(
    source_name: str,
    client: RESTClient,
    account: Row,
    window: tuple[datetime, datetime],
) -> DltSource:
    account_path = str(account["id"])
    since, until = account_days(account, window[0], window[1])
    if source_name == HOURLY_SOURCE:
        _check_hourly_retention(since, str(account["timezone_name"]))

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
            edge, filter_param = "adimages", {"hashes": json.dumps(list(ids))}
        elif table == "ad_videos":
            query = [{"field": "id", "operator": "IN", "value": list(ids)}]
            edge, filter_param = "advideos", {"filtering": json.dumps(query)}
        else:
            return [keep(row, fields) for row in by_id(client, table, ids, fields)]
        params: Row = {**filter_param, "fields": ",".join(fields)}
        return [
            keep(record(row, f"a {table} row"), fields)
            for page in pages(edge, params)
            for row in page
        ]

    builders: dict[str, Callable[[], list[DltResource]]] = {
        OBJECTS_SOURCE: lambda: _object_resources(account, pages, lookup, window),
        INSIGHTS_SOURCE: lambda: [_insights_resource(pages, since, until)],
        BREAKDOWNS_SOURCE: lambda: [
            _breakdown(table, pages, since, until) for table in BREAKDOWN_TABLES
        ],
        HOURLY_SOURCE: lambda: [
            _breakdown(table, pages, since, until) for table in HOURLY_TABLES
        ],
    }

    @dlt.source(name=source_name, max_table_nesting=1)
    def _source() -> list[DltResource]:
        return builders[source_name]()

    return _source()


def windowed_source(
    source_name: str, session: Callable[[], requests.Session]
) -> windowed.WindowedSource:
    """One Meta Ads source behind the ``kit.windowed`` interface; ``session``
    opens the HTTP session each read uses, so tests can answer for Meta."""

    def read(
        env: Mapping[str, str], start: datetime, end: datetime
    ) -> DltSource | windowed.WindowRead:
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
        loaded = meta_ads(source_name, client, account, (start, end))
        if source_name == OBJECTS_SOURCE:
            return loaded
        since, until = account_days(account, start, end)
        end_at = windowed.complete_day_end(
            since, until, str(account["timezone_name"]), min(end, datetime.now(UTC))
        )
        return windowed.WindowRead(loaded, end_at)

    return windowed.WindowedSource(source_name, tables_for(source_name), read)


def _actions(name: str) -> windowed.Nested:
    """The action tables dlt nests under insights table ``name``, declared so
    staging finds them empty rather than missing."""
    if name == "ad_insights":
        lists: Iterable[str] = ACTION_LISTS
    else:
        lists = BREAKDOWN_ACTIONS if name in BREAKDOWN_TABLES else ()
    return {f"{name}__{each}": ACTION_COLUMNS for each in sorted(lists)}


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
    return windowed.Table(name, keys, "date_start", about, nested=_actions(name))


def tables_for(source_name: str) -> tuple[windowed.Table, ...]:
    """Manifest of top-level tables for one Meta Ads source."""
    return tuple(_table(name) for name in SOURCE_TABLES[source_name])


def _default_session() -> requests.Session:
    return Client(raise_for_status=False, retry_condition=transient).session


META_ADS_OBJECTS = windowed_source(OBJECTS_SOURCE, _default_session)
META_ADS_INSIGHTS = windowed_source(INSIGHTS_SOURCE, _default_session)
META_ADS_BREAKDOWNS = windowed_source(BREAKDOWNS_SOURCE, _default_session)
META_ADS_HOURLY = windowed_source(HOURLY_SOURCE, _default_session)
