"""Klaviyo for one window (ADR 0058).

``KLAVIYO`` is the source's public interface: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator and keeps no cursor.
``KLAVIYO_FLOW_REPORTS`` is a second source of one windowed table, the flow
series report for the account's days the window touches
(``klaviyo.reports``). Klaviyo allows that report 225 requests a day, and a
month of it reads as fast as a day, so its consumer reads it in longer
windows than a day of events can take.

``read`` returns one dlt resource per table, each reading Klaviyo's JSON:API
through dlt's REST client (``klaviyo.api``):

* **Snapshots**, read in full and replaced by every load that asks for
  them: the definitions in ``klaviyo.entities.ENTITIES``, list and segment
  membership, and the campaign values report over the last 365 days. A
  record Klaviyo no longer returns, such as a deleted flow or a profile that
  left a list, is gone after the next read. ``profile_ids`` lists every
  profile Klaviyo has now and prunes ``profiles`` of deleted and merged
  ones (``klaviyo.events``). Membership is read 100
  profiles a request, several lists at a time (``klaviyo.membership``); on a
  large account it takes far longer than the rest.
* **Windowed** tables, merged on their keys: events, their attributions and
  the profiles behind conversions, by event ``datetime`` in ``[start,
  end)`` (``klaviyo.events``). Reading a window twice is harmless.

The conversion metric, from ``klaviyo.json`` or the account's one metric
named Placed Order, is looked up only when a table that needs it is read.
A value that no longer fits its declared type fails the load.
"""

from collections.abc import Callable, Iterator, Mapping
from datetime import datetime
from functools import cache

import dlt
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.sources.helpers.rest_client.client import RESTClient

from analytics_ingestion.kit import windowed
from analytics_ingestion.klaviyo.api import (
    SOURCE,
    Entity,
    Settings,
    Table,
    documents,
    entity_table,
    records,
    resource_object,
    rest_client,
)
from analytics_ingestion.klaviyo.entities import ENTITIES
from analytics_ingestion.klaviyo.events import (
    ATTRIBUTIONS,
    EVENTS_TABLE,
    PROFILE_IDS,
    PROFILES_TABLE,
    attribution_rows,
    event_rows,
    pages,
    profile_ids,
    profile_rows,
)
from analytics_ingestion.klaviyo.membership import members
from analytics_ingestion.klaviyo.reports import (
    CAMPAIGN_VALUES,
    FLOW_DAILY,
    account_days,
    campaign_values,
    conversion_metric,
    flow_daily,
)

__all__ = ["KLAVIYO", "KLAVIYO_FLOW_REPORTS", "SOURCE", "TABLES", "read"]

TABLES: tuple[Table, ...] = (
    *(entity_table(entity) for entity in ENTITIES),
    CAMPAIGN_VALUES,
    EVENTS_TABLE,
    ATTRIBUTIONS,
    PROFILES_TABLE,
    PROFILE_IDS,
)
_BY_NAME = {table.name: table for table in TABLES}
Rows = Iterator[dict[str, object]]


def _created(rows: Iterator[object]) -> Iterator[object]:
    """``rows``, after a marker that creates the table when there are none."""
    yield dlt.mark.materialize_table_schema()
    yield from rows


def _rows(client: RESTClient, entity: Entity) -> Rows:
    """Every record of a top-level entity."""
    for document in documents(client, entity.path, entity.params()):
        for item in records(document):
            yield entity.row(item)


def _included(client: RESTClient, child: Entity) -> Rows:
    """Every record of a child its parent's pages include
    (``include=<relationship>``), under the record that lists it."""
    parent = next(e for e in ENTITIES if child.parent and e.table == child.parent.table)
    include = child.parent.include if child.parent else None
    params = {
        **parent.params(),
        "include": str(include),
        f"fields[{child.type}]": ",".join(f.name for f in child.fields),
    }
    for document in documents(client, parent.path, params):
        owner: dict[str, str] = {}
        for item in records(document):
            found = resource_object(item)
            listed = resource_object(
                resource_object(found.get("relationships")).get(str(include))
            )
            for related in records(listed):
                owner[str(resource_object(related).get("id"))] = str(found.get("id"))
        for item in records(document, "included"):
            found = resource_object(item)
            if found.get("type") == child.type:
                yield child.row(item, owner.get(str(found.get("id"))))


def _hinted(name: str, resource: DltResource) -> DltResource:
    return _BY_NAME[name].hinted(resource)


def _definitions(
    client: RESTClient, connect: Callable[[], RESTClient], settings: Settings
) -> Iterator[DltResource]:
    """One snapshot resource per entity; membership through its parent,
    skipping the excluded lists."""
    for entity in ENTITIES:
        parent = entity.parent
        if parent is None:
            rows = _rows(client, entity)
        elif parent.include is not None:
            rows = _included(client, entity)
        else:
            owner = next(e for e in ENTITIES if e.table == parent.table)
            lists = parent.table == "lists"
            skipped = settings.excluded_list_ids if lists else frozenset[str]()
            rows = members(connect, entity, owner, skipped)
        yield _hinted(entity.table, dlt.resource(_created(rows), name=entity.table))


def _activity(
    client: RESTClient,
    settings: Settings,
    metric: Callable[[], str],
    window: tuple[datetime, datetime],
) -> Iterator[DltResource]:
    """Events, attributions and conversion profiles from one read of the
    window's pages of events."""
    found = pages(
        client, window, settings.excluded_metric_ids, settings.included_metric_ids
    )
    events = dlt.resource(found, name="event_pages")

    def step(
        rows: Callable[[Mapping[str, object]], Rows],
    ) -> Callable[[Mapping[str, object]], Iterator[object]]:
        # Every window has a first page, so each table is created.
        def created(page: Mapping[str, object]) -> Iterator[object]:
            return _created(rows(page))

        return created

    def conversions(page: Mapping[str, object]) -> Rows:
        yield from profile_rows(client, page, metric())

    for name, rows in (
        (EVENTS_TABLE.name, event_rows),
        (ATTRIBUTIONS.name, attribution_rows),
        (PROFILES_TABLE.name, conversions),
    ):
        found = dlt.transformer(step(rows), data_from=events, name=name)
        yield _hinted(name, found)


@dlt.source(name=SOURCE, max_table_nesting=0)
def klaviyo(
    settings: Settings, start: datetime, end: datetime
) -> Iterator[DltResource]:
    client = rest_client(settings.api_key)
    metric = cache(lambda: conversion_metric(client, settings))

    def values() -> Rows:
        yield from campaign_values(client, metric())

    yield from _definitions(client, lambda: rest_client(settings.api_key), settings)
    found = dlt.resource(_created(values()), name=CAMPAIGN_VALUES.name)
    yield _hinted(CAMPAIGN_VALUES.name, found)
    listed = dlt.resource(_created(profile_ids(client)), name=PROFILE_IDS.name)
    yield _hinted(PROFILE_IDS.name, listed)
    yield from _activity(client, settings, metric, (start, end))


def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
    """Every table: the windowed ones over ``[start, end)``, the snapshots in
    full. Settings fail before any request."""
    settings = Settings.read(env)
    return klaviyo(settings, start, end)


KLAVIYO = windowed.WindowedSource(
    SOURCE, tuple(table.manifest for table in TABLES), read
)
FLOW_REPORTS = "klaviyo_flow_reports"


@dlt.source(name=FLOW_REPORTS, max_table_nesting=0)
def flow_reports(settings: Settings, start: datetime, end: datetime) -> DltResource:
    client = rest_client(settings.api_key)

    def flows() -> Rows:
        metric = conversion_metric(client, settings)
        yield from flow_daily(client, metric, account_days(client, start, end))

    found = dlt.resource(_created(flows()), name=FLOW_DAILY.name)
    return FLOW_DAILY.hinted(found)


def read_flow_reports(
    env: Mapping[str, str], start: datetime, end: datetime
) -> DltSource:
    """The flow series report for the account's days ``[start, end)``
    touches. Settings fail before any request."""
    return flow_reports(Settings.read(env), start, end)


KLAVIYO_FLOW_REPORTS = windowed.WindowedSource(
    FLOW_REPORTS, (FLOW_DAILY.manifest,), read_flow_reports
)
