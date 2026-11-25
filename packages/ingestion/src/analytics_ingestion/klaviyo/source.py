"""Klaviyo for one window (ADR 0058).

``KLAVIYO`` is the source's public interface: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator and keeps no cursor.

``read`` returns one dlt resource per table, each reading Klaviyo's JSON:API
through dlt's REST client (``klaviyo.api``):

* **Snapshots**, read in full and replaced by every load that asks for
  them: the definitions in ``klaviyo.entities.ENTITIES``, list and segment
  membership, and the campaign values report over the last 365 days. A
  record Klaviyo no longer returns, such as a deleted flow or a profile that
  left a list, is gone after the next read. Membership is read once per list
  and segment, 100 profiles a request, so on a large account it takes far
  longer than the rest; a consumer reads it less often.
* **Windowed** tables, merged on their keys: events, their attributions and
  the profiles behind conversions, by event ``datetime`` in ``[start,
  end)`` (``klaviyo.events``), and the flow series report for the account's
  days the window touches (``klaviyo.reports``). Reading a window twice is
  harmless.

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
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.rest_client.client import RESTClient

from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.klaviyo.api import (
    DATASET,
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
    PROFILES_TABLE,
    attribution_rows,
    event_rows,
    pages,
    profile_rows,
)
from analytics_ingestion.klaviyo.reports import (
    CAMPAIGN_VALUES,
    FLOW_DAILY,
    account_days,
    campaign_values,
    conversion_metric,
    flow_daily,
)

__all__ = ["DATASET", "KLAVIYO", "SOURCE", "TABLES", "pipeline", "read"]

TABLES: tuple[Table, ...] = (
    *(entity_table(entity) for entity in ENTITIES),
    CAMPAIGN_VALUES,
    EVENTS_TABLE,
    ATTRIBUTIONS,
    PROFILES_TABLE,
    FLOW_DAILY,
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


def _under(client: RESTClient, child: Entity, parent: Entity) -> Rows:
    """Every record of ``child`` under each record of ``parent``, which is
    read for its ids and not stored."""
    for document in documents(client, parent.path, {f"fields[{parent.type}]": "id"}):
        for record in records(document):
            parent_id = str(resource_object(record).get("id"))
            pages = documents(client, child.under(parent_id), child.params())
            for page in pages:
                for item in records(page):
                    yield child.row(item, parent_id)


def _hinted(name: str, resource: DltResource) -> DltResource:
    return _BY_NAME[name].hinted(resource)


def _definitions(client: RESTClient) -> Iterator[DltResource]:
    """One snapshot resource per entity; membership through its parent."""
    for entity in ENTITIES:
        parent = entity.parent
        if parent is None:
            rows = _rows(client, entity)
        elif parent.include is not None:
            rows = _included(client, entity)
        else:
            owner = next(e for e in ENTITIES if e.table == parent.table)
            rows = _under(client, entity, owner)
        yield _hinted(entity.table, dlt.resource(_created(rows), name=entity.table))


def _activity(
    client: RESTClient, metric: Callable[[], str], start: datetime, end: datetime
) -> Iterator[DltResource]:
    """Events, attributions and conversion profiles from one read of the
    window's pages of events, and the flow series report."""
    events = dlt.resource(pages(client, start, end), name="event_pages")

    def step(
        rows: Callable[[Mapping[str, object]], Rows],
    ) -> Callable[[Mapping[str, object]], Iterator[object]]:
        # Every window has a first page, so each table is created.
        def created(page: Mapping[str, object]) -> Iterator[object]:
            return _created(rows(page))

        return created

    def conversions(page: Mapping[str, object]) -> Rows:
        yield from profile_rows(client, page, metric())

    def flows() -> Rows:
        yield from flow_daily(client, metric(), account_days(client, start, end))

    for name, rows in (
        (EVENTS_TABLE.name, event_rows),
        (ATTRIBUTIONS.name, attribution_rows),
        (PROFILES_TABLE.name, conversions),
    ):
        found = dlt.transformer(step(rows), data_from=events, name=name)
        yield _hinted(name, found)
    yield _hinted("flow_daily", dlt.resource(_created(flows()), name="flow_daily"))


@dlt.source(name=SOURCE, max_table_nesting=0)
def klaviyo(
    client: RESTClient, settings: Settings, start: datetime, end: datetime
) -> Iterator[DltResource]:
    metric = cache(lambda: conversion_metric(client, settings))

    def values() -> Rows:
        yield from campaign_values(client, metric())

    yield from _definitions(client)
    found = dlt.resource(_created(values()), name=CAMPAIGN_VALUES.name)
    yield _hinted(CAMPAIGN_VALUES.name, found)
    yield from _activity(client, metric, start, end)


def pipeline(env: Mapping[str, str]) -> Pipeline:
    return target(env, SOURCE).source_pipeline(DATASET)


def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
    """Every table: the windowed ones over ``[start, end)``, the snapshots in
    full. Settings fail before any request."""
    settings = Settings.read(env)
    return klaviyo(rest_client(settings.api_key), settings, start, end)


KLAVIYO = windowed.WindowedSource(
    SOURCE, tuple(table.manifest for table in TABLES), pipeline, read
)
