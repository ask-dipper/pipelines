"""Klaviyo events for a window, with what they bring along.

* ``events``: every event whose ``datetime`` falls in the window, with its
  metric and profile ids, which come in each event's relationships, and its
  free-form ``event_properties`` as JSON, 1,000 a page. A large account
  records hundreds of thousands a day, mostly opens and receipts; a consumer
  keeps a run small with a shorter window.
* ``event_attributions``: the campaign or flow message Klaviyo credits with
  an event, such as a Placed Order, included in the events' pages.
* ``profiles``: the profiles the window's conversion events are for, with
  their custom properties and consent (``subscriptions``) as JSON, read 100
  ids a request. Not every profile updated in the window, nor every profile
  with an event: imports and consent syncs update over a hundred thousand a
  day on a large account, and most events are opens and receipts.
* ``profile_ids``: every profile Klaviyo has now, ids only, a snapshot
  that prunes ``profiles``. Klaviyo reports no deleted or merged profiles,
  but lists them no more, so a load of it deletes their rows from
  ``profiles`` (``kit.prune``). A deleted profile's events stay: Klaviyo
  keeps them, redacted, as it keeps a merged profile's under its old id.

The first three come from the same pages of events, read once a load. Events of
the metrics ``klaviyo.json`` excludes, such as a bulk sync, are not read,
nor are aggregate metrics, which have no events.
"""

from collections.abc import Iterator, Mapping
from dataclasses import replace
from datetime import datetime

from dlt.common.schema.typing import TColumnSchema
from dlt.sources.helpers.rest_client.client import RESTClient
from requests import HTTPError

from analytics_ingestion.klaviyo.api import (
    Entity,
    Field,
    Relationship,
    Settings,
    Table,
    documents,
    entity_table,
    iso,
    more_pages,
    records,
    related_id,
    resource_object,
    text_key,
)

EVENTS = Entity(
    table="events",
    path="events",
    type="event",
    description="Events, such as Placed Order or Opened Email, by their datetime.",
    fields=(
        Field("datetime", "timestamp", "When the event happened."),
        Field("uuid", "text", "Klaviyo's unique identifier for the event."),
        Field(
            "event_properties",
            "json",
            "Free-form properties the sender attached, such as order value and "
            "items; may hold personal data.",
        ),
    ),
    relationships=(
        Relationship("metric_id", "metric", "metric", "Metric (event type) id."),
        Relationship("profile_id", "profile", "profile", "Profile the event is for."),
    ),
)
PROFILES = Entity(
    table="profiles",
    path="profiles",
    type="profile",
    description=("Profiles the conversion events of a window are for. Personal data."),
    fields=(
        Field("email", "text", "Email address."),
        Field("phone_number", "text", "Phone number in E.164 format."),
        Field("external_id", "text", "Id the brand's own systems use."),
        Field("first_name", "text", "First name."),
        Field("last_name", "text", "Last name."),
        Field("organization", "text", "Company or organization."),
        Field("locale", "text", "IETF BCP 47 locale, such as en-US."),
        Field("title", "text", "Job title."),
        Field("image", "text", "URL of a profile image."),
        Field("created", "timestamp", "When the profile was created."),
        Field("updated", "timestamp", "When the profile was last updated."),
        Field("last_event_date", "timestamp", "When the profile's last event was."),
        Field("location", "json", "Address, city, region, country, zip and zone."),
        Field("properties", "json", "Custom properties, as the brand set them."),
        Field(
            "subscriptions",
            "json",
            "Email, SMS and push consent, with suppressions, as Klaviyo returns it.",
        ),
    ),
    params_extra=(
        ("additional-fields[profile]", "subscriptions"),
        ("page[size]", "100"),
    ),
)


def _related(name: str, description: str) -> TColumnSchema:
    return {"name": name, "data_type": "text", "description": description}


ATTRIBUTION_RELATIONSHIPS = (
    ("attributed_event_id", "attributed-event", "Event credited, such as a click."),
    ("campaign_id", "campaign", "Campaign credited; null for a flow."),
    ("campaign_message_id", "campaign-message", "Campaign message credited."),
    ("flow_id", "flow", "Flow credited; null for a campaign."),
    ("flow_message_id", "flow-message", "Flow message credited."),
    ("flow_message_variation_id", "flow-message-variation", "A/B variation."),
)
ATTRIBUTIONS = Table(
    "event_attributions",
    (
        text_key("event_id", "Event the attribution is for, such as a Placed Order."),
        text_key("id", "Klaviyo attribution id."),
        *(_related(c, d) for c, _, d in ATTRIBUTION_RELATIONSHIPS),
    ),
    "The campaign or flow message Klaviyo credits with each event, read with "
    "the events of the window.",
    "datetime",
    distinct=True,
)
# Klaviyo pages events in datetime order without repeats.
EVENTS_TABLE = replace(entity_table(EVENTS, "datetime"), distinct=True)
# Read through the window's conversion events. Pruning compares ``updated``:
# a profile changed after a listing began may be missing from it.
PROFILES_TABLE = entity_table(PROFILES, "updated")
PROFILE_IDS = Table(
    "profile_ids",
    (text_key("id", "Identity of a profile Klaviyo has now."),),
    "Every profile Klaviyo has now; profiles it no longer lists were deleted "
    "or merged away, and their rows are deleted from profiles.",
    prunes=PROFILES_TABLE.name,
)


def selected_metrics(client: RESTClient, settings: Settings) -> list[str] | None:
    """Resolve exclusions once, even if multiple readers share the work."""
    if settings.included_metric_ids:
        return sorted(settings.included_metric_ids)
    if not settings.excluded_metric_ids:
        return None
    selected: list[str] = []
    for document in documents(client, "metrics", {"fields[metric]": "name"}):
        for item in records(document):
            identity = resource_object(item).get("id")
            if (
                not isinstance(identity, str)
                or not identity.isascii()
                or not identity.isalnum()
            ):
                raise ValueError("Invalid Klaviyo metric ID")
            if identity not in settings.excluded_metric_ids:
                selected.append(identity)
    return selected


def pages(
    client: RESTClient, window: tuple[datetime, datetime], metrics: list[str] | None
) -> Iterator[dict[str, object]]:
    """One filter per selected metric, or one unfiltered chain for all events."""
    # The filter takes whole seconds, so check events against the same bounds.
    start, end = (bound.replace(microsecond=0) for bound in window)
    bounds = f"greater-or-equal(datetime,{iso(start)}),less-than(datetime,{iso(end)})"
    params = {
        "fields[event]": ",".join(f.name for f in EVENTS.fields),
        "include": "attributions",
        "sort": "datetime",
        "page[size]": "1000",
    }

    def checked(
        chain: Iterator[dict[str, object]], metric: str | None
    ) -> Iterator[dict[str, object]]:
        for page in chain:
            for item in records(page):
                record = resource_object(item)
                value = resource_object(record.get("attributes")).get("datetime")
                try:
                    at = (
                        datetime.fromisoformat(value)
                        if isinstance(value, str)
                        else None
                    )
                except ValueError:
                    at = None
                if at is None or at.tzinfo is None or not start <= at < end:
                    raise ValueError(
                        "Klaviyo event missing or outside its requested time range"
                    )
                if (
                    metric is not None
                    and related_id(
                        resource_object(record.get("relationships")), "metric"
                    )
                    != metric
                ):
                    raise ValueError("Klaviyo returned an event for a different metric")
            yield page

    if metrics is None:
        yield from checked(
            documents(client, EVENTS.path, {**params, "filter": f"and({bounds})"}), None
        )
        return
    for metric in metrics:
        only = f'and(equals(metric_id,"{metric}"),{bounds})'
        yield from checked(_metric_pages(client, {**params, "filter": only}), metric)


# What Klaviyo answers, with a 400, for an aggregate metric's events.
AGGREGATE = "Metrics of type aggregate are not supported"


def _metric_pages(
    client: RESTClient, params: Mapping[str, str]
) -> Iterator[dict[str, object]]:
    """The pages of one metric's events, or none for an aggregate metric.
    Klaviyo keeps only totals for those, so the events API refuses them and
    an unfiltered read never returns them; the metrics API does not say
    which metrics are aggregates."""
    chain = documents(client, EVENTS.path, params)
    try:
        first = next(chain)
    except HTTPError as error:
        if error.response is None or error.response.status_code != 400:
            raise
        if AGGREGATE not in str(error):
            raise
        return
    yield first
    # A refusal after any page is a broken chain, never an aggregate.
    yield from chain


def event_rows(page: Mapping[str, object]) -> Iterator[dict[str, object]]:
    for item in records(page):
        yield EVENTS.row(item)


def attribution_rows(page: Mapping[str, object]) -> Iterator[dict[str, object]]:
    for item in records(page, "included"):
        found = resource_object(item)
        if found.get("type") != "attribution":
            continue
        relationships = resource_object(found.get("relationships"))
        yield {
            "event_id": related_id(relationships, "event"),
            "id": found.get("id"),
            **{
                c: related_id(relationships, n) for c, n, _ in ATTRIBUTION_RELATIONSHIPS
            },
        }


PROFILE_BATCH = 100


def profile_rows(
    client: RESTClient, page: Mapping[str, object], metric: str, pending: set[str]
) -> Iterator[dict[str, object]]:
    """Share a bounded set across pages, flushing at each metric chain's end."""
    for item in records(page):
        relationships = resource_object(resource_object(item).get("relationships"))
        identity = related_id(relationships, "profile")
        if identity is not None and related_id(relationships, "metric") == metric:
            pending.add(identity)
            if len(pending) == PROFILE_BATCH:
                yield from _profiles(client, pending)
    if pending and not more_pages(page):
        yield from _profiles(client, pending)


def _profiles(client: RESTClient, pending: set[str]) -> Iterator[dict[str, object]]:
    listed = ",".join(f'"{identity}"' for identity in sorted(pending))
    pending.clear()
    params = {**PROFILES.params(), "filter": f"any(id,[{listed}])"}
    for document in documents(client, PROFILES.path, params):
        for item in records(document):
            yield PROFILES.row(item)
