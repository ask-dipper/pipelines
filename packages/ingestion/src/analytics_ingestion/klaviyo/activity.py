"""Klaviyo activity for a window of days: events, profiles and flow figures.

A run reads one window of whole days in client.yaml's ``reporting_time_zone``
and nothing else; it keeps no backfill or retry logic of its own. Dagster
asks for a window with the job's ``start`` and ``end`` settings, or leaves
them out to read recent days (``kit.window``): the ``LOOKBACK_DAYS`` before
the last day recent runs covered, through today, at most ``MAX_DAYS`` a run.
A requested window longer than ``MAX_DAYS`` is cut into pieces, each loaded
before the next is read.

* ``events``: every event whose ``datetime`` falls in the window, with its
  metric and profile ids and its free-form ``event_properties`` as JSON,
  1,000 a page. A large account records hundreds of thousands a day, mostly
  opens and receipts; a consumer keeps each run small with a shorter window.
  Merged on Klaviyo id, so a reread window updates rows and never duplicates
  them.
* ``event_attributions``: the campaign or flow message Klaviyo credits with
  an event, such as a Placed Order, read with the events.
* ``profiles``: the profiles the window's conversion events are for, with
  their custom properties and consent (``subscriptions``) as JSON, read 100
  ids a request. Not every profile updated in the window, nor every profile
  with an event: imports and consent syncs update over a hundred thousand a
  day on a large account, and most events are opens and receipts. Merged on id, so the
  newest read wins. Klaviyo does not report deleted or merged
  profiles; their rows stay.
* ``flow_daily``: the flow series report by day (``klaviyo.reports``).

An event Klaviyo records long after its ``datetime``, such as an import, is
missed unless its window is read again.
"""

from collections.abc import Iterator, Mapping
from datetime import UTC, datetime, time, timedelta
from zoneinfo import ZoneInfo

import dlt
from analytics_client_config import load as load_client
from dlt.common.schema.typing import TColumnSchema

from analytics_ingestion.client import not_listed
from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.dagster import Metadata
from analytics_ingestion.kit.runtime import target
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
from analytics_ingestion.klaviyo.api import (
    DATASET,
    SOURCE,
    Entity,
    Field,
    Relationship,
    Settings,
    Table,
    documents,
    iso,
    records,
    related_id,
    resource_object,
    rest_client,
    several,
)
from analytics_ingestion.klaviyo.reports import (
    FLOW_DAILY,
    conversion_metric,
    flow_daily,
)

COVERAGE = "klaviyo.activity"
LOOKBACK_DAYS = 2
MAX_DAYS = 7
REREAD = Reread(lookback=LOOKBACK_DAYS, max_days=MAX_DAYS)
SCOPE = "activity"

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
    description="Profiles the loaded events are for. Personal data.",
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


def _key(name: str, description: str) -> TColumnSchema:
    return {
        "name": name,
        "data_type": "text",
        "nullable": False,
        "primary_key": True,
        "description": description,
    }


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
        _key("event_id", "Event the attribution is for, such as a Placed Order."),
        _key("id", "Klaviyo attribution id."),
        *(_related(c, d) for c, _, d in ATTRIBUTION_RELATIONSHIPS),
    ),
    ("event_id", "id"),
    "The campaign or flow message Klaviyo credits with each event.",
)
EVENTS_TABLE = Table(
    EVENTS.table, tuple(EVENTS.columns()), EVENTS.key, EVENTS.description
)
PROFILES_TABLE = Table(
    PROFILES.table, tuple(PROFILES.columns()), PROFILES.key, PROFILES.description
)
TABLES = (EVENTS_TABLE, ATTRIBUTIONS, PROFILES_TABLE, FLOW_DAILY)


def window(days: Days, zone: str) -> tuple[datetime, datetime]:
    """The instants a window of days covers, the end excluded."""
    tz = ZoneInfo(zone)
    start = datetime.combine(days.start, time(), tz)
    end = datetime.combine(days.end + timedelta(days=1), time(), tz)
    return start.astimezone(UTC), end.astimezone(UTC)


def _events(span: tuple[datetime, datetime]) -> dict[str, str]:
    """Every event in the window, with its included attributions, at the
    largest page. Metric and profile ids come in each event's relationships,
    so those records are not included."""
    start, end = iso(span[0]), iso(span[1])
    return {
        "fields[event]": ",".join(f.name for f in EVENTS.fields),
        "include": "attributions",
        "filter": f"and(greater-or-equal(datetime,{start}),less-than(datetime,{end}))",
        "sort": "datetime",
        "page[size]": "1000",
    }


PROFILE_BATCH = 100


def _profiles(ids: list[str]) -> dict[str, str]:
    """Up to ``PROFILE_BATCH`` profiles by id."""
    listed = ",".join(f'"{identity}"' for identity in ids)
    return {**PROFILES.params(), "filter": f"any(id,[{listed}])"}


def _profile_ids(document: Mapping[str, object], metric: str) -> Iterator[str]:
    """The profiles one page's events of ``metric`` are for."""
    for item in records(document):
        relationships = resource_object(resource_object(item).get("relationships"))
        identity = related_id(relationships, "profile")
        if identity is not None and related_id(relationships, "metric") == metric:
            yield identity


def event_rows(document: Mapping[str, object]) -> Iterator[object]:
    """One page of events: its events, then the attributions it includes,
    each marked for its table."""
    for item in records(document):
        yield EVENTS_TABLE.mark(EVENTS.row(item))
    for item in records(document, "included"):
        found = resource_object(item)
        if found.get("type") != "attribution":
            continue
        relationships = resource_object(found.get("relationships"))
        yield ATTRIBUTIONS.mark(
            {
                "event_id": related_id(relationships, "event"),
                "id": found.get("id"),
                **{
                    c: related_id(relationships, n)
                    for c, n, _ in ATTRIBUTION_RELATIONSHIPS
                },
            }
        )


def load(
    env: Mapping[str, str],
    request: DayRequest | None = None,
    *,
    now: datetime | None = None,
) -> Metadata:
    """One window: recent days, or the ``request``; settings fail before any
    request. Tests supply ``now``."""
    destination = target(env, SOURCE)
    settings = Settings.read(env)
    config = load_client(env)
    options = config.sources.klaviyo
    if options is None:
        raise ValueError(not_listed(SOURCE, env))
    zone = config.reporting_time_zone
    started = now or datetime.now(UTC)
    first = (
        None if options.schedule is None else local_day(options.schedule.start, zone)
    )
    client = rest_client(settings.api_key)
    metric = conversion_metric(client, settings)
    read: list[Days] = []

    def rows() -> Iterator[object]:
        state = dlt.current.resource_state()
        days = REREAD.days(
            request, first, covered_through(state, SOURCE), local_day(started, zone)
        )
        if days is None:
            return  # schedule.start is in the future; nothing to read yet.
        read.append(days)
        span = window(days, zone)
        profiles: dict[str, None] = {}
        for document in documents(client, EVENTS.path, _events(span)):
            profiles.update(dict.fromkeys(_profile_ids(document, metric)))
            yield from event_rows(document)
        ids = sorted(profiles)
        for at in range(0, len(ids), PROFILE_BATCH):
            batch = ids[at : at + PROFILE_BATCH]
            for document in documents(client, PROFILES.path, _profiles(batch)):
                for item in records(document):
                    yield PROFILES_TABLE.mark(PROFILES.row(item))
        for row in flow_daily(client, metric, (days.start, days.end)):
            yield FLOW_DAILY.mark(row)
        # State loads with the package, so a failed run repeats the window.
        days.save(state)

    pipeline = destination.source_pipeline(DATASET, scope=SCOPE)
    writes = open_writes(pipeline)
    info = writes.run([several("klaviyo_activity", TABLES, rows)])
    days = next(iter(read), None)
    coverage.publish_days(pipeline, COVERAGE, covered_day(days), zone, started=started)
    counts = row_counts(pipeline)
    return {
        **{f"{t.name}_rows": counts.get(t.name, 0) for t in TABLES},
        **window_metadata(days),
        "conversion_metric_id": metric,
        "load_ids": list(info.loads_ids),
    }
