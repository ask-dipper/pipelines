"""Postscript SMS subscribers and keywords for one window of update times
(ADR 0058).

``POSTSCRIPT`` is the source's public interface: its manifest, ``TABLES``,
and ``kit.windowed.load``. It imports no orchestrator and keeps no cursor.

``read`` is the whole source: one dlt ``rest_api`` config for Postscript's
v2 API, ``GET /api/v2/subscribers`` and ``GET /api/v2/keywords``. Those are
the only lists the API has; campaigns, flows, messages and their results
cannot be listed.

* ``subscribers`` reads every subscriber whose ``updated_at`` falls in the
  window, merged on its ``id``, so a subscriber who opts out or changes
  later lands once, at the latest state.
* ``subscriber_ids`` lists every subscriber Postscript has now, replaced by
  each load. It prunes ``subscribers``: a subscriber it no longer lists was
  removed in Postscript, and the load deletes it from raw (``kit.prune``).
* ``keywords`` is the shop's keywords, a snapshot replaced by each load.

Postscript pages subscribers 25 at a time by page number, with no page size
to ask for and no reliable order, until the ``page_info.total_pages`` it
reports. So the window is read an hour at a time, and the id listing a
month of joins at a time, several slices at once (dlt's ``parallelized``),
which keeps them under Postscript's 15 requests a second per key. The list
answers only the default subscription type; ``subscription_type=all`` and
``sort=created_at__asc`` fail with HTTP 500 (live, 2026-11-27). dlt retries
429s and server errors with backoff.

Objects are flattened into columns (``subscriptions__promotional__can_send``);
``properties``, ``data`` and ``tags`` stay JSON. Only the columns declared
here load: a field Postscript adds is dropped until it is declared.
Postscript's times carry no offset; they are UTC.

``postscript.json`` holds the shop's private API key.
"""

from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime, timedelta

import dlt
from dlt.common.data_types import TDataType
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.rest_client.auth import BearerTokenAuth
from dlt.sources.helpers.rest_client.paginators import PageNumberPaginator
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig

from analytics_ingestion.kit.parse import declared, json_object
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.schema import DECLARED_ONLY, columns
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.kit.windowed import Table, WindowedSource
from analytics_ingestion.settings_forms import POSTSCRIPT as SETTINGS

SOURCE = "postscript"
DATASET = "raw_postscript"
BASE_URL = "https://api.postscript.io/api/v2/"
SUBSCRIBERS = "subscribers"
SUBSCRIBER_IDS = "subscriber_ids"
KEYWORDS = "keywords"
KEY = ("id",)
# The window is read in slices of this length, several at once.
SLICE = timedelta(hours=1)
# The id listing reads joins by calendar month from before Postscript's first
# shop to well after now, each month its own slice.
FIRST_JOIN = datetime(2018, 1, 1, tzinfo=UTC)
LAST_JOIN = datetime(2100, 1, 1, tzinfo=UTC)

Fields = Mapping[str, tuple[TDataType, str]]

SUBSCRIBER_FIELDS: Fields = {
    "id": ("text", "Postscript subscriber identity; merge key."),
    "ps_id": ("bigint", "Postscript's on-site tracking ID for the subscriber."),
    "email": ("text", "The subscriber's email address."),
    "phone_number": ("text", "The subscriber's phone number, E.164."),
    "shopify_customer_id": ("bigint", "Shopify customer ID; 0 when there is none."),
    "created_at": ("timestamp", "When the subscriber joined."),
    "updated_at": ("timestamp", "When Postscript last changed them; the window."),
    "subscriptions__promotional__can_send": (
        "bool",
        "Whether the shop may send them marketing messages.",
    ),
    "subscriptions__transactional__can_send": (
        "bool",
        "Whether the shop may send them transactional messages.",
    ),
    "properties": ("json", "Subscriber properties, a JSON object."),
    "data": ("json", "Other subscriber data, a JSON object."),
    "tags": ("json", "Tags on the subscriber, a JSON list."),
}
SUBSCRIBER_ID_FIELDS: Fields = {"id": ("text", "Postscript subscriber identity.")}
KEYWORD_FIELDS: Fields = {
    "id": ("text", "Postscript keyword identity."),
    "keyword": ("text", "The keyword subscribers text in."),
    "triggered_count": ("bigint", "Times the keyword was texted."),
    "created_at": ("timestamp", "When the keyword was created."),
    "updated_at": ("timestamp", "When the keyword last changed."),
}

# The manifest: what this source can load, for any orchestrator.
TABLES = (
    Table(
        SUBSCRIBERS,
        KEY,
        window_field="updated_at",
        description="Postscript SMS subscribers by update time, each at its "
        "latest state, opted out ones included.",
    ),
    Table(
        SUBSCRIBER_IDS,
        KEY,
        None,
        "Every subscriber Postscript has now; subscribers it no longer lists "
        "are deleted.",
        prunes=SUBSCRIBERS,
    ),
    Table(
        KEYWORDS,
        KEY,
        None,
        "The shop's Postscript keywords as they are now.",
    ),
)


def pipeline(env: Mapping[str, str]) -> Pipeline:
    return target(env, SOURCE).source_pipeline(DATASET)


def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
    """Subscribers changed in ``[start, end)``, and every subscriber id and
    keyword. Settings fail before any request."""
    config: RESTAPIConfig = {
        "client": {
            "base_url": BASE_URL,
            "auth": BearerTokenAuth(text_value(SETTINGS.read(env), "api_key")),
            "headers": {"Accept": "application/json"},
        },
        "resources": [
            _slices("hours", _hours(start, end)),
            _slices("months", _months(FIRST_JOIN, LAST_JOIN)),
            _subscribers(SUBSCRIBERS, SUBSCRIBER_FIELDS, "hours", "updated_at"),
            _subscribers(SUBSCRIBER_IDS, SUBSCRIBER_ID_FIELDS, "months", "created_at"),
            {
                "name": KEYWORDS,
                "primary_key": list(KEY),
                "write_disposition": "replace",
                "columns": columns(KEYWORD_FIELDS, KEY),
                "schema_contract": DECLARED_ONLY,
                "endpoint": {
                    "path": "keywords",
                    "data_selector": "keywords",
                    "paginator": "single_page",
                },
                "processing_steps": [{"map": _keep(KEYWORDS, KEYWORD_FIELDS)}],
            },
        ],
    }
    return rest_api_source(config, name=SOURCE)


Slice = dict[str, str]


def _slices(name: str, slices: list[Slice]) -> dlt.sources.DltResource:
    """A resource of ``[gte, lt)`` slices, read by a subscriber list each."""

    def slices_of() -> Iterator[list[Slice]]:
        yield slices

    return dlt.resource(slices_of, name=name, selected=False)()


def _hours(start: datetime, end: datetime) -> list[Slice]:
    """``[start, end)`` an hour at a time; the last may be shorter."""
    found: list[Slice] = []
    at = start
    while at < end:
        found.append({"gte": _iso(at), "lt": _iso(min(at + SLICE, end))})
        at += SLICE
    return found


def _months(start: datetime, end: datetime) -> list[Slice]:
    """``[start, end)`` a calendar month at a time."""
    found: list[Slice] = []
    at = start
    while at < end:
        following = datetime(at.year + at.month // 12, at.month % 12 + 1, 1, tzinfo=UTC)
        found.append({"gte": _iso(at), "lt": _iso(following)})
        at = following
    return found


def _subscribers(
    name: str, fields: Fields, slices: str, field: str
) -> EndpointResource:
    """Subscribers whose ``field`` falls in each of ``slices``, page by
    page, several slices at once."""
    return {
        "name": name,
        "primary_key": list(KEY),
        "write_disposition": "merge" if name == SUBSCRIBERS else "replace",
        "columns": columns(fields, KEY),
        "schema_contract": DECLARED_ONLY,
        "parallelized": True,
        "endpoint": {
            "path": "subscribers",
            "data_selector": "subscribers",
            "params": {
                f"{field}__gte": f"{{resources.{slices}.gte}}",
                f"{field}__lt": f"{{resources.{slices}.lt}}",
            },
            "paginator": PageNumberPaginator(
                base_page=1, page_param="page", total_path="page_info.total_pages"
            ),
        },
        "processing_steps": [{"map": _keep(name, fields)}],
    }


def _keep(name: str, fields: Fields) -> Callable[[object], dict[str, object]]:
    """A dlt map step: the declared columns of one record, its objects
    flattened as dlt would."""

    def keep(item: object) -> dict[str, object]:
        record = json_object(item)
        if record is None or not record.get("id"):
            raise ValueError(f"Postscript {name} returned a record without an id")
        return declared(record, fields)

    return keep


def _iso(moment: datetime) -> str:
    """UTC ISO 8601 with an explicit offset."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


POSTSCRIPT = WindowedSource(SOURCE, TABLES, pipeline, read)
