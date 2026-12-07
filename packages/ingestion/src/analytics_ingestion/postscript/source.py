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

Postscript lists subscribers 25 at a time, with no page size to ask for,
in ascending ``ps_id`` order whatever ``sort`` says. Its ``page`` number is
ignored once a filter is set (every page answers page 1) and refused past
page 1,000, so each list is read by keyset: the next request asks for
``ps_id__gt`` the last one's largest ``ps_id``, until a page reports
``page_info.total_pages`` 1 or comes back empty (``PsIdPages``). A filtered
list slows with the rows it matches: on a send day an
hour of updates is 20,000 subscribers, and Postscript answered its first
page in 26 seconds or failed at 30 with HTTP 500 (live, 2026-11-27). So the
window is read five minutes at a time, and the id listing a day of joins at
a time, several slices at once (dlt's ``parallelized``), which keeps them
under Postscript's 15 requests a second per key. The list answers only the
default subscription type; ``subscription_type=all`` and
``sort=created_at__asc`` fail with HTTP 500. dlt retries 429s and server
errors with backoff.

Objects are flattened into columns (``subscriptions__promotional__can_send``);
``properties``, ``data`` and ``tags`` stay JSON. Only the columns declared
here load: a field Postscript adds is dropped until it is declared.
Postscript's times carry no offset; they are UTC.

``postscript.json`` holds the shop's private API key.
"""

from collections.abc import Iterator, Mapping
from datetime import UTC, datetime, timedelta
from typing import cast

import dlt
from dlt.extract.source import DltSource
from dlt.sources.helpers.rest_client.auth import BearerTokenAuth
from dlt.sources.helpers.rest_client.paginators import BasePaginator
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig
from requests import Request, Response

from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.rest import TableSpec, resource
from analytics_ingestion.kit.schema import Fields
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.kit.windowed import WindowedSource, utc_text
from analytics_ingestion.postscript.source_declaration import SETTINGS

SOURCE = "postscript"
BASE_URL = "https://api.postscript.io/api/v2/"
SUBSCRIBERS = "subscribers"
SUBSCRIBER_IDS = "subscriber_ids"
KEYWORDS = "keywords"
KEY = ("id",)
# The window is read in slices of this length, several at once.
UPDATE_SLICE = timedelta(minutes=5)
# The id listing reads joins a day at a time, from before Postscript's first
# shop through tomorrow, so a subscriber who joins during the listing is in it.
JOIN_SLICE = timedelta(days=1)
FIRST_JOIN = datetime(2018, 1, 1, tzinfo=UTC)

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

SUBSCRIBER_SPEC = TableSpec(
    SUBSCRIBERS,
    "subscribers",
    SUBSCRIBER_FIELDS,
    KEY,
    "Postscript SMS subscribers by update time, each at its "
    "latest state, opted out ones included.",
    window="updated_at",
    selector="subscribers",
    parallelized=True,
)
SUBSCRIBER_ID_SPEC = TableSpec(
    SUBSCRIBER_IDS,
    "subscribers",
    SUBSCRIBER_ID_FIELDS,
    KEY,
    "Every subscriber Postscript has now; subscribers it no longer lists are deleted.",
    selector="subscribers",
    prunes=SUBSCRIBERS,
    parallelized=True,
)
KEYWORD_SPEC = TableSpec(
    KEYWORDS,
    "keywords",
    KEYWORD_FIELDS,
    KEY,
    "The shop's Postscript keywords as they are now.",
    selector="keywords",
    paginator="single_page",
)
SPECS = (SUBSCRIBER_SPEC, SUBSCRIBER_ID_SPEC, KEYWORD_SPEC)
# The manifest: what this source can load, for any orchestrator.
TABLES = tuple(spec.manifest for spec in SPECS)


def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
    """Subscribers changed in ``[start, end)``, and every subscriber id and
    keyword. Settings fail before any request."""
    config: RESTAPIConfig = {
        "client": {
            "base_url": BASE_URL,
            "auth": BearerTokenAuth(text_value(SETTINGS.read(env), "api_key")),
            "headers": {"Accept": "application/json"},
            # The client's paginator is copied for each list read, so the
            # slices read at once keep their own place.
            "paginator": PsIdPages(),
        },
        "resources": [
            _slices("updates", start, end, UPDATE_SLICE),
            _slices("joins", FIRST_JOIN, _tomorrow(), JOIN_SLICE),
            _subscribers(SUBSCRIBER_SPEC, "updates", "updated_at"),
            _subscribers(SUBSCRIBER_ID_SPEC, "joins", "created_at"),
            resource(KEYWORD_SPEC, {}),
        ],
    }
    return rest_api_source(config, name=SOURCE)


Slice = dict[str, str]


def _slices(
    name: str, start: datetime, end: datetime, step: timedelta
) -> dlt.sources.DltResource:
    """A resource of the ``[gte, lt)`` slices of ``[start, end)``, ``step``
    long, the last maybe shorter; a subscriber list reads each."""
    found: list[Slice] = []
    at = start
    while at < end:
        found.append({"gte": utc_text(at), "lt": utc_text(min(at + step, end))})
        at += step

    def slices() -> Iterator[list[Slice]]:
        yield found

    return dlt.resource(slices, name=name, selected=False)()


def _tomorrow() -> datetime:
    """The start of tomorrow, UTC."""
    today = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0)
    return today + timedelta(days=1)


def _subscribers(spec: TableSpec, slices: str, field: str) -> EndpointResource:
    """Subscribers whose ``field`` falls in each of ``slices``, page by
    page, several slices at once."""
    params = {
        f"{field}__gte": f"{{resources.{slices}.gte}}",
        f"{field}__lt": f"{{resources.{slices}.lt}}",
    }
    return resource(spec, params)


class PsIdPages(BasePaginator):
    """Postscript's subscriber list by keyset on ``ps_id``: each request asks
    for rows after the previous page's largest ``ps_id``."""

    def __init__(self) -> None:
        super().__init__()
        self.after: int | None = None

    def update_state(
        self, response: Response, data: list[object] | None = None
    ) -> None:
        rows = [json_object(row) for row in data or []]
        found = [row.get("ps_id") for row in rows if row is not None]
        if len(found) != len(rows) or not all(isinstance(n, int) for n in found):
            raise ValueError("Postscript /subscribers returned a row without ps_id")
        body = json_object(cast(object, response.json())) or {}
        pages = (json_object(body.get("page_info")) or {}).get("total_pages")
        if not found or (isinstance(pages, int) and pages <= 1):
            self._has_next_page = False
            return
        self.after = max(cast(list[int], found))

    def update_request(self, request: Request) -> None:
        if self.after is not None:
            params = cast(dict[str, str], request.params or {})
            request.params = {**params, "ps_id__gt": str(self.after)}


POSTSCRIPT = WindowedSource(SOURCE, TABLES, read)
