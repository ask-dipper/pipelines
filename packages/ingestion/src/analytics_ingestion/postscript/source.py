"""Postscript SMS subscribers and keywords for one window of update times
(ADR 0058).

``POSTSCRIPT`` is the source's public interface: its manifest, ``TABLES``,
and ``kit.windowed.load``. It imports no orchestrator and keeps no cursor.

``read`` is the whole source: one dlt ``rest_api`` config for Postscript's
v2 API, ``GET /api/v2/subscribers`` and ``GET /api/v2/keywords``. Those are
the only lists the API has; campaigns, flows, messages and their results
cannot be listed.

* ``subscribers`` reads every subscriber, promotional and transactional,
  whose ``updated_at`` falls in the window, merged on its ``id``, so a
  subscriber who opts out or changes later lands once, at the latest state.
* ``subscriber_ids`` lists every subscriber Postscript has now, replaced by
  each load. It prunes ``subscribers``: a subscriber it no longer lists was
  removed in Postscript, and the load deletes it from raw (``kit.prune``).
* ``keywords`` is the shop's keywords, a snapshot replaced by each load.

Subscribers are paged by page number, oldest first, until the
``page_info.total_pages`` Postscript reports. dlt retries Postscript's 429s
with backoff; it allows 15 requests a second per key. Objects are flattened
into columns (``subscriptions__promotional__can_send``); ``properties``,
``data`` and ``tags`` stay JSON. Only the columns declared here load: a
field Postscript adds is dropped until it is declared.

``postscript.json`` holds the shop's private API key.
"""

from collections.abc import Callable, Mapping
from datetime import UTC, datetime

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
    window = {
        "updated_at__gte": _iso(start),
        "updated_at__lt": _iso(end),
        "sort": "updated_at__asc",
    }
    config: RESTAPIConfig = {
        "client": {
            "base_url": BASE_URL,
            "auth": BearerTokenAuth(text_value(SETTINGS.read(env), "api_key")),
            "headers": {"Accept": "application/json"},
        },
        "resources": [
            _subscribers(SUBSCRIBERS, SUBSCRIBER_FIELDS, window),
            _subscribers(
                SUBSCRIBER_IDS, SUBSCRIBER_ID_FIELDS, {"sort": "created_at__asc"}
            ),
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


def _subscribers(
    name: str, fields: Fields, params: Mapping[str, str]
) -> EndpointResource:
    """Subscribers of both subscription types, page by page; the list
    answers only promotional ones unless asked for all."""
    return {
        "name": name,
        "primary_key": list(KEY),
        "write_disposition": "merge" if name == SUBSCRIBERS else "replace",
        "columns": columns(fields, KEY),
        "schema_contract": DECLARED_ONLY,
        "endpoint": {
            "path": "subscribers",
            "data_selector": "subscribers",
            "params": {"subscription_type": "all", **params},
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
