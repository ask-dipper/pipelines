"""Okendo product reviews: one snapshot table (ADR 0058).

``OKENDO`` is the source's public interface: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator and keeps no cursor.

``read`` is the whole source: a dlt ``rest_api`` config for the Merchant
REST API's ``GET /reviews``, once per moderation status, since the list
answers one status at a time. Okendo's reviews carry no update time and the
list filters on none, and a review changes after it is written (moderation,
a reply, helpful votes), so every read takes every review and replaces the
table. A review deleted in Okendo leaves raw with the next read. The window
is ignored.

Objects are flattened into columns (``reviewer__name``); lists (media,
tags, attributes) stay JSON. Only the columns declared here load: a field
Okendo adds is dropped until it is declared.

``okendo.json`` holds the store's Okendo user ID and API key.
"""

from collections.abc import Iterator, Mapping
from datetime import datetime
from urllib.parse import urljoin

import dlt
from dlt.common.data_types import TDataType
from dlt.common.normalizers.naming.snake_case import NamingConvention
from dlt.common.schema.typing import TSchemaContract
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.rest_client.auth import HttpBasicAuth
from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import RESTAPIConfig
from requests import Request, Response

from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.kit.windowed import Table, WindowedSource
from analytics_ingestion.settings_forms import OKENDO as SETTINGS

SOURCE = "okendo"
DATASET = "raw_okendo"
REVIEWS = "reviews"
BASE_URL = "https://api.okendo.io/enterprise/"
API_VERSION = "2025-02-01"
# Okendo's largest page.
PAGE_SIZE = 100
STATUSES = ("approved", "pending", "rejected")
CONTRACT: TSchemaContract = {
    "tables": "evolve",
    "columns": "freeze",
    "data_type": "freeze",
}
_NAMING = NamingConvention()
FIELDS: dict[str, tuple[TDataType, str]] = {
    "review_id": ("text", "Okendo review identity; the key."),
    "subscriber_id": ("text", "The store's Okendo user ID."),
    "product_id": (
        "text",
        "Product reviewed, prefixed by its platform, such as shopify-123.",
    ),
    "product_name": ("text", "Product name when the review was written."),
    "variant_id": ("text", "Shopify variant ID of the product reviewed."),
    "variant_name": ("text", "Variant name when the review was written."),
    "status": ("text", "Moderation status: approved, pending or rejected."),
    "rating": ("bigint", "Star rating, 1 to 5."),
    "title": ("text", "Review title."),
    "body": ("text", "Review text."),
    "date_created": ("timestamp", "When the review was written."),
    "is_recommended": ("bool", "Whether the reviewer recommends the product."),
    "is_incentivized": ("bool", "Whether the review was incentivized."),
    "contains_profanity": ("bool", "Whether Okendo found profanity."),
    "sentiment": ("text", "Okendo's sentiment: positive, negative, neutral or mixed."),
    "helpful_count": ("bigint", "Helpful votes."),
    "unhelpful_count": ("bigint", "Unhelpful votes."),
    "tags": ("json", "Tags on the review, a JSON list."),
    "media": ("json", "Photos and videos, a JSON list."),
    "attributes_with_rating": ("json", "Rated attributes such as fit, a JSON list."),
    "product_attributes": ("json", "Answered product questions, a JSON list."),
    "order__order_id": ("text", "Shopify order ID the review is verified by."),
    "order__order_number": ("text", "Shopify order number."),
    "reviewer__name": ("text", "Reviewer's name."),
    "reviewer__display_name": ("text", "Name shown on the review."),
    "reviewer__email": ("text", "Reviewer's email address."),
    "reviewer__avatar_url": ("text", "Reviewer's avatar image."),
    "reviewer__is_verified": ("bool", "Whether Okendo verified the reviewer."),
    "reviewer__verified_status": (
        "text",
        "Verified Buyer or Verified Reviewer.",
    ),
    "reviewer__social_connection": ("text", "Social sign-in used: facebook or google."),
    "reviewer__location__country__code": ("text", "Reviewer's country code."),
    "reviewer__location__country__name": ("text", "Reviewer's country."),
    "reviewer__location__zone_code": ("text", "Reviewer's region code."),
    "reviewer__attributes": ("json", "Reviewer profile answers, a JSON list."),
    "reply__body": ("text", "The store's reply, as HTML."),
    "reply__raw_body": ("text", "The store's reply as written."),
    "reply__date_created": ("timestamp", "When the store replied."),
    "reply__is_private": ("bool", "Whether the reply was sent privately."),
    "reward__type": ("text", "Reward for the review: coupon, points or event."),
    "reward__value": ("text", "The reward's value."),
    "reward__description": ("text", "The reward's description."),
    "reward__integration": ("text", "Integration that issued the reward."),
    "reward__is_coupon_upgrade": ("bool", "Whether the reward upgraded a coupon."),
}
COLUMNS = columns(FIELDS, ("review_id",))
# The manifest: what this source can load, for any orchestrator.
TABLES = (
    Table(
        REVIEWS,
        ("review_id",),
        None,
        "Every Okendo review, approved, pending and rejected, at its current "
        "state; each read replaces the table.",
    ),
)


def pipeline(env: Mapping[str, str]) -> Pipeline:
    """The store's pipeline; its state belongs to the store and destination."""
    user = text_value(SETTINGS.read(env), "user_id")
    return target(env, SOURCE).source_pipeline(DATASET, scope=user)


def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
    """Every review; the window is ignored. Settings fail before any request."""
    del start, end  # A snapshot reads everything.
    settings = SETTINGS.read(env)
    config: RESTAPIConfig = {
        "client": {
            "base_url": BASE_URL,
            "auth": HttpBasicAuth(
                text_value(settings, "user_id"), text_value(settings, "api_key")
            ),
            "headers": {
                "Accept": "application/json",
                "okendo-api-version": API_VERSION,
            },
            "paginator": NextUrl(),
        },
        "resources": [
            statuses(),
            {
                "name": REVIEWS,
                "primary_key": "review_id",
                "write_disposition": "replace",
                "columns": COLUMNS,
                "schema_contract": CONTRACT,
                "processing_steps": [{"map": keep}],
                "endpoint": {
                    "path": "reviews",
                    "data_selector": "reviews",
                    "params": {
                        "status": "{resources.statuses.status}",
                        "limit": PAGE_SIZE,
                        "orderBy": "date asc",
                    },
                },
            },
        ],
    }
    return okendo(rest_api_resources(config))


@dlt.resource(selected=False)
def statuses() -> Iterator[list[dict[str, str]]]:
    """The moderation statuses, one list read each."""
    yield [{"status": status} for status in STATUSES]


def keep(item: object) -> dict[str, object]:
    """The declared columns of one review, its objects flattened as dlt would."""
    review = json_object(item)
    if review is None or not review.get("reviewId"):
        raise ValueError("Okendo /reviews returned a review without reviewId")
    found: dict[str, object] = {}
    _flatten(review, "", found)
    return found


def _flatten(
    record: Mapping[str, object], prefix: str, found: dict[str, object]
) -> None:
    for key, value in record.items():
        name = prefix + _NAMING.normalize_identifier(key)
        if name in FIELDS:
            found[name] = value
        elif (nested := json_object(value)) is not None:
            _flatten(nested, f"{name}__", found)


class NextUrl(JSONLinkPaginator):
    """Okendo's ``nextUrl`` is relative to the API's base path,
    ``/enterprise``, not to the host."""

    def __init__(self) -> None:
        super().__init__(next_url_path="nextUrl")

    def update_state(
        self, response: Response, data: list[object] | None = None
    ) -> None:
        super().update_state(response, data)
        if self._next_reference and not self._next_reference.startswith("http"):
            self._next_reference = urljoin(BASE_URL, self._next_reference.lstrip("/"))

    def update_request(self, request: Request) -> None:
        super().update_request(request)


@dlt.source(name=SOURCE)
def okendo(resources: list[DltResource]) -> Iterator[DltResource]:
    for found in resources:
        if found.name == REVIEWS:
            yield found.apply_hints(
                additional_table_hints={"description": TABLES[0].description}
            )


OKENDO = WindowedSource(SOURCE, TABLES, pipeline, read)
