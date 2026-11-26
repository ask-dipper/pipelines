"""Fairing survey questions and responses for one window of update times
(ADR 0058).

``FAIRING`` is the source's public interface: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator and keeps no cursor.

``read`` is the whole source: one dlt ``rest_api`` config for Fairing's
``/api/responses`` and ``/api/questions``.

* ``responses`` reads every response whose ``updated_at`` falls in the
  window, merged on its ``id``, so a response Fairing recategorizes or edits
  later lands once, at its latest state.
* ``response_ids`` lists every response Fairing has now, replaced by each
  load. It prunes ``responses``: a response it no longer lists was deleted
  in Fairing, and the load deletes it from raw (``kit.prune``).
* ``questions`` is the question stream with its answer options, a snapshot
  replaced by each load; Fairing has no time to filter questions by.

dlt follows each page's ``next`` link, which keeps the filters, and retries
Fairing's 429s after their ``Retry-After``; Fairing allows 100 requests a
minute per store, so pages are as large as it allows. Only the columns
declared below are kept. Identifiers and values stay text in JSON's
spelling (``19.99``, ``true``), and a list is JSON text, so nothing is
reinterpreted at load; staging gives each its type. Times are timestamps,
which the window and pruning compare.
"""

import json
from collections.abc import Callable, Mapping
from datetime import UTC, datetime

from dlt.common.data_types import TDataType
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.rest_client.auth import APIKeyAuth
from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig

from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.kit.windowed import Table, WindowedSource
from analytics_ingestion.settings_forms import FAIRING as SETTINGS

SOURCE = "fairing"
DATASET = "raw_fairing"
BASE_URL = "https://app.fairing.co/api/"
# Fairing's largest page.
PAGE_SIZE = 1000
RESPONSES = "responses"
RESPONSE_IDS = "response_ids"
QUESTIONS = "questions"
KEY = ("id",)

Fields = Mapping[str, tuple[TDataType, str]]

_TEXT: TDataType = "text"
_TIME: TDataType = "timestamp"

RESPONSE_FIELDS: Fields = {
    "id": (_TEXT, "Fairing response identity; merge key."),
    "response_id": (_TEXT, "Identity of the chosen answer option."),
    "question_id": (_TEXT, "Identity of the question answered."),
    "question": (_TEXT, "The question's prompt when answered."),
    "question_type": (_TEXT, "Question type, such as single_response or nps."),
    "response": (_TEXT, "The chosen answer; null for a free-text answer."),
    "other": (_TEXT, "Whether the customer chose Other: true or false."),
    "other_response": (_TEXT, "The customer's own text for Other."),
    "available_responses": (_TEXT, "The answer options shown, as JSON text."),
    "response_position": (_TEXT, "Position of the chosen option as shown."),
    "submit_delta": (_TEXT, "Milliseconds from display to answer."),
    "clarification_question": (
        _TEXT,
        "Whether the question was a follow-up to another answer: true or false.",
    ),
    "referring_question": (_TEXT, "The question this follow-up clarifies."),
    "referring_question_id": (_TEXT, "Identity of that question."),
    "referring_question_response": (_TEXT, "The answer this follow-up clarifies."),
    "referring_question_response_id": (_TEXT, "Identity of that answer."),
    "original_response": (_TEXT, "The answer before Fairing recategorized it."),
    "inserted_at": (_TIME, "When Fairing recorded the response."),
    "updated_at": (_TIME, "When Fairing last changed the response; the window."),
    "response_provided_at": (_TIME, "When the customer answered."),
    "customer_id": (_TEXT, "The order platform's customer identity."),
    "customer_order_count": (_TEXT, "The customer's order count at the order."),
    "email": (_TEXT, "The customer's email address."),
    "order_id": (_TEXT, "The order platform's order identity."),
    "order_number": (_TEXT, "The order's name or number."),
    "order_platform": (_TEXT, "Order platform, such as shopify."),
    "order_source": (_TEXT, "Where the order was placed, such as shopify_checkout."),
    "order_total": (_TEXT, "Order total in the order's currency."),
    "order_total_usd": (_TEXT, "Order total in US dollars."),
    "order_currency_code": (_TEXT, "The order's currency."),
    "coupon_code": (_TEXT, "Discount code used on the order."),
    "coupon_amount": (_TEXT, "The discount's amount."),
    "coupon_type": (_TEXT, "The discount's type."),
    "landing_page_path": (_TEXT, "The customer's landing page path."),
    "referring_site": (_TEXT, "The site that referred the customer."),
    "utm_campaign": (_TEXT, "UTM campaign of the visit."),
    "utm_content": (_TEXT, "UTM content of the visit."),
    "utm_medium": (_TEXT, "UTM medium of the visit."),
    "utm_source": (_TEXT, "UTM source of the visit."),
    "utm_term": (_TEXT, "UTM term of the visit."),
}
RESPONSE_ID_FIELDS: Fields = {"id": (_TEXT, "Fairing response identity.")}
QUESTION_FIELDS: Fields = {
    "id": (_TEXT, "Fairing question identity."),
    "prompt": (_TEXT, "The question as customers see it."),
    "type": (_TEXT, "Question type, such as single_response or open_ended."),
    "customer_type": (_TEXT, "Who is asked: everyone, new or returning."),
    "frequency_type": (_TEXT, "How often a customer is asked: always or once."),
    "allow_other": (_TEXT, "Whether Other is offered: true or false."),
    "other_placeholder": (_TEXT, "Placeholder text of the Other field."),
    "max_responses": (_TEXT, "Most options a customer may choose."),
    "randomize_responses": (_TEXT, "Whether options are shuffled: true or false."),
    "submit_text": (_TEXT, "The submit button's text."),
    "responses": (_TEXT, "The answer options with their follow-ups, as JSON text."),
    "inserted_at": (_TIME, "When the question was created."),
    "updated_at": (_TIME, "When the question last changed."),
    "published_at": (_TIME, "When the question was published; null if not."),
}

# The manifest: what this source can load, for any orchestrator.
TABLES = (
    Table(
        RESPONSES,
        KEY,
        window_field="updated_at",
        description="Fairing responses by update time, each at its latest state.",
    ),
    Table(
        RESPONSE_IDS,
        KEY,
        None,
        "Every response Fairing has now; responses it no longer lists are deleted.",
        prunes=RESPONSES,
    ),
    Table(
        QUESTIONS,
        KEY,
        None,
        "Fairing's survey questions with their answer options, as they are now.",
    ),
)


def pipeline(env: Mapping[str, str]) -> Pipeline:
    return target(env, SOURCE).source_pipeline(DATASET)


def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
    """Responses changed in ``[start, end)``, and every response id and
    question. Settings fail before any request."""
    window = {
        "updated_at_min": _iso(start),
        "updated_at_max": _iso(end),
        "sort": "updated_at_asc",
    }
    config: RESTAPIConfig = {
        "client": {
            "base_url": BASE_URL,
            # Fairing takes the key itself, without a scheme.
            "auth": APIKeyAuth(
                name="Authorization",
                api_key=text_value(SETTINGS.read(env), "api_key"),
                location="header",
            ),
            "headers": {"Accept": "application/json"},
            "paginator": JSONLinkPaginator(next_url_path="next"),
        },
        "resources": [
            _resource(RESPONSES, "responses", RESPONSE_FIELDS, window),
            _resource(
                RESPONSE_IDS,
                "responses",
                RESPONSE_ID_FIELDS,
                {"sort": "inserted_at_asc"},
            ),
            _resource(QUESTIONS, "questions", QUESTION_FIELDS, {}),
        ],
    }
    source = rest_api_source(config, name=SOURCE, max_table_nesting=0)
    for table in TABLES:
        _ = source.resources[table.name].apply_hints(
            additional_table_hints={"description": table.description}
        )
    return source


def _resource(
    name: str, path: str, fields: Fields, params: Mapping[str, str]
) -> EndpointResource:
    declared: TTableSchemaColumns = columns(fields, KEY)
    paged = {"limit": str(PAGE_SIZE)} if path == "responses" else {}
    return {
        "name": name,
        "primary_key": list(KEY),
        "write_disposition": "merge" if name == RESPONSES else "replace",
        "columns": declared,
        "endpoint": {
            "path": path,
            "data_selector": "data",
            "params": {**paged, **params},
        },
        "processing_steps": [{"map": _keep(name, fields)}],
    }


def _keep(name: str, fields: Fields) -> Callable[[object], dict[str, object]]:
    """A dlt map step: the declared fields of one record, values as text."""

    def keep(item: object) -> dict[str, object]:
        record = json_object(item)
        if record is None or record.get("id") is None:
            raise ValueError(f"Fairing {name} returned a record without an id")
        return {
            field: record.get(field) if kind == _TIME else _text(record.get(field))
            for field, (kind, _) in fields.items()
        }

    return keep


def _text(value: object) -> str | None:
    if value is None or isinstance(value, str):
        return value
    return json.dumps(value)


def _iso(moment: datetime) -> str:
    """UTC ISO 8601 with an explicit offset."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


FAIRING = WindowedSource(SOURCE, TABLES, pipeline, read)
