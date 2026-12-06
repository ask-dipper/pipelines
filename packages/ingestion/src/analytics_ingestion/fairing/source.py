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

from collections.abc import Callable, Mapping
from datetime import datetime

from dlt.common.data_types import TDataType
from dlt.extract.source import DltSource
from dlt.sources.helpers.rest_client.auth import APIKeyAuth
from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import RESTAPIConfig

from analytics_ingestion.fairing.source_declaration import SETTINGS
from analytics_ingestion.kit.parse import json_text
from analytics_ingestion.kit.rest import Row, TableSpec, resource
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.kit.windowed import WindowedSource, utc_text

SOURCE = "fairing"
BASE_URL = "https://app.fairing.co/api/"
# Fairing's largest page.
PAGE_SIZE = 1000
KEY = ("id",)

_TEXT: TDataType = "text"
_TIME: TDataType = "timestamp"

RESPONSES = TableSpec(
    name="responses",
    path="responses",
    key=KEY,
    window="updated_at",
    description="Fairing responses by update time, each at its latest state.",
    fields={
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
        "order_source": (
            _TEXT,
            "Where the order was placed, such as shopify_checkout.",
        ),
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
    },
)
RESPONSE_IDS = TableSpec(
    name="response_ids",
    path="responses",
    key=KEY,
    description=(
        "Every response Fairing has now; responses it no longer lists are deleted."
    ),
    prunes=RESPONSES.name,
    fields={"id": (_TEXT, "Fairing response identity.")},
)
QUESTIONS = TableSpec(
    name="questions",
    path="questions",
    key=KEY,
    description=(
        "Fairing's survey questions with their answer options, as they are now."
    ),
    fields={
        "id": (_TEXT, "Fairing question identity."),
        "prompt": (_TEXT, "The question as customers see it."),
        "type": (_TEXT, "Question type, such as single_response or open_ended."),
        "customer_type": (_TEXT, "Who is asked: everyone, new or returning."),
        "frequency_type": (_TEXT, "How often a customer is asked: always or once."),
        "allow_other": (_TEXT, "Whether Other is offered: true or false."),
        "other_placeholder": (_TEXT, "Placeholder text of the Other field."),
        "randomize_responses": (
            _TEXT,
            "Whether options are shuffled: true or false.",
        ),
        "submit_text": (_TEXT, "The submit button's text."),
        "responses": (
            _TEXT,
            "The answer options with their follow-ups, as JSON text.",
        ),
        "inserted_at": (_TIME, "When the question was created."),
        "updated_at": (_TIME, "When the question last changed."),
        "published_at": (_TIME, "When the question was published; null if not."),
    },
)
SPECS = (RESPONSES, RESPONSE_IDS, QUESTIONS)
# The manifest: what this source can load, for any orchestrator.
TABLES = tuple(spec.manifest for spec in SPECS)


def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
    """Responses changed in ``[start, end)``, and every response id and
    question. Settings fail before any request."""
    paged = {"limit": str(PAGE_SIZE)}
    window = {
        "updated_at_min": utc_text(start),
        "updated_at_max": utc_text(end),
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
            resource(RESPONSES, paged | window, _as_text(RESPONSES)),
            resource(
                RESPONSE_IDS,
                paged | {"sort": "inserted_at_asc"},
                _as_text(RESPONSE_IDS),
            ),
            resource(QUESTIONS, {}, _as_text(QUESTIONS)),
        ],
    }
    return rest_api_source(config, name=SOURCE, max_table_nesting=0)


def _as_text(spec: TableSpec) -> Callable[[object], Row]:
    """A dlt map step: the declared fields of one record, values but times
    as text."""

    def row(item: object) -> Row:
        return {
            name: value if spec.fields[name][0] == _TIME else json_text(value)
            for name, value in spec.row(item).items()
        }

    return row


FAIRING = WindowedSource(SOURCE, TABLES, read)
