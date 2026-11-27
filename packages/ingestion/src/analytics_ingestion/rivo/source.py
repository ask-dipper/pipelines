"""Rivo loyalty points, rewards, referrals and VIP tiers for one window
(ADR 0058).

``RIVO`` is the source's public interface: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator and keeps no cursor.

``read`` is the whole source: one dlt ``rest_api`` config for Rivo's
merchant API, ``developer-api.rivo.io/merchant_api/v1`` (``rivo.tables``).

* ``points_events``, ``widget_events`` and ``metrics`` are windowed: Rivo
  filters them by ``applied_at``, ``time_at`` and ``started_at``, and each
  is merged on its ``id``, so a revocation or a recomputed metric read
  again lands once, at its latest state. Rivo keeps the points ledger
  immutable but for ``revoked_at`` and records a revocation as an event of
  its own.
* The rest are snapshots, read in full and replaced by each load, so a
  record Rivo no longer has leaves raw: customers (balances and tiers have
  no time to filter by), redemptions (a code is used, refunded or revoked
  long after it was issued), referrals, VIP tier memberships, rewards, VIP
  tiers, earning rules and referral campaigns.

Every list pages by id, ascending: ``pagination[since_id]`` is the last id
read, up to 250 records a request, and a short page is the last. Rivo's
``links.next`` cannot be followed: it switches to page numbers, 25 a page,
which repeat rows under a filter and loop on the metrics (live,
2026-11-27). The lists are read side by side (dlt's ``parallelized``).
Rivo states no rate limit; dlt retries 429s and server errors.

``rivo.json`` holds the shop's REST API key, which Rivo takes as the
``Authorization`` header itself, without a scheme.
"""

from collections.abc import Callable, Mapping
from datetime import UTC, date, datetime
from typing import cast, override

from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.requests import Request, Response
from dlt.sources.helpers.rest_client.auth import APIKeyAuth
from dlt.sources.helpers.rest_client.paginators import BaseReferencePaginator
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig

from analytics_ingestion.kit.parse import declared, json_object
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.schema import DECLARED_ONLY, columns
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.kit.windowed import WindowedSource
from analytics_ingestion.rivo.tables import KEY, SPECS, Fields, Spec
from analytics_ingestion.settings_forms import RIVO as SETTINGS

SOURCE = "rivo"
DATASET = "raw_rivo"
BASE_URL = "https://developer-api.rivo.io/merchant_api/v1/"
# Rivo's largest page.
PAGE_SIZE = 250
SINCE_ID = "pagination[since_id]"

# The manifest: what this source can load, for any orchestrator.
TABLES = tuple(spec.manifest for spec in SPECS)


class SinceId(BaseReferencePaginator):
    """Rivo's id cursor: the next page starts after the last id read, and a
    page shorter than ``PAGE_SIZE`` is the last."""

    @override
    def update_state(
        self, response: Response, data: list[object] | None = None
    ) -> None:
        last = json_object(data[-1]) if data else None
        self._next_reference = (
            str(last.get("id"))
            if data is not None and len(data) >= PAGE_SIZE and last is not None
            else None
        )

    @override
    def update_request(self, request: Request) -> None:
        # dlt's rest_api sends the endpoint's params as a dict.
        params = cast(dict[str, str | None], request.params or {})
        params[SINCE_ID] = self._next_reference
        request.params = params


def pipeline(env: Mapping[str, str]) -> Pipeline:
    return target(env, SOURCE).source_pipeline(DATASET)


def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
    """The windowed tables over ``[start, end)``, the snapshots in full.
    Settings fail before any request."""
    config: RESTAPIConfig = {
        "client": {
            "base_url": BASE_URL,
            "auth": APIKeyAuth(
                name="Authorization",
                api_key=text_value(SETTINGS.read(env), "api_key"),
                location="header",
            ),
            "headers": {"Accept": "application/json"},
        },
        "resources": [_resource(spec, start, end) for spec in SPECS],
    }
    return rest_api_source(config, name=SOURCE, max_table_nesting=0)


def _resource(spec: Spec, start: datetime, end: datetime) -> EndpointResource:
    params: dict[str, object] = {SINCE_ID: "0", "pagination[limit]": PAGE_SIZE}
    if spec.window is not None:
        params[f"filters[{spec.window}][gte]"] = _iso(start)
        params[f"filters[{spec.window}][lt]"] = _iso(end)
    return {
        "name": spec.name,
        "primary_key": list(KEY),
        "write_disposition": "replace" if spec.window is None else "merge",
        "columns": columns(spec.fields, KEY),
        "schema_contract": DECLARED_ONLY,
        "parallelized": True,
        "endpoint": {
            "path": spec.path,
            "data_selector": "data",
            "params": params,
            "paginator": SinceId(),
        },
        "processing_steps": [{"map": _keep(spec.name, spec.fields)}],
    }


def _keep(name: str, fields: Fields) -> Callable[[object], dict[str, object]]:
    """A dlt map step: one record's attributes, with the record's id, cut
    to the declared columns."""

    def keep(item: object) -> dict[str, object]:
        record = json_object(item)
        attributes = None if record is None else json_object(record.get("attributes"))
        if record is None or record.get("id") is None or attributes is None:
            raise ValueError(f"Rivo {name} returned a record without an id")
        row = declared({**attributes, "id": record["id"]}, fields)
        for field, (kind, _) in fields.items():
            if kind == "date" and isinstance(day := row[field], str):
                row[field] = _day(day)
        return row

    return keep


def _day(value: str) -> date:
    """A day as Rivo writes it, ``October 06, 2027``, or ISO 8601."""
    try:
        return date.fromisoformat(value)
    except ValueError:
        return datetime.strptime(value, "%B %d, %Y").replace(tzinfo=UTC).date()


def _iso(moment: datetime) -> str:
    """UTC ISO 8601 with an explicit offset."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


RIVO = WindowedSource(SOURCE, TABLES, pipeline, read)
