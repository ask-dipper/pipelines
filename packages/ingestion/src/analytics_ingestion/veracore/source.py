"""VeraCore warehouse orders, packages and stock for one window (ADR 0058).

``VERACORE`` is the source's public interface: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator and keeps no cursor.

``read`` signs in once with the web service user (``POST api/Login``) and is
then a dlt ``rest_api`` config for VeraCore's Public.Api lists:

* Warehouse orders by creation time, packages by the time they were
  recorded as shipped and fully canceled orders by cancellation time, each
  with VeraCore's start and end dates set to the window, ``[start, end)`` in
  UTC whole seconds, as VeraCore reads them. Orders merge on their key.
  Packages have none, so a reread window replaces every package stamped
  with a time it lists (dlt's delete-insert on that time). Reading a window
  twice is harmless.
* Offers and per-warehouse inventory have no time to filter by, so they are
  snapshots, read in full and replaced.

dlt pages, retries and writes nested lists as nested tables. Only the
columns ``tables`` declares load; names, street addresses and anything else
are dropped before dlt sees them. A response with an ``Error`` fails the read
rather than loading nothing.
"""

from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime
from typing import cast

import dlt
from dlt.common.schema.typing import TSchemaContract
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.paginators import (
    BasePaginator,
    PageNumberPaginator,
    SinglePagePaginator,
)
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import EndpointResource, RESTAPIConfig
from requests import Response

from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.schema import columns
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.settings_forms import VERACORE as SETTINGS
from analytics_ingestion.veracore.tables import TABLES, Table

SOURCE = "veracore"
DATASET = "raw_veracore"
# ``Table.row`` keeps only the declared columns; a column or type that
# differs from them is a bug, so it fails the load.
CONTRACT: TSchemaContract = {
    "tables": "evolve",
    "columns": "freeze",
    "data_type": "freeze",
}
PAGE_SIZE = 1000
REQUEST_TIMEOUT_SECONDS = 180


def base_url(host: str) -> str:
    return f"https://{host}/VeraCore/Public.Api/"


def stamp(moment: datetime) -> str:
    """``moment`` as VeraCore's date filters take it: UTC, whole seconds."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S")


def pipeline(env: Mapping[str, str]) -> Pipeline:
    """The OMS's pipeline; its state belongs to the system and destination."""
    settings = SETTINGS.read(env)
    scope = f"{text_value(settings, 'host')}/{text_value(settings, 'system_id')}"
    return target(env, SOURCE).source_pipeline(DATASET, scope=scope)


def session() -> Client:
    return Client(request_timeout=REQUEST_TIMEOUT_SECONDS, raise_for_status=False)


def sign_in(env: Mapping[str, str]) -> str:
    """A bearer token for the web service user. Errors never repeat a secret."""
    settings = SETTINGS.read(env)
    response = session().session.post(
        base_url(text_value(settings, "host")) + "api/Login",
        json={
            "userName": text_value(settings, "username"),
            "password": text_value(settings, "password"),
            "systemId": text_value(settings, "system_id"),
        },
    )
    if not response.ok:
        raise ValueError(f"VeraCore sign-in failed: HTTP {response.status_code}")
    body = json_object(cast(object, response.json()))
    token = None if body is None else body.get("Token")
    if not isinstance(token, str) or not token:
        error = None if body is None else body.get("Error")
        raise ValueError(f"VeraCore sign-in failed: {error or 'no token returned'}")
    return token


def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
    """Every table: the windowed ones over ``[start, end)``, offers and
    inventory in full. Settings fail before any request."""
    host = text_value(SETTINGS.read(env), "host")
    config: RESTAPIConfig = {
        "client": {
            "base_url": base_url(host),
            "auth": {"type": "bearer", "token": sign_in(env)},
            "session": session().session,
        },
        "resources": [resource(table, start, end) for table in TABLES.values()],
    }
    return veracore(rest_api_resources(config))


def resource(table: Table, start: datetime, end: datetime) -> EndpointResource:
    params: dict[str, object] = {}
    if table.bounds is not None:
        low, high = table.bounds
        params[low] = stamp(start)
        params[high] = stamp(end)
    if table.paged:
        params["request.pageSize"] = PAGE_SIZE
    found: EndpointResource = {
        "name": table.name,
        "write_disposition": "replace" if table.window_field is None else "merge",
        "columns": table.columns(),
        "schema_contract": CONTRACT,
        "endpoint": {
            "path": table.path,
            "data_selector": table.selector,
            "paginator": paginator(table),
            "params": params,
            "response_actions": [refuse_errors],
        },
        "nested_hints": {
            child: {"columns": columns(fields)}
            for child, fields in table.nested.items()
        },
        "processing_steps": [{"map": _shape(table)}],
    }
    if table.key is not None:
        found["primary_key"] = table.key
    elif table.window_field is not None:
        found["write_disposition"] = {
            "disposition": "merge",
            "strategy": "delete-insert",
        }
        found["merge_key"] = table.window_field
    if table.flat:
        found["max_table_nesting"] = 0
    return found


def paginator(table: Table) -> BasePaginator:
    if table.paged:
        return PageNumberPaginator(
            base_page=1, page_param="request.page", total_path=None
        )
    return SinglePagePaginator()


def refuse_errors(response: Response, *_: object, **__: object) -> Response:
    """Fail on an answer whose ``Error`` is set, which VeraCore sends with 200."""
    body = json_object(cast(object, response.json()))
    if body is not None and (error := body.get("Error") or body.get("error")):
        raise ValueError(f"VeraCore {response.request.path_url} failed: {error}")
    return response


def _shape(table: Table) -> Callable[[object], dict[str, object]]:
    """A dlt map step: one argument, since dlt passes ``meta`` to two."""
    return table.row


@dlt.source(name=SOURCE)
def veracore(resources: list[DltResource]) -> Iterator[DltResource]:
    # Times stay VeraCore's text; staging reads them, with or without offset.
    dlt.current.source_schema().remove_type_detection("iso_timestamp")
    for table, found in zip(TABLES.values(), resources, strict=True):
        yield found.apply_hints(
            additional_table_hints={"description": table.description}
        )


VERACORE = windowed.WindowedSource(
    SOURCE,
    tuple(table.manifest for table in TABLES.values()),
    pipeline,
    read,
)
