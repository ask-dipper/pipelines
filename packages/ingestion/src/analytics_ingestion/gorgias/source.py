"""Gorgias for one window of update or creation times (ADR 0058).

``GORGIAS`` is the source's public interface: its manifest, ``TABLES``, and
``kit.windowed.load``. It imports no orchestrator and keeps no cursor.

``read`` is the whole source: a dlt ``rest_api`` config for Gorgias's
lists, each paged by ``meta.next_cursor``. Gorgias filters only its events
by time, so events ask for the window. Tickets, messages, customers and
satisfaction surveys have no time filter, so each is listed newest first by
the time it is windowed on, starting at the window's end, and dlt's
incremental keeps the rows in ``[start, end)`` and stops at the first row
older than the window. A survey's later send and answer arrive as events. Users,
teams and tags are snapshots, read in full and replaced. dlt pages, retries
(Gorgias answers 429 with ``Retry-After`` past its rate limit) and merges
rows on Gorgias's ids, so reading a window twice is harmless.

Every row carries ``_synced_at``, when the read that last returned it began.
"""

import base64
import json
from collections.abc import Callable, Iterator, Mapping
from datetime import UTC, datetime

import dlt
from dlt.extract.resource import DltResource
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.requests import Client
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import Endpoint, EndpointResource, RESTAPIConfig

from analytics_ingestion.gorgias.tables import KEY, TABLES, Table
from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.schema import DECLARED_ONLY
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.settings_forms import GORGIAS as SETTINGS

SOURCE = "gorgias"
DATASET = "raw_gorgias"
# The most Gorgias answers a request.
PAGE_SIZE = 100


def iso(value: datetime) -> str:
    """``value`` as Gorgias writes times: UTC, without an offset."""
    return value.astimezone(UTC).replace(tzinfo=None).isoformat()


def before(value: datetime) -> str:
    """A cursor that starts a newest-first list just before ``value``.

    Gorgias pages by keyset: its cursor is base64 JSON ``["next", <sort
    value>, <id>]`` and lists the rows that sort before that point. Id 0 puts
    the start just before every row at ``value``, which belong to the next
    window, so an old window reads its own pages, not every newer one.
    """
    at = value.astimezone(UTC).replace(tzinfo=None).isoformat(timespec="microseconds")
    return base64.b64encode(json.dumps(["next", at, 0]).encode()).decode()


def pipeline(env: Mapping[str, str]) -> Pipeline:
    return target(env, SOURCE).source_pipeline(DATASET)


def read(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
    """Every table: the windowed ones over ``[start, end)``, the snapshots in
    full. Settings fail before any request."""
    settings = SETTINGS.read(env)
    synced_at = datetime.now(UTC)
    config: RESTAPIConfig = {
        "client": {
            "base_url": f"https://{text_value(settings, 'domain')}/api/",
            "auth": {
                "type": "http_basic",
                "username": text_value(settings, "email"),
                "password": text_value(settings, "api_key"),
            },
            "paginator": {
                "type": "cursor",
                "cursor_path": "meta.next_cursor",
                "cursor_param": "cursor",
            },
            "session": Client(raise_for_status=False).session,
        },
        "resources": [
            resource(table, start, end, synced_at) for table in TABLES.values()
        ],
    }
    return gorgias(rest_api_resources(config))


def resource(
    table: Table, start: datetime, end: datetime, synced_at: datetime
) -> EndpointResource:
    params: dict[str, object] = {"limit": PAGE_SIZE}
    endpoint: Endpoint = {
        "path": table.path,
        "data_selector": "data",
        "params": params,
    }
    if table.window is not None and table.filtered:
        params[f"{table.window}[gte]"] = iso(start)
        params[f"{table.window}[lt]"] = iso(end)
        params["order_by"] = f"{table.window}:asc"
    elif table.window is not None:
        params["order_by"] = f"{table.window}:desc"
        params["cursor"] = before(end)
        endpoint["incremental"] = {
            "cursor_path": table.window,
            "initial_value": iso(start),
            "end_value": iso(end),
            "row_order": "desc",
        }
    return {
        "name": table.name,
        "primary_key": KEY,
        "write_disposition": "replace" if table.window is None else "merge",
        "columns": table.columns(),
        "schema_contract": DECLARED_ONLY,
        "endpoint": endpoint,
        "processing_steps": [{"map": _shape(table, synced_at)}],
    }


def _shape(table: Table, synced_at: datetime) -> Callable[[object], dict[str, object]]:
    """A dlt map step: one argument, since dlt passes ``meta`` to two."""
    return lambda item: table.row(item, synced_at)


@dlt.source(name=SOURCE, max_table_nesting=0)
def gorgias(resources: list[DltResource]) -> Iterator[DltResource]:
    for table, found in zip(TABLES.values(), resources, strict=True):
        yield found.apply_hints(
            additional_table_hints={"description": table.description}
        )


GORGIAS = windowed.WindowedSource(
    SOURCE,
    tuple(table.manifest for table in TABLES.values()),
    pipeline,
    read,
)
