"""Loop Returns headers for one window of update times (ADR 0058).

``windowed(shop_id)`` is the source's public interface: its manifest,
``TABLES``, and ``kit.windowed.load``. It imports no orchestrator.

``read`` is the whole source: a dlt ``rest_api`` config for
``/warehouse/return/list`` filtered on ``updated_at`` in ``[start, end)``,
once for each return state in ``STATES``. Loop cancels returns rather than
deleting them, and its list leaves cancelled and in-review returns out
unless asked for them by state, one state a request; asking for each keeps
a cancelled return from staying open in raw. dlt follows ``nextPageUrl``,
retries, and merges rows on ``(shop_id, return_id)``, so a return changed
again later lands once, at its latest state. Each row is parsed by
``contract``, which keeps only the header fields and drops customer,
address, tracking and line data.

Each request pads the window by a second, since the API's bounds may be
exclusive; merge makes the overlap harmless.
"""

from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime, timedelta

import dlt
from dlt.common.schema.typing import TTableSchemaColumns
from dlt.extract.source import DltSource
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.auth import APIKeyAuth
from dlt.sources.helpers.rest_client.paginators import JSONLinkPaginator
from dlt.sources.rest_api import rest_api_source
from dlt.sources.rest_api.typing import RESTAPIConfig

from analytics_ingestion.kit.runtime import target
from analytics_ingestion.kit.schema import column
from analytics_ingestion.kit.windowed import Table, WindowedSource
from analytics_ingestion.loop_returns.contract import (
    RETURN_COLUMNS,
    parse_return,
    to_row,
)
from analytics_ingestion.loop_returns.settings import SOURCE, api_key, dataset_name

BASE_URL = "https://api.loopreturns.com/api/v1/"
LIST_PATH = "warehouse/return/list"
RETURNS_TABLE = "returns"
FILTER = "updated_at"
PAGE_SIZE = 750
# A full page of the list endpoint can take over a minute; dlt's default of
# 60 seconds timed out live and only a retry succeeded.
REQUEST_TIMEOUT_SECONDS = 180
PAD = timedelta(seconds=1)
PRIMARY_KEY = ("shop_id", "return_id")
# Every state the list filters on; without one it lists only open, closed
# and expired returns.
STATES = ("open", "closed", "cancelled", "expired", "review")
# The manifest: what this source can load, for any orchestrator.
TABLES = (
    Table(
        RETURNS_TABLE,
        PRIMARY_KEY,
        window_field=FILTER,
        description="Loop return headers, each at its latest state, by update time.",
    ),
)


def windowed(shop_id: str) -> WindowedSource:
    """Loop Returns for one shop, behind the ``kit.windowed`` interface."""

    def opened(env: Mapping[str, str]) -> Pipeline:
        return pipeline(env, shop_id)

    def window(env: Mapping[str, str], start: datetime, end: datetime) -> DltSource:
        return read(env, shop_id, start, end)

    return WindowedSource(SOURCE, TABLES, opened, window)


def column_hints() -> TTableSchemaColumns:
    return {
        item.name: column(item.name, item.data_type, nullable=item.nullable)
        for item in RETURN_COLUMNS
    }


def pipeline(env: Mapping[str, str], shop_id: str) -> Pipeline:
    """The shop's pipeline; its state belongs to the shop and destination."""
    return target(env, SOURCE).source_pipeline(dataset_name(env).lower(), scope=shop_id)


def read(
    env: Mapping[str, str], shop_id: str, start: datetime, end: datetime
) -> DltSource:
    """Every header updated in ``[start, end)``, in any state, as one merge
    resource."""

    def header(record: Mapping[str, object]) -> dict[str, object]:
        return to_row(parse_return(record, shop_id))

    config: RESTAPIConfig = {
        "client": {
            "base_url": BASE_URL,
            "headers": {"Accept": "application/json"},
            "auth": APIKeyAuth(
                name="X-Authorization", api_key=api_key(env), location="header"
            ),
            "paginator": JSONLinkPaginator(next_url_path="nextPageUrl"),
            "session": Client(request_timeout=REQUEST_TIMEOUT_SECONDS).session,
        },
        "resources": [
            # One page of states, as rest_api reads a parent's pages.
            dlt.resource(
                [[{"state": state} for state in STATES]],
                name="return_states",
                selected=False,
            ),
            {
                "name": RETURNS_TABLE,
                "write_disposition": "merge",
                "primary_key": list(PRIMARY_KEY),
                "columns": column_hints(),
                "endpoint": {
                    "path": LIST_PATH,
                    "data_selector": "returns",
                    "params": {
                        "from": _atom(start - PAD),
                        "to": _atom(end + PAD),
                        "filter": FILTER,
                        "state": "{resources.return_states.state}",
                        "paginate": "true",
                        "pageSize": PAGE_SIZE,
                    },
                },
                "processing_steps": [{"map": header}],
            },
        ],
    }
    return rest_api_source(config, name=SOURCE, max_table_nesting=0)


def _atom(moment: datetime) -> str:
    """UTC ISO 8601 with an explicit offset, as the API's date validator expects."""
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S+00:00")
