"""Roster through dlt's declarative REST API source (ADR 0017).

Contract: Roster's v2 API, read with one API token. Attributions, referral
rewards, clicks and contacts each load one table merged on Roster's id
(``roster.tables``). dlt's REST source pages, retries, keeps the cursor and
merges; what is written here is what Roster's API needs beyond that.

A routine run reads attributions and rewards by ``updatedAt`` and clicks by
``createdAt``, from ``LOOKBACK`` before the newest time already loaded until
the run's start, and every contact. Rereading the lookback on every run
replaces proving each read complete: a row a read missed because rows moved
between pages is read by the next run. The first run starts ``LOOKBACK``
before it began, and no later run reads from before that. Earlier history
loads by request.

A requested run reads the cursor tables over the days asked for and leaves
the cursor where it was. It says nothing about how far the source is
covered, so it publishes no coverage.

Not seen by a routine run: a field Roster changes without moving
``updatedAt``, and a row Roster deletes. ``roster.reread`` covers both.

Every row carries ``_synced_at``, the start of the last run that read it.
"""

from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, time, timedelta
from typing import cast

import dlt
import requests
from dlt.common.pipeline import LoadInfo
from dlt.extract.resource import DltResource
from dlt.pipeline.exceptions import PipelineStepFailed
from dlt.pipeline.pipeline import Pipeline
from dlt.sources.helpers.requests import Client
from dlt.sources.helpers.rest_client.paginators import PageNumberPaginator
from dlt.sources.rest_api import rest_api_resources
from dlt.sources.rest_api.typing import (
    Endpoint,
    EndpointResource,
    IncrementalConfig,
    RESTAPIConfig,
)

from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.dagster import Metadata
from analytics_ingestion.kit.parse import json_object
from analytics_ingestion.kit.runtime import read_settings, target
from analytics_ingestion.kit.settings_file import text_value
from analytics_ingestion.kit.window import DayRequest
from analytics_ingestion.kit.writes import Writes, open_writes, row_counts
from analytics_ingestion.roster.tables import (
    CONTRACT,
    DELETION_COLUMNS,
    DELETIONS,
    DELETIONS_DESCRIPTION,
    REFERRAL_REWARDS,
    TABLES,
    Table,
)
from analytics_ingestion.settings_forms import ROSTER

SOURCE = "roster"
DATASET = "raw_roster"
DATASET_DESCRIPTION = (
    "Raw Roster attributions, referral rewards, clicks and contacts, merged "
    "on Roster's ids, with the rows Roster has confirmed it deleted."
)
BASE_URL = "https://api.getroster.com"
# What Roster's API did on 2026-11-16 and 2026-11-17, against one account.
# Every routine run reads this long before the newest time already loaded.
LOOKBACK = timedelta(days=3)
# Roster gets slower as a date window widens: over all history a reward page
# took 10 seconds and the last one timed out. A longer stretch is read in
# windows of at most this many days.
WINDOW_DAYS = 30
# Roster's gateway answers 504 at 120 seconds, so waiting longer cannot help.
REQUEST_TIMEOUT_SECONDS = 125
# A reward timeout repeats until the page size changes, so more attempts only
# add two minutes each. The next run covers other transient failures.
REQUEST_ATTEMPTS = 2
# Roster can take a second or more per returned reward row, and a page that
# needs over 120 seconds times out. Which rows are slow changes with the
# window and the time of day, so a read that times out is repeated with the
# next smaller reward page. A routine run starts at 50, because rewards
# updated in the last several hours are usually slow.
REWARD_PAGE_SIZES = (250, 50, 10)
GATEWAY_TIMEOUT = 504


def iso(value: datetime) -> str:
    """``value`` as Roster writes times: UTC, to the millisecond."""
    utc = value.astimezone(UTC).isoformat(timespec="milliseconds")
    return utc.replace("+00:00", "Z")


def api_token(settings: Mapping[str, object]) -> str:
    return text_value(ROSTER.parse(settings), "api_token")


def session() -> requests.Session:
    """dlt's session with Roster's timeout and attempts. A failed status
    comes back as a response, for the caller to judge."""
    return Client(
        request_timeout=REQUEST_TIMEOUT_SECONDS,
        request_max_attempts=REQUEST_ATTEMPTS,
        raise_for_status=False,
    ).session


@dataclass(frozen=True)
class Read:
    """One read of the tables Roster filters by time, begun at ``started``.
    With an ``end`` it reads exactly ``[start, end)`` and leaves the cursor
    where it was; without one it reads from the cursor until ``started``."""

    started: datetime
    start: datetime | None = None
    end: datetime | None = None

    def incremental(
        self, table: Table, cursor: str, first: str | None
    ) -> IncrementalConfig:
        """``first`` is where the table's first routine read started, or
        None before it has run. dlt reads no earlier than the start it is
        given, so every routine read is given the same one."""
        config: IncrementalConfig = {
            "cursor_path": table.cursor_column or cursor,
            "start_param": f"{cursor}Min",
        }
        if self.end is None:
            config["initial_value"] = first or iso(self.started - LOOKBACK)
            config["lag"] = LOOKBACK.total_seconds()
            return config
        config["initial_value"] = iso(self.start or self.end)
        config["end_param"] = f"{cursor}Max"
        config["end_value"] = iso(self.end)
        return config

    def endpoint(self, table: Table, page_size: int, first: str | None) -> Endpoint:
        params: dict[str, object] = {"pageSize": page_size}
        endpoint: Endpoint = {
            "path": table.path,
            "data_selector": table.selector,
            "paginator": PageNumberPaginator(
                base_page=1, page_param="pageIndex", total_path=table.total_path
            ),
            "params": params,
        }
        if table.cursor is not None:
            endpoint["incremental"] = self.incremental(table, table.cursor, first)
            if self.end is None:
                # Roster times out on a window without an upper bound.
                params[f"{table.cursor}Max"] = iso(self.started)
        return endpoint


def _shape(table: Table, synced_at: datetime) -> Callable[[object], dict[str, object]]:
    """A dlt map step: one argument, since dlt passes ``meta`` to two."""
    return lambda item: table.row(item, synced_at)


def table_hints(table: Table) -> EndpointResource:
    """What every load of ``table`` shares: its key, columns and contract."""
    return {
        "name": table.name,
        "primary_key": table.key_column,
        "write_disposition": "merge",
        "columns": table.columns(),
        "schema_contract": CONTRACT,
    }


def _first_start(pipeline: Pipeline, table: Table) -> str | None:
    """Where ``table``'s first routine read started, from the cursor dlt
    saved, or None before one has loaded."""
    sources = json_object(cast(object, pipeline.state.get("sources"))) or {}
    path = ("resources", table.name, "incremental", table.cursor_column or "")
    for source in sources.values():
        found: object = source
        for key in path:
            found = (json_object(found) or {}).get(key)
        first = (json_object(found) or {}).get("initial_value")
        if isinstance(first, str):
            return first
    return None


@dlt.resource(name="roster_tables", schema_contract=CONTRACT)
def every_table() -> Iterator[object]:
    """Create each table that does not exist, so a reader finds a table with
    nothing to read empty rather than missing."""
    for table in TABLES:
        yield dlt.mark.with_hints(
            dlt.mark.materialize_table_schema(),
            dlt.mark.make_hints(
                table_name=table.name,
                primary_key=table.key_column,
                write_disposition="merge",
                columns=table.columns(),
                additional_table_hints={"description": table.description},
            ),
            create_table_variant=True,
        )
    yield dlt.mark.with_hints(
        dlt.mark.materialize_table_schema(),
        dlt.mark.make_hints(
            table_name=DELETIONS,
            primary_key=("table_name", "row_key"),
            write_disposition="merge",
            columns=DELETION_COLUMNS,
            additional_table_hints={"description": DELETIONS_DESCRIPTION},
        ),
        create_table_variant=True,
    )


def _timed_out(error: BaseException | None) -> bool:
    """Whether Roster's gateway timeout is what failed the read."""
    while error is not None:
        if isinstance(error, requests.HTTPError):
            response = error.response
            return response is not None and response.status_code == GATEWAY_TIMEOUT
        error = error.__cause__ or error.__context__
    return False


@dataclass(frozen=True)
class Loader:
    """Loads reads of Roster into one pipeline."""

    writes: Writes
    token: str

    def load(self, read: Read, tables: Sequence[Table]) -> LoadInfo:
        """Load one read of ``tables``, repeating it with the next smaller
        reward page each time Roster times out."""
        sizes = REWARD_PAGE_SIZES if read.end else REWARD_PAGE_SIZES[1:]
        for size in sizes[:-1]:
            try:
                return self._load(read, tables, size)
            except PipelineStepFailed as error:
                if not _timed_out(error):
                    raise
        return self._load(read, tables, sizes[-1])

    def _load(self, read: Read, tables: Sequence[Table], size: int) -> LoadInfo:
        return self.writes.run([every_table(), *self._resources(read, tables, size)])

    def _resources(
        self, read: Read, tables: Sequence[Table], reward_page_size: int
    ) -> list[DltResource]:
        pipeline = self.writes.pipeline
        config: RESTAPIConfig = {
            "client": {
                "base_url": BASE_URL,
                "auth": {"type": "bearer", "token": self.token},
                "session": session(),
            },
            "resources": [
                {
                    **table_hints(table),
                    "endpoint": read.endpoint(
                        table,
                        reward_page_size
                        if table is REFERRAL_REWARDS
                        else table.page_size,
                        _first_start(pipeline, table),
                    ),
                    "processing_steps": [{"map": _shape(table, read.started)}],
                }
                for table in tables
            ],
        }
        found = rest_api_resources(config)
        for table, resource in zip(tables, found, strict=True):
            _ = resource.apply_hints(
                additional_table_hints={"description": table.description}
            )
        return found


def loader(env: Mapping[str, str]) -> Loader:
    """Settings and destination fail before any request."""
    destination = target(env, SOURCE)
    token = api_token(read_settings(env, SOURCE))
    return Loader(open_writes(destination.source_pipeline(DATASET)), token)


def _window(request: DayRequest, started: datetime) -> Read:
    """The UTC days asked for, both included, and never past ``started``."""
    start = datetime.combine(request.start, time(), UTC)
    end = started
    if request.end is not None:
        after = datetime.combine(request.end + timedelta(days=1), time(), UTC)
        end = min(started, after)
    if start >= end:
        raise ValueError(f"start {request.start} must be before the run's start")
    return Read(started, start, end)


def load(
    env: Mapping[str, str],
    request: DayRequest | None = None,
    started: datetime | None = None,
) -> Metadata:
    """A routine run, or with a ``request`` a read of those days. Tests
    supply ``started``; otherwise the run starts now."""
    started = started or datetime.now(UTC)
    roster = loader(env)
    pipeline = roster.writes.pipeline
    if request is None:
        read, tables = Read(started), TABLES
    else:
        read = _window(request, started)
        tables = [table for table in TABLES if table.cursor is not None]
    info = roster.load(read, tables)
    counts = row_counts(pipeline)
    report: Metadata = {
        "started": iso(started),
        **{f"{table.name}_rows": counts.get(table.name, 0) for table in tables},
        "load_ids": list(info.loads_ids),
    }
    if read.start is None or read.end is None:
        # Every change Roster stamped before the run began is loaded.
        coverage.publish(pipeline, SOURCE, started)
        return report
    return {**report, "window_start": iso(read.start), "window_end": iso(read.end)}
