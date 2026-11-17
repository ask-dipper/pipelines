"""The load cycle every Shopify source runs (ADR 0024).

Orders, customers and products load the same way. Each source supplies a ``Reader``, its
table declarations (``RawTables``) and its evidence rows; this module builds
the dlt resources, owns the Shopify connection and the shared run report, and
runs the steps in order:

1. A load package a crashed run left is finished first (``kit.writes``), so
   this run still loads its own window.
2. A refresh re-reads open rejects by ID in a separate load without the cursor,
   since a reject is older than the cursor.
3. The run's window loads. A reject seen again at a version already recorded
   is not appended twice.
4. Evidence is appended only after the window loads, so a row proves coverage.
   A run whose cursor had nothing left to read writes none.

A source maps each of its run types onto one read mode:

* ``refresh``: a dlt cursor on ``updated_at`` with a two-minute lag; the first
  run starts at ``start``.
* ``bounded``: exactly ``[start, end)`` on the run's date field; the refresh
  cursor is untouched.
* ``sweep``: every record updated before ``end``, with no cursor.

A reject stays open until a version at least as new loads, or until
reconciliation confirms the record deleted at source after the reject.

A source keeps either the current version of each record, or its versions
(``RejectLedger.seen``). With versions kept the record key includes
``updated_at``, and a record loads only when its content differs from the
content last read: ``content_hash`` over the parsed record, without its
``updated_at`` fields. The ``seen`` table holds one row per record with that
hash and when a run last read it, so ``updated_at`` of a version is when its
content was first read, and a change of time alone adds nothing.

``kit.writes`` owns the pending-package, loader-setting and payload-file rules.
"""

from __future__ import annotations

import hashlib
import json
import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import ClassVar, Literal, Protocol, cast

import dlt
from dlt.common.destination.exceptions import DestinationUndefinedEntity
from dlt.common.typing import TTableNames
from dlt.extract.hints import TResourceNestedHints
from dlt.extract.resource import DltResource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.kit import coverage
from analytics_ingestion.kit.writes import open_writes
from analytics_ingestion.shopify.client import (
    Budget,
    ExecutionLimits,
    RequestStats,
    ShopifyClient,
    Transport,
)
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.extract import REQUIRED_SCOPES, shop_identity
from analytics_ingestion.shopify.pipeline import (
    LAG_SECONDS,
    MERGE,
    SCHEMA_CONTRACT,
    Column,
    Row,
    append_resource,
    column_hints,
    ensure_child_tables,
    source_failures,
)
from analytics_ingestion.shopify.queries import API_VERSION, WindowField
from analytics_ingestion.shopify.settings import Settings

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
ReadMode = Literal["refresh", "bounded", "sweep"]
MetaValue = str | int | float | None
# Record ID to its newest rejected version.
Recorded = Mapping[str, datetime]
# Chooses the records of a bounded window to read in full, by ID.
Select = Callable[["Window"], Sequence[str]]


@dataclass(frozen=True)
class Run:
    """One run as the cycle sees it. ``kind`` is the source's own run type and
    is written to ``_extraction_kind``. Refresh uses ``start`` only as its first
    seed; a sweep ignores it."""

    run_id: str
    kind: str
    mode: ReadMode
    field: WindowField
    start: datetime
    end: datetime


@dataclass(frozen=True)
class Window:
    """What a reader is asked to read: ``field`` in ``[start, end)``, where a
    ``start`` of None means all time."""

    field: WindowField
    start: datetime | None
    end: datetime


@dataclass(frozen=True)
class Reject:
    """A record version that failed parsing at ingestion."""

    record_id: str
    version: datetime
    reason: str


@dataclass(frozen=True)
class Tally:
    """A reader's counts for one finished read. ``rejects`` are final: a
    reader leaves out any it saw superseded by a version it kept."""

    records: int
    pages: int
    moved: int
    outside_window: int
    rejects: Sequence[Reject]


# Parsed rows from one source page, each with the time its page was read.
Page = Sequence[tuple[Row, datetime]]


class Reader(Protocol):
    """Reads one source. The cycle asks a fresh reader for each read."""

    def read(self, window: Window) -> Iterator[Page]: ...

    def read_ids(self, ids: Sequence[str]) -> Iterator[Page]:
        """Current versions of these records; a deleted record is absent."""
        ...

    def tally(self) -> Tally:
        """Counts for the read; valid once reading has finished."""
        ...


@dataclass(frozen=True)
class RejectLedger:
    """Where a source records rejects and what closes one. ``key`` names the
    record identity in all three tables. A newer loaded version closes a
    reject. So does a confirmed deletion, for a source with a status table, or
    a later complete full sweep of ``entity``, for one with ``sweeps``: that
    sweep read every record, so a record it did not read no longer exists.

    A source that keeps versions names its ``seen`` table: one row per record
    with the hash of the content last read. There a version read whole closes
    a reject, whether or not it loaded as a new version."""

    table: str
    records: str
    key: str
    status_table: str | None = None
    deleted_status: str = ""
    checked_at: str = ""
    # The evidence table of the source's sweeps, and the entity swept.
    sweeps: str | None = None
    entity: str = ""
    seen: str | None = None


@dataclass(frozen=True)
class EntityEvidence:
    """Where a source writes one evidence row per entity per run, and the
    ``entity`` its rows name (``columns.evidence_columns``)."""

    table: str
    entity: str
    columns: Sequence[Column]


@dataclass(frozen=True)
class RawTables:
    """A source's raw tables. The record table is ``rejects.records``, merged on
    (shop_id, ``rejects.key``), and on ``updated_at`` too when the source
    keeps versions (``rejects.seen``, declared by ``seen_columns``).
    With ``evidence`` the cycle writes the entity's evidence row itself."""

    rejects: RejectLedger
    columns: Sequence[Column]
    nested: Mapping[tuple[str, ...], Sequence[Column]]
    reject_columns: Sequence[Column]
    query_version: str
    extraction_revision: int
    seen_columns: Sequence[Column] = ()
    evidence: EntityEvidence | None = None


@dataclass
class Connection:
    """The shop a run reads. Each client's request costs reach ``stats``."""

    shop_id: str
    stats: list[RequestStats]
    _make: Callable[[], ShopifyClient]

    def client(self) -> ShopifyClient:
        """A new client; clients are not thread-safe, so one per reader."""
        made = self._make()
        self.stats.append(made.stats)
        return made


def new_client(
    settings: Settings,
    limits: ExecutionLimits,
    *,
    transport: Transport | None = None,
    sleeper: Callable[[float], None] = time.sleep,
) -> ShopifyClient:
    """A client for the configured shop with its own budget."""
    return ShopifyClient(
        settings.credentials.shop_domain,
        settings.credentials.access_token,
        Budget(limits, sleeper=sleeper),
        transport,
    )


def connect(
    settings: Settings,
    scopes: frozenset[str] = REQUIRED_SCOPES,
    *,
    limits: ExecutionLimits,
    transport: Transport | None = None,
    sleeper: Callable[[float], None] = time.sleep,
) -> Connection:
    """Check the credential reaches the configured shop with ``scopes``."""

    def make() -> ShopifyClient:
        return new_client(settings, limits, transport=transport, sleeper=sleeper)

    stats: list[RequestStats] = []
    first = make()
    stats.append(first.stats)
    return Connection(shop_identity(first, scopes), stats, make)


@dataclass
class CycleReport:
    """Throughput and outcome evidence; counts and costs only, no payloads.
    Each source's run report extends it with its own fields and keys."""

    RECORDS_KEY: ClassVar[str] = "records"

    run_id: str
    kind: str
    window_start: datetime | None = None
    window_end: datetime | None = None
    observed_started_at: datetime | None = None
    observed_finished_at: datetime | None = None
    records: int = 0
    # Versions loaded, for a source that keeps versions.
    versions: int = 0
    pages: int = 0
    moved: int = 0
    outside_window: int = 0
    rejects: int = 0
    rereads: int = 0
    open_rejects: int = 0
    oldest_open_reject: datetime | None = None
    # Every change before this instant is loaded; None when the run cannot say.
    complete_until: datetime | None = None
    extract_seconds: float = 0.0
    stats: list[RequestStats] = field(default_factory=list)
    load_ids: list[str] = field(default_factory=list)

    def extra_metadata(self) -> Mapping[str, MetaValue]:
        """A source's own metadata keys, placed before ``load_ids``."""
        return {}

    def metadata(self) -> Mapping[str, MetaValue]:
        floors = [s.min_available for s in self.stats if s.min_available is not None]
        return {
            "kind": self.kind,
            "window_start": _iso(self.window_start),
            "window_end": _iso(self.window_end),
            self.RECORDS_KEY: self.records,
            "rejects": self.rejects,
            "rereads": self.rereads,
            "open_rejects": self.open_rejects,
            "moved": self.moved,
            "outside_window": self.outside_window,
            "pages": self.pages,
            "requests": sum(sum(s.requests.values()) for s in self.stats),
            "throttled": sum(s.throttled for s in self.stats),
            "requested_cost": sum(s.requested_cost for s in self.stats),
            "actual_cost": sum(s.actual_cost for s in self.stats),
            "min_available": min(floors) if floors else None,
            "extract_seconds": round(self.extract_seconds, 3),
            **self.extra_metadata(),
            "load_ids": ",".join(self.load_ids),
        }


def _iso(value: datetime | None) -> str | None:
    return None if value is None else value.isoformat()


def run_load_cycle(
    pipeline: Pipeline,
    connection: Connection,
    run: Run,
    tables: RawTables,
    report: CycleReport,
    *,
    reader: Callable[[], Reader],
    evidence: Callable[[], Sequence[DltResource]] = list,
    evidence_start: datetime | None = None,
    select: Select | None = None,
) -> None:
    """Run the four steps, filling ``report``. ``reader`` makes a fresh reader
    for each read. With ``select``, a bounded run reads in full only the
    records it returns for the window, by ID; the run is still a read of that
    window and records it as one. Evidence that proves coverage is the entity row of
    ``tables.evidence`` (``evidence_row``), if declared, and what ``evidence``
    builds; ``evidence_start`` replaces the row's ``window_start`` when the
    source chose what to read itself. Source failures surface as
    ShopifyIngestionError."""
    if select is not None and run.mode != "bounded":
        raise ValueError("Only a bounded run can select the records it reads")
    report.stats = connection.stats
    ledger, shop_id = tables.rejects, connection.shop_id
    with ExitStack() as destination:
        with source_failures():
            writes = open_writes(pipeline)
            if isinstance(pipeline.destination, dlt.destinations.duckdb):
                # Keep the local engine alive between dlt clients, but only
                # after the write policy has accepted the loader settings.
                # This opens no transaction; workers retain their own handles.
                destination.enter_context(pipeline.sql_client())  # pyright: ignore[reportArgumentType] # dlt's __exit__ annotation omits the None arguments used on success.
            known = (
                open_rejects(pipeline, shop_id, ledger) if run.mode == "refresh" else {}
            )
            if known:
                report.rereads = len(known)
                resource = _resource(
                    run,
                    tables,
                    shop_id,
                    reader(),
                    _versions(known),
                    report,
                    _seen_hashes(pipeline, shop_id, ledger),
                    sorted(known),
                )
                report.load_ids += writes.run(resource).loads_ids
                known = open_rejects(pipeline, shop_id, ledger)
            window = _resource(
                run,
                tables,
                shop_id,
                reader(),
                _versions(known),
                report,
                _seen_hashes(pipeline, shop_id, ledger),
                select=select,
            )
            report.load_ids += writes.run(window).loads_ids
        _count_open_rejects(pipeline, shop_id, ledger, report)
        if report.observed_started_at is not None:
            ensure_child_tables(pipeline, ledger.records, tables.nested)
            rows = list(evidence())
            if tables.evidence is not None:
                row = evidence_row(run, shop_id, tables, report, evidence_start)
                declared = tables.evidence
                rows.insert(0, append_resource(declared.table, [row], declared.columns))
            _ = writes.run(rows)
            if ledger.sweeps is not None:
                # The evidence just loaded may close rejects.
                _count_open_rejects(pipeline, shop_id, ledger, report)
            report.complete_until = _complete_until(run, report)


def _complete_until(run: Run, report: CycleReport) -> datetime | None:
    """How far the records are complete once the run's window and evidence
    have loaded (``kit.coverage``). A refresh continues from its cursor and a
    sweep reads everything, so both are complete to the window's end, less the
    lag Shopify may take to show a change, and never past the start of the
    read. Open rejects do not hold the claim back: the window was read whole,
    and the ``open_rejects`` check reports a record that failed to parse. A
    bounded window says nothing about changes outside it."""
    started, end = report.observed_started_at, report.window_end
    if run.mode == "bounded" or started is None or end is None:
        return None
    return min(end, started) - timedelta(seconds=LAG_SECONDS)


def publish_coverage(pipeline: Pipeline, source: str, *reports: CycleReport) -> None:
    """Publish ``source`` as complete as far as every cycle of the run is.
    A run in which any cycle claims nothing publishes nothing."""
    claims = [report.complete_until for report in reports]
    known = [claim for claim in claims if claim is not None]
    if known and len(known) == len(claims):
        coverage.publish(pipeline, source, min(known))


def evidence_row(
    run: Run,
    shop_id: str,
    tables: RawTables,
    report: CycleReport,
    start: datetime | None = None,
) -> Row:
    """The entity row of ``tables.evidence``, loaded only after the records
    load, so it proves coverage. ``start`` replaces the read's start."""
    if tables.evidence is None:
        raise ValueError(f"{tables.rejects.records} declares no entity evidence")
    sweep = run.kind == "sweep"
    # A sweep reads every record, so its own rejects say what it missed. A
    # window's suppressed duplicate rejects still leave unresolved records.
    rejects = report.rejects if sweep else max(report.rejects, report.open_rejects)
    return {
        "shop_id": shop_id,
        "batch_id": run.run_id,
        "entity": tables.evidence.entity,
        "kind": run.kind,
        "window_start": start or report.window_start,
        "window_end": report.window_end,
        "completeness": "partial" if report.moved or rejects else "complete",
        "is_full_sweep": sweep,
        "observed_started_at": report.observed_started_at,
        "observed_finished_at": report.observed_finished_at,
        "completed_at": datetime.now(UTC),
        "records_observed": report.records,
        "versions_loaded": report.versions,
        "rejects": rejects,
        "pages": report.pages,
        "load_ids": ",".join(report.load_ids),
        "api_version": API_VERSION,
        "query_version": tables.query_version,
        "extraction_revision": tables.extraction_revision,
    }


def _count_open_rejects(
    pipeline: Pipeline, shop_id: str, ledger: RejectLedger, report: CycleReport
) -> None:
    still_open = open_rejects(pipeline, shop_id, ledger)
    report.open_rejects = len(still_open)
    report.oldest_open_reject = min(
        (first for _, first in still_open.values()), default=None
    )


def content_hash(row: Row) -> str:
    """Hash of a parsed record and its children without any ``updated_at``
    field, which Shopify advances when nothing a source reads has changed."""

    def content(value: object) -> object:
        if isinstance(value, dict):
            return {
                key: content(item)
                for key, item in cast(dict[str, object], value).items()
                if not key.endswith("updated_at")
            }
        if isinstance(value, list):
            return [content(item) for item in cast(list[object], value)]
        return value

    text = json.dumps(content(row), sort_keys=True, default=str)
    return hashlib.sha256(text.encode()).hexdigest()


def _seen_hashes(
    pipeline: Pipeline, shop_id: str, ledger: RejectLedger
) -> dict[str, str]:
    """Record ID to the hash of the content last read; empty for a source
    that keeps no versions, and before its first load."""
    if ledger.seen is None:
        return {}
    with pipeline.sql_client() as client:
        seen = client.make_qualified_table_name(ledger.seen)
        try:
            rows: Sequence[Sequence[object]] | None = client.execute_sql(
                f"select {ledger.key}, content_hash from {seen} where shop_id = %s",
                shop_id,
            )
        except DestinationUndefinedEntity:
            return {}
    return {str(key): str(found) for key, found in rows or []}


def _versions(known: Mapping[str, tuple[datetime, datetime]]) -> Recorded:
    return {key: version for key, (version, _) in known.items()}


def _cursor(run: Run) -> dlt.sources.incremental[datetime] | None:
    if run.mode == "refresh":
        return dlt.sources.incremental[datetime](
            "updated_at", initial_value=run.start, lag=LAG_SECONDS
        )
    if run.mode == "bounded":
        # An explicit end makes the run stateless: the refresh cursor is untouched.
        return dlt.sources.incremental[datetime](
            run.field,
            initial_value=run.start,
            end_value=run.end,
            on_cursor_value_missing="include",
        )
    return None


def _resource(
    run: Run,
    tables: RawTables,
    shop_id: str,
    reader: Reader,
    recorded: Recorded,
    report: CycleReport,
    hashes: dict[str, str],
    ids: Sequence[str] = (),
    *,
    select: Select | None = None,
) -> DltResource:
    """Merge resource on (shop_id, key), or on (shop_id, key, updated_at) when
    the source keeps versions; rejects go to an append table. With versions
    kept, ``hashes`` holds the content last read of each record: every record
    read updates its row in the seen table, and loads only if its content
    differs.

    Without ``ids`` it reads the run's window and fills ``report``. With
    ``ids`` it re-reads those records without a cursor, so dlt keeps rows older
    than the refresh cursor, and only counts rejects. A record read twice keeps
    its newest ``updated_at`` through dlt's dedup, unless versions are kept.
    ``recorded`` maps open rejects to their newest rejected version, so a
    record that fails again at that version is not appended twice.

    With ``select`` it reads the window's chosen records by ID and still
    fills ``report`` as a read of the window. It takes no cursor: a record
    read by ID may be at a version past the window's end, which a bounded
    cursor would drop."""
    ledger = tables.rejects
    cursor = None if ids or select is not None else _cursor(run)

    def rows(
        window: dlt.sources.incremental[datetime] | None = cursor,
    ) -> Iterator[object]:
        began = time.monotonic()
        if ids:
            pages = reader.read_ids(ids)
        else:
            start = (window.start_value if window else None) or (
                EPOCH if run.mode == "sweep" else run.start
            )
            report.window_start, report.window_end = start, run.end
            if start >= run.end:
                return
            report.observed_started_at = datetime.now(UTC)
            sweep = run.mode == "sweep"
            asked = Window(run.field, None if sweep else start, run.end)
            pages = (
                reader.read(asked) if select is None else reader.read_ids(select(asked))
            )
        loaded = 0
        for page in pages:
            seen, records = _page_rows(page, run, tables, shop_id, hashes)
            if seen and ledger.seen is not None:
                yield dlt.mark.with_table_name(seen, ledger.seen)
            if records:
                loaded += len(records)
                yield records
        tally = reader.tally()
        if ledger.seen is not None:
            report.versions += loaded
        if not ids:
            report.observed_finished_at = datetime.now(UTC)
            report.extract_seconds = time.monotonic() - began
            report.records, report.pages = tally.records, tally.pages
            report.moved, report.outside_window = tally.moved, tally.outside_window
        if not loaded:
            yield dlt.mark.materialize_table_schema()
        fresh = [
            reject
            for reject in tally.rejects
            if reject.record_id not in recorded
            or recorded[reject.record_id] < reject.version
        ]
        report.rejects += len(fresh)
        rejected_at = datetime.now(UTC)
        for reject in fresh:
            yield dlt.mark.with_table_name(
                {
                    "shop_id": shop_id,
                    ledger.key: reject.record_id,
                    "updated_at": reject.version,
                    "run_id": run.run_id,
                    "error": reject.reason,
                    "rejected_at": rejected_at,
                },
                ledger.table,
            )

    return _declared(rows, tables)


def _page_rows(
    page: Page, run: Run, tables: RawTables, shop_id: str, hashes: dict[str, str]
) -> tuple[list[Row], list[Row]]:
    """One page as rows of the seen table and of the record table, each with
    the run's metadata. With versions kept, every record read gets a seen row
    and only a record whose content differs from ``hashes`` gets a record row;
    ``hashes`` then holds its new content."""
    ledger = tables.rejects
    records: list[Row] = []
    seen: list[Row] = []
    for row, observed_at in page:
        metadata: Row = {
            "_batch_id": run.run_id,
            "_observed_at": observed_at,
            "_extraction_kind": run.kind,
        }
        if ledger.seen is not None:
            record_id = str(row[ledger.key])
            digest = content_hash(row)
            seen.append(
                {
                    "shop_id": shop_id,
                    ledger.key: record_id,
                    "updated_at": row["updated_at"],
                    "content_hash": digest,
                    **metadata,
                }
            )
            if hashes.get(record_id) == digest:
                continue
            hashes[record_id] = digest
            metadata["content_hash"] = digest
        records.append(
            {
                **row,
                **metadata,
                "_query_version": tables.query_version,
                "_extraction_revision": tables.extraction_revision,
                "_api_version": API_VERSION,
            }
        )
    return seen, records


def _declared(rows: Callable[..., Iterator[object]], tables: RawTables) -> DltResource:
    """The dlt resource of ``rows``: the record table merged on its key, the
    append-only rejects table and, with versions kept, the seen table."""
    ledger = tables.rejects
    columns = column_hints(tables.columns)
    key: tuple[str, ...] = ("shop_id", ledger.key)
    if ledger.seen is not None:
        key = (*key, "updated_at")
    else:
        columns["updated_at"]["dedup_sort"] = "desc"
    nested: dict[TTableNames, TResourceNestedHints] = {
        path: {"columns": column_hints(declared)}
        for path, declared in tables.nested.items()
    }
    resource = dlt.resource(
        rows,
        name=ledger.records,
        write_disposition=MERGE,
        primary_key=key,
        columns=columns,
        nested_hints=nested,
        schema_contract=SCHEMA_CONTRACT,
    )
    # A variant starts from the resource hints; clear the record columns and
    # keys first, then declare the append-only rejects table.
    for declared in ({}, column_hints(tables.reject_columns)):
        resource.apply_hints(
            table_name=ledger.table,
            write_disposition="append",
            columns=declared,
            primary_key=[],
            nested_hints={},
            create_table_variant=True,
        )
    if ledger.seen is not None:
        seen_hints = column_hints(tables.seen_columns)
        seen_hints["_observed_at"]["dedup_sort"] = "desc"
        for declared in ({}, seen_hints):
            resource.apply_hints(
                table_name=ledger.seen,
                write_disposition=MERGE,
                columns=declared,
                primary_key=["shop_id", ledger.key],
                nested_hints={},
                create_table_variant=True,
            )
    return resource


def open_rejects(
    pipeline: Pipeline, shop_id: str, ledger: RejectLedger
) -> dict[str, tuple[datetime, datetime]]:
    """Record ID to (newest rejected version, first rejected_at) for rejects
    that no loaded version supersedes and that no later confirmed deletion or
    complete sweep closes. Empty before the first rejects are written."""
    with pipeline.sql_client() as client:

        def exists(table: str) -> bool:
            try:
                client.execute_sql(f"select 1 from {table} where 1 = 0")
            except DestinationUndefinedEntity:
                return False
            return True

        rejects = client.make_qualified_table_name(ledger.table)
        records = client.make_qualified_table_name(ledger.seen or ledger.records)
        key = ledger.key
        resolved = ""
        closing = ""
        # The status or evidence table appears with the first reconciliation
        # or load. Keep the resolution in SQL so its history is not read into
        # memory.
        if ledger.status_table is not None:
            status = client.make_qualified_table_name(ledger.status_table)
            if exists(status):
                closing = ledger.deleted_status
                resolved = f"""and not exists (
                    select 1 from {status} s where s.shop_id = r.shop_id
                    and s.{key} = r.{key} and s.status = %s
                    and s.{ledger.checked_at} >= r.rejected_at)"""
        elif ledger.sweeps is not None:
            sweeps = client.make_qualified_table_name(ledger.sweeps)
            if exists(sweeps):
                closing = ledger.entity
                resolved = f"""and not exists (
                    select 1 from {sweeps} s where s.shop_id = r.shop_id
                    and s.entity = %s and s.is_full_sweep
                    and s.completeness = 'complete'
                    and s.observed_started_at >= r.rejected_at)"""
        arguments = (shop_id, closing) if resolved else (shop_id,)
        # A source that keeps versions has no seen table until it reads a
        # record whole.
        loaded = ""
        if exists(records):
            loaded = f"""and not exists (
                select 1 from {records} c where c.shop_id = r.shop_id
                and c.{key} = r.{key} and c.updated_at >= r.updated_at)"""
        try:
            rows: Sequence[Sequence[object]] | None = client.execute_sql(
                f"""select r.{key}, max(r.updated_at), min(r.rejected_at)
                from {rejects} r where r.shop_id = %s {loaded}
                {resolved}
                group by r.{key}""",
                *arguments,
            )
        except DestinationUndefinedEntity:
            return {}
    result: dict[str, tuple[datetime, datetime]] = {}
    for record_id, version, first in rows or []:
        if not isinstance(version, datetime) or not isinstance(first, datetime):
            raise SourceError("Open rejects returned a non-timestamp value")
        result[str(record_id)] = (version.astimezone(UTC), first.astimezone(UTC))
    return result
