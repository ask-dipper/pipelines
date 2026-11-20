"""dlt-native Shopify orders source (ADR 0024).

Pages the Admin GraphQL ``orders`` connection sorted by ``updated_at`` and
follows every nested connection to its final page before an order is kept.
Each page is handed to dlt as it is read, so memory stays flat as runs grow;
dlt keeps the newest version of an order seen twice. Incomplete source data
raises, and dlt discards the run's extract, so a failed run loads nothing.
An order whose content breaks the row contract is appended to the rejects
table while the rest of the run loads. ``load_cycle`` owns the steps around
the read and the dlt resources: reject re-reads, reject closure and evidence.

Windows are closed at the start and open at the end. Shopify's ``<`` matches
the whole end second, so rows at or after the end are dropped here. Several
workers can read one window: it is cut into contiguous pieces balanced by
Shopify's order counts, and each worker takes the next piece with its own
client, so a sale day cannot leave one reader most of a run.

It writes the environment's raw dataset.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Generator, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from itertools import batched
from queue import Empty, SimpleQueue
from threading import Event
from typing import ClassVar, Literal

from analytics_client_config import Lookback
from dlt.extract.resource import DltResource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.shopify.client import ExecutionLimits, ShopifyClient, Transport
from analytics_ingestion.shopify.errors import ConfigurationError, SourceError
from analytics_ingestion.shopify.extract import count_orders, next_cursor
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    gid,
    objects,
    parse_instant,
    required_str,
)
from analytics_ingestion.shopify.load_cycle import (
    EPOCH,
    Connection,
    CycleReport,
    MetaValue,
    Page,
    RawTables,
    ReadMode,
    Run,
    Tally,
    Window,
    connect,
    publish_coverage,
    run_load_cycle,
)
from analytics_ingestion.shopify.lookback import listed_versions, loaded_versions, stale
from analytics_ingestion.shopify.model import (
    BATCH_EVIDENCE_COLUMNS,
    BATCH_EVIDENCE_TABLE,
    NESTED_TABLES,
    ORDER_COLUMNS,
    REJECT_COLUMNS,
    REJECTS_TABLE,
    ROOT_TABLE,
    SOURCE_STATUS_TABLE,
    OrderException,
    ParsedOrder,
    RefundChildren,
    parse_order,
)
from analytics_ingestion.shopify.pipeline import Row, append_resource, pipeline
from analytics_ingestion.shopify.queries import (
    API_VERSION,
    ORDER_CHILD_FIELDS,
    PAGED_QUERY_VERSION,
    REFUND_CHILD_FIELDS,
    REFUNDS_PER_HYDRATION_REQUEST,
    WindowField,
    agreement_sales_query,
    format_instant,
    order_child_page_query,
    order_lines_page_query,
    orders_page_query,
    refund_child_page_query,
    refund_children_query,
    search_window,
)
from analytics_ingestion.shopify.rejects import Reject, RejectLedger
from analytics_ingestion.shopify.settings import Settings
from analytics_ingestion.shopify.windows import MAX_WINDOW_NODES

EXTRACTION_REVISION = 4
REREAD_IDS_PER_SEARCH = 50
# Each reader holds one page, so these stop a runaway reader rather than bound
# memory; the request cap is the main guard.
READER_LIMITS = ExecutionLimits(
    max_source_bytes=1024 * 1024 * 1024, max_active_seconds=60 * 60
)
ExtractionKind = Literal["refresh", "lookback", "reextract"]
# A window over ``workers`` times this many orders is cut into pieces of at
# most ``max(total / (2 * workers), PIECE_ORDERS)`` orders, so readers finish
# together; a smaller one keeps one even time slice per reader.
PIECE_ORDERS = 2_000
type Counter = Callable[[datetime, datetime], tuple[int, bool]]
# A reject closes once a version at least as new loads, or once count
# reconciliation marks the order unavailable after the reject.
REJECTS = RejectLedger(
    REJECTS_TABLE,
    ROOT_TABLE,
    "order_id",
    SOURCE_STATUS_TABLE,
    "unavailable",
    "detected_at",
)

ORDER_TABLES = RawTables(
    REJECTS,
    ORDER_COLUMNS,
    NESTED_TABLES,
    REJECT_COLUMNS,
    PAGED_QUERY_VERSION,
    EXTRACTION_REVISION,
)


@dataclass(frozen=True)
class OrdersRun:
    """One run. Refresh resumes from the dlt cursor and uses ``start`` only as
    the first seed; lookback and reextract read exactly ``[start, end)``."""

    run_id: str
    kind: ExtractionKind
    start: datetime
    end: datetime
    workers: int = 1

    @property
    def field(self) -> WindowField:
        return "created_at" if self.kind == "reextract" else "updated_at"


# Complete orders from one source page, each with the time its page was read.
OrderPage = list[tuple[ParsedOrder, datetime]]
# What an orders reader hands the consumer: a page, its evidence or its failure.
type _Handed = SimpleQueue[OrderPage | Observed | Exception]


@dataclass
class Observed:
    """Newest version seen per order, plus rejects and evidence. Orders
    themselves go to dlt page by page and are not held here."""

    versions: dict[str, datetime] = field(default_factory=dict)
    rejects: list[OrderException] = field(default_factory=list)
    pages: int = 0
    moved: int = 0
    outside_window: int = 0

    def keep(self, order_id: str, updated_at: datetime) -> None:
        prior = self.versions.get(order_id)
        if prior is None or prior < updated_at:
            self.versions[order_id] = updated_at

    def absorb(self, other: Observed) -> None:
        for order_id, updated_at in other.versions.items():
            self.keep(order_id, updated_at)
        self.rejects.extend(other.rejects)
        self.pages += other.pages
        self.moved += other.moved
        self.outside_window += other.outside_window

    def open_rejects(self) -> list[OrderException]:
        """Rejects not superseded by a loaded observation of the same order."""
        return [
            reject
            for reject in self.rejects
            if reject.order_id not in self.versions
            or self.versions[reject.order_id] < reject.updated_at
        ]


class PageReader:
    """Reads one window slice page by page, recording evidence in ``observed``.
    Clients are not thread-safe; one per reader."""

    def __init__(
        self, client: ShopifyClient, shop_id: str, cap: int = MAX_WINDOW_NODES
    ) -> None:
        self.client = client
        self.shop_id = shop_id
        self.cap = cap
        self.observed = Observed()

    def read(
        self, field: WindowField, start: datetime, end: datetime
    ) -> Iterator[OrderPage]:
        """Orders with ``field`` in ``[start, end)``.

        Shopify stops a search near 25,000 nodes, sometimes without an error,
        and nothing bounds the orders of one piece (``balanced``). Orders come
        sorted by ``updated_at``, so a search that reaches ``cap`` nodes goes
        on as a new search from the second of its last node. The orders of
        that second are read twice, and dlt keeps one row of each. If one
        second holds a whole cap of orders the run fails."""
        key = "updatedAt" if field == "updated_at" else "createdAt"
        window = search_window(field, start, end)

        def accept(node: JsonObject) -> bool:
            return start <= parse_instant(required_str(node, key), key) < end

        floor: datetime | None = None
        while True:
            search = window
            if floor is not None:
                search = f'{window} updated_at:>="{format_instant(floor)}"'
            last = yield from self._search(search, accept, self.cap)
            if last is None:
                return
            if floor is not None and last.replace(microsecond=0) <= floor:
                raise SourceError(
                    f"At least {self.cap} orders share one updated_at second; "
                    "the window cannot be split"
                )
            floor = last.replace(microsecond=0)

    def read_ids(self, order_ids: Sequence[str]) -> Iterator[OrderPage]:
        """Current versions of these orders; a deleted order is simply absent."""
        for batch in batched(order_ids, REREAD_IDS_PER_SEARCH):
            yield from self._read_batch(set(batch))

    def _read_batch(self, wanted: set[str]) -> Iterator[OrderPage]:
        numbers = [order_id.rsplit("/", 1)[-1] for order_id in sorted(wanted)]
        if not all(number.isdigit() for number in numbers):
            raise SourceError("Order identity is not numeric")
        search = " OR ".join(f"id:{number}" for number in numbers)
        return self._search(search, lambda node: node.get("id") in wanted)

    def _search(
        self, search: str, accept: Callable[[JsonObject], bool], cap: int = 0
    ) -> Generator[OrderPage, None, datetime | None]:
        """Pages of one search. With a ``cap``, a search that reaches it
        stops and returns the ``updatedAt`` of its last node."""
        result = self.observed
        cursors: set[str] = set()
        cursor: str | None = None
        read = 0
        while True:
            observed_at = datetime.now(UTC)
            data = self.client.query(
                orders_page_query(),
                {"search": search, "after": cursor},
                path="orders_page",
            )
            page = as_object(data.get("orders"), "orders")
            result.pages += 1
            roots: list[JsonObject] = []
            nodes = objects(page.get("nodes"), "orders")
            for node in nodes:
                if accept(node):
                    roots.append(node)
                else:
                    result.outside_window += 1
            yield self._complete(roots, observed_at)
            read += len(nodes)
            if cap and read >= cap:
                last = required_str(nodes[-1], "updatedAt")
                return parse_instant(last, "updatedAt")
            cursor = next_cursor(page, cursors, "orders")
            if cursor is None:
                return None

    def _complete(
        self, roots: Sequence[JsonObject], observed_at: datetime
    ) -> OrderPage:
        result = self.observed
        complete: OrderPage = []
        followed: list[tuple[JsonObject, list[JsonObject]]] = []
        for root in roots:
            order_id = gid(root.get("id"), "Order", "order.id")
            lines = self._follow(order_id, "lineItems", root, order_lines_page_query())
            children: JsonObject = {}
            for name in ORDER_CHILD_FIELDS:
                nodes = self._follow(order_id, name, root, order_child_page_query(name))
                if nodes is not None and name == "agreements":
                    nodes = self._agreements(order_id, nodes)
                if nodes is None:
                    break
                children[name] = nodes
            if lines is None or len(children) != len(ORDER_CHILD_FIELDS):
                # The order changed between pages; a later read sees the new
                # version (re-extraction sort order or the next refresh).
                result.moved += 1
                continue
            followed.append(({**root, **children}, lines))
        refunds = self._refunds(
            [
                gid(item.get("id"), "Refund", "refund.id")
                for data, _ in followed
                for item in objects(data.get("refunds"), "refunds")
            ]
        )
        for data, lines in followed:
            parsed = parse_order(self.shop_id, data, lines, refunds)
            if isinstance(parsed, ParsedOrder):
                result.keep(parsed.order_id, parsed.updated_at)
                complete.append((parsed, observed_at))
            elif parsed.reason == "refund_children_missing":
                result.moved += 1
            elif parsed.reason.startswith("contract:"):
                result.rejects.append(parsed)
            else:
                raise SourceError(
                    f"Incomplete order {parsed.order_id}: {parsed.reason}"
                )
        return complete

    def _follow(
        self, order_id: str, name: str, root: JsonObject, document: str
    ) -> list[JsonObject] | None:
        """Every node of one order connection, or None if the order vanished."""
        page = as_object(root.get(name), name)
        nodes = objects(page.get("nodes"), name)
        cursors: set[str] = set()
        while (cursor := next_cursor(page, cursors, name)) is not None:
            data = self.client.query(
                document, {"id": order_id, "after": cursor}, path=f"order_page:{name}"
            )
            if data.get("order") is None:
                return None
            parent = as_object(data.get("order"), "order page")
            if parent.get("id") != order_id:
                raise SourceError("Order page returned another identity")
            page = as_object(parent.get(name), name)
            nodes.extend(objects(page.get("nodes"), name))
        _unique(nodes, "index" if name == "discountApplications" else "id", name)
        return nodes

    def _agreements(
        self, order_id: str, agreements: Sequence[JsonObject]
    ) -> list[JsonObject] | None:
        result: list[JsonObject] = []
        for agreement in agreements:
            sales = self._sales(order_id, agreement)
            if sales is None:
                return None
            result.append({**agreement, "sales": sales})
        return result

    def _sales(self, order_id: str, agreement: JsonObject) -> list[JsonObject] | None:
        identity = required_str(agreement, "id")
        suffix = identity.rsplit("/", 1)[-1]
        if not suffix.isdigit():
            raise SourceError("Invalid sales agreement identity")
        page = as_object(agreement.get("sales"), "sales")
        sales = objects(page.get("nodes"), "sales")
        cursors: set[str] = set()
        while (cursor := next_cursor(page, cursors, "sales")) is not None:
            data = self.client.query(
                agreement_sales_query(),
                {"id": order_id, "search": f"id:{suffix}", "after": cursor},
                path="sales_page",
            )
            if data.get("order") is None:
                return None
            parent = as_object(data.get("order"), "sales order")
            if parent.get("id") != order_id:
                raise SourceError("Sales page returned another order")
            matches = objects(
                as_object(parent.get("agreements"), "agreements").get("nodes"),
                "agreements",
            )
            if not matches:
                return None
            if len(matches) != 1 or matches[0].get("id") != identity:
                raise SourceError("Sales page did not resolve its agreement")
            page = as_object(matches[0].get("sales"), "sales")
            sales.extend(objects(page.get("nodes"), "sales"))
        _unique(sales, "id", "sales")
        return sales

    def _refunds(self, refund_ids: Sequence[str]) -> dict[str, RefundChildren]:
        """Complete child connections; a refund that vanished is left out."""
        result: dict[str, RefundChildren] = {}
        for batch in batched(refund_ids, REFUNDS_PER_HYDRATION_REQUEST):
            nodes = self.client.nodes(
                refund_children_query(), batch, path="refund_children"
            )
            for refund_id, refund in zip(batch, nodes, strict=True):
                if refund is None:
                    continue
                lines, adjustments, shipping, transactions = (
                    self._refund_pages(refund_id, name, refund)
                    for name in REFUND_CHILD_FIELDS
                )
                result[refund_id] = RefundChildren(
                    lines, adjustments, shipping, transactions
                )
        return result

    def _refund_pages(
        self, refund_id: str, name: str, refund: JsonObject
    ) -> list[JsonObject]:
        page = as_object(refund.get(name), name)
        nodes = objects(page.get("nodes"), name)
        cursors: set[str] = set()
        while (cursor := next_cursor(page, cursors, "refund child")) is not None:
            data = self.client.query(
                refund_child_page_query(name),
                {"id": refund_id, "after": cursor},
                path=f"refund_page:{name}",
            )
            page = as_object(as_object(data.get("node"), "refund").get(name), name)
            nodes.extend(objects(page.get("nodes"), name))
        identities = [str(node["id"]) for node in nodes if node.get("id") is not None]
        if len(set(identities)) != len(identities):
            raise SourceError("Duplicate refund child identity")
        return nodes


def _unique(nodes: Sequence[JsonObject], key: str, label: str) -> None:
    identities = [node.get(key) for node in nodes]
    if None in identities or len(set(map(str, identities))) != len(identities):
        raise SourceError(f"Missing or duplicate {label} identity")


def slices(
    start: datetime, end: datetime, parts: int
) -> list[tuple[datetime, datetime]]:
    """Contiguous whole-second slices covering ``[start, end)``."""
    seconds = int((end - start).total_seconds())
    parts = max(1, min(parts, seconds))
    bounds = [start + timedelta(seconds=seconds * i // parts) for i in range(parts)]
    return list(zip(bounds, [*bounds[1:], end], strict=True))


def balanced(
    count: Counter, start: datetime, end: datetime, workers: int
) -> list[tuple[datetime, datetime]]:
    """Contiguous whole-second pieces covering ``[start, end)``.

    A window holding more than ``workers * PIECE_ORDERS`` orders is halved by
    time until each piece holds at most the target (see PIECE_ORDERS) or spans
    under two seconds; counts only balance the work, so orders that move
    between counting and reading are still read. A count that is not exact
    counts as over the target. One worker never counts."""
    even = slices(start, end, workers)
    if workers == 1:
        return even
    total, exact = count(start, end)
    if exact and total <= workers * PIECE_ORDERS:
        return even
    target = max(total // (2 * workers), PIECE_ORDERS)
    pieces: list[tuple[datetime, datetime]] = []

    def cut(low: datetime, high: datetime, held: int, exact: bool) -> None:
        if (exact and held <= target) or high - low < timedelta(seconds=2):
            pieces.append((low, high))
            return
        for part in slices(low, high, 2):
            cut(*part, *count(*part))

    cut(start, end, total, exact)
    return pieces


class OrdersReader:
    """The cycle's reader for orders. A window is cut into balanced pieces
    (see ``balanced``); up to ``workers`` readers, each with its own
    ``PageReader`` and client, take the next piece until none remain. Pages
    reach dlt as any reader hands them over."""

    def __init__(self, connection: Connection, workers: int, report: RunReport) -> None:
        self.connection = connection
        self.workers = workers
        self.report = report
        self.observed = Observed()

    def read(self, window: Window) -> Iterator[Page]:
        start = window.start or EPOCH
        counter = self.connection.client()

        def count(low: datetime, high: datetime) -> tuple[int, bool]:
            return count_orders(counter, search_window(window.field, low, high))

        parts = balanced(count, start, window.end, self.workers)
        pending: SimpleQueue[tuple[datetime, datetime]] = SimpleQueue()
        for part in parts:
            pending.put(part)
        self.report.workers = min(self.workers, len(parts))
        readers = [self._page_reader() for _ in range(self.report.workers)]
        # Readers hand over pages as they read them, then their evidence when
        # no piece remains; the first failure stops every reader at its next
        # page.
        handed: _Handed = SimpleQueue()
        stop = Event()

        def work(reader: PageReader) -> None:
            try:
                while True:
                    try:
                        part = pending.get_nowait()
                    except Empty:
                        break
                    for page in reader.read(window.field, *part):
                        if stop.is_set():
                            return
                        handed.put(page)
                handed.put(reader.observed)
            except Exception as error:  # noqa: BLE001  # hands any reader failure to the consumer thread to re-raise
                handed.put(error)

        with ThreadPoolExecutor(max_workers=len(readers)) as pool:
            for reader in readers:
                pool.submit(work, reader)
            try:
                yield from self._take(handed, len(readers))
            finally:
                stop.set()

    def _take(self, handed: _Handed, running: int) -> Iterator[Page]:
        while running:
            item = handed.get()
            if isinstance(item, Exception):
                raise item
            if isinstance(item, Observed):
                self.observed.absorb(item)
                running -= 1
            else:
                yield _rows(item)

    def read_ids(self, ids: Sequence[str]) -> Iterator[Page]:
        reader = self._page_reader()
        for page in reader.read_ids(ids):
            yield _rows(page)
        self.observed.absorb(reader.observed)

    def tally(self) -> Tally:
        observed = self.observed
        return Tally(
            records=len(observed.versions),
            pages=observed.pages,
            moved=observed.moved,
            outside_window=observed.outside_window,
            rejects=[
                Reject(reject.order_id, reject.updated_at, reject.reason)
                for reject in observed.open_rejects()
            ],
        )

    def _page_reader(self) -> PageReader:
        return PageReader(self.connection.client(), self.connection.shop_id)


def _rows(page: OrderPage) -> Page:
    return [(order.content, observed_at) for order, observed_at in page]


@dataclass
class RunReport(CycleReport):
    """The orders run report: the shared counts plus the readers used."""

    RECORDS_KEY: ClassVar[str] = "orders"

    workers: int = 0
    # Orders a comparing lookback listed; None for every other run.
    listed: int | None = None

    def extra_metadata(self) -> Mapping[str, MetaValue]:
        if self.listed is None:
            return {"workers": self.workers}
        return {"workers": self.workers, "listed": self.listed}


def build_pipeline(settings: Settings) -> Pipeline:
    """The orders pipeline; its state lives in the destination."""
    return pipeline(settings, "orders")


def load_orders(
    settings: Settings,
    run: OrdersRun,
    transport: Transport | None = None,
    limits: ExecutionLimits | None = None,
    sleeper: Callable[[float], None] = time.sleep,
    lookback: Lookback = "reread",
) -> RunReport:
    """Read and load one run; source failures surface as ShopifyIngestionError.
    With ``lookback`` set to ``compare``, a lookback reads in full only the
    orders raw lacks or holds at an older change time (``shopify.lookback``)."""
    if run.workers < 1:
        raise ConfigurationError("workers must be at least 1")
    connection = connect(
        settings,
        limits=limits or READER_LIMITS,
        transport=transport,
        sleeper=sleeper,
    )
    report = RunReport(run.run_id, run.kind)
    mode: ReadMode = "refresh" if run.kind == "refresh" else "bounded"
    pipeline = build_pipeline(settings)

    def evidence() -> list[DltResource]:
        return [evidence_resource(run, connection.shop_id, report)]

    def select(window: Window) -> list[str]:
        listed = listed_versions(connection.client(), window)
        report.listed = len(listed)
        return stale(listed, loaded_versions(pipeline, connection.shop_id, run.start))

    run_load_cycle(
        pipeline,
        connection,
        Run(run.run_id, run.kind, mode, run.field, run.start, run.end),
        ORDER_TABLES,
        report,
        reader=lambda: OrdersReader(connection, run.workers, report),
        evidence=evidence,
        select=select if run.kind == "lookback" and lookback == "compare" else None,
    )
    publish_coverage(pipeline, "shopify.orders", report)
    return report


def evidence_resource(run: OrdersRun, shop_id: str, report: RunReport) -> DltResource:
    """Loaded only after the orders load succeeds, so a row proves coverage."""
    row: Row = {
        "shop_id": shop_id,
        "batch_id": run.run_id,
        "kind": run.kind,
        "window_field": run.field,
        "window_start": report.window_start,
        "window_end": report.window_end,
        "status": "complete",
        "completeness": "complete",
        "observed_started_at": report.observed_started_at,
        "observed_finished_at": report.observed_finished_at,
        "completed_at": datetime.now(UTC),
        "orders_observed": report.records,
        "exceptions": report.rejects,
        "load_ids": ",".join(report.load_ids),
        "api_version": API_VERSION,
        "query_version": PAGED_QUERY_VERSION,
        "extraction_revision": EXTRACTION_REVISION,
    }
    return append_resource(BATCH_EVIDENCE_TABLE, [row], BATCH_EVIDENCE_COLUMNS)
