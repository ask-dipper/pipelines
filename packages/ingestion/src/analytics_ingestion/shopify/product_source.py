"""dlt-native Shopify product catalog source (ADR 0024).

One pipeline and dataset, independent of orders and customers, loads two
entities with the shared load cycle: products with their variants, and
collections with their products. Each pages its Admin GraphQL connection
sorted by ``updated_at`` and follows every nested connection to its final page
before a record is kept.

The source keeps versions (``RejectLedger.seen``): a record loads when its
content differs from the content last read, so the raw tables hold the
catalog's history from the first load without a row per stock change.

Run kinds:

* ``refresh``: dlt cursor on ``updated_at`` with a two-minute lag; the first
  run starts at the seed.
* ``reextract``: an explicit ``[start, end)`` window by ``updated_at``; the
  refresh cursor is untouched.
* ``sweep``: every record, including those Shopify changes while the sweep
  runs. It reads again what does not advance ``updatedAt``, such as the
  products of a smart collection, and it loads the shop's publications. A
  record a complete sweep did not see no longer exists in Shopify
  (``product_model``).

``load_cycle`` owns the steps around the read and the dlt resources.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import ClassVar, Literal

import dlt
from dlt.extract.resource import DltResource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.shopify.client import (
    ExecutionLimits,
    ShopifyClient,
    Transport,
)
from analytics_ingestion.shopify.errors import ContractError, SourceError
from analytics_ingestion.shopify.extract import next_cursor
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_list,
    as_object,
    objects,
    required_str,
)
from analytics_ingestion.shopify.load_cycle import (
    Connection,
    CycleReport,
    MetaValue,
    Page,
    RawTables,
    ReadMode,
    Reject,
    RejectLedger,
    Run,
    Tally,
    Window,
    connect,
    run_load_cycle,
)
from analytics_ingestion.shopify.pipeline import (
    SCHEMA_CONTRACT,
    Column,
    Row,
    column_hints,
    ensure_child_tables,
    pipeline,
)
from analytics_ingestion.shopify.product_model import (
    CHANNEL_COLUMNS,
    CHANNELS_TABLE,
    COLLECTION_COLUMNS,
    COLLECTION_NESTED_TABLES,
    COLLECTION_REJECT_COLUMNS,
    COLLECTION_REJECTS_TABLE,
    COLLECTION_SEEN_COLUMNS,
    COLLECTION_SEEN_TABLE,
    COLLECTIONS_TABLE,
    EVIDENCE_COLUMNS,
    EVIDENCE_TABLE,
    PRODUCT_COLUMNS,
    PRODUCT_NESTED_TABLES,
    PRODUCT_REJECT_COLUMNS,
    PRODUCT_REJECTS_TABLE,
    PRODUCT_SEEN_COLUMNS,
    PRODUCT_SEEN_TABLE,
    PRODUCTS_TABLE,
    PUBLICATION_COLUMNS,
    PUBLICATIONS_TABLE,
)
from analytics_ingestion.shopify.product_parse import (
    parse_collection,
    parse_product,
    parse_publication,
)
from analytics_ingestion.shopify.product_queries import (
    COLLECTIONS,
    NESTED_KINDS,
    PRODUCT_QUERY_VERSION,
    PRODUCTS,
    PUBLICATIONS,
    Entity,
    Nested,
    follow_query,
)
from analytics_ingestion.shopify.queries import API_VERSION
from analytics_ingestion.shopify.settings import Settings
from analytics_ingestion.shopify.windows import (
    MAX_WINDOW_NODES,
    WindowRoots,
    follow,
    updated_at,
)

EXTRACTION_REVISION = 1
REQUIRED_SCOPES = frozenset({"read_products", "read_publications"})
READER_LIMITS = ExecutionLimits(
    max_requests=200_000, max_source_bytes=2 * 1024**3, max_active_seconds=4 * 3600
)
# Longer than any sweep can run (``READER_LIMITS``).
SWEEP_MARGIN = timedelta(days=1)
# Reads of one record before a run gives up on a record that keeps changing.
STABLE_READS = 3
ProductKind = Literal["refresh", "reextract", "sweep"]
# How each run type reads; see ``load_cycle``.
READ_MODES: dict[ProductKind, ReadMode] = {
    "refresh": "refresh",
    "reextract": "bounded",
    "sweep": "sweep",
}
Parse = Callable[[str, JsonObject], Row]


def _tables(
    rejects: str,
    records: str,
    key: str,
    columns: Sequence[Column],
    nested: Mapping[tuple[str, ...], Sequence[Column]],
    reject_columns: Sequence[Column],
    entity: Entity,
    seen: str,
    seen_columns: Sequence[Column],
) -> RawTables:
    return RawTables(
        RejectLedger(
            rejects,
            records,
            key,
            sweeps=EVIDENCE_TABLE,
            entity=entity.connection,
            seen=seen,
        ),
        columns,
        nested,
        reject_columns,
        PRODUCT_QUERY_VERSION,
        EXTRACTION_REVISION,
        seen_columns=seen_columns,
    )


PRODUCT_TABLES = _tables(
    PRODUCT_REJECTS_TABLE,
    PRODUCTS_TABLE,
    "product_id",
    PRODUCT_COLUMNS,
    PRODUCT_NESTED_TABLES,
    PRODUCT_REJECT_COLUMNS,
    PRODUCTS,
    PRODUCT_SEEN_TABLE,
    PRODUCT_SEEN_COLUMNS,
)
COLLECTION_TABLES = _tables(
    COLLECTION_REJECTS_TABLE,
    COLLECTIONS_TABLE,
    "collection_id",
    COLLECTION_COLUMNS,
    COLLECTION_NESTED_TABLES,
    COLLECTION_REJECT_COLUMNS,
    COLLECTIONS,
    COLLECTION_SEEN_TABLE,
    COLLECTION_SEEN_COLUMNS,
)


@dataclass(frozen=True)
class ProductsRun:
    """One run. Refresh resumes from the dlt cursors and uses ``start`` only as
    their first seed. A sweep reads everything updated before ``end``."""

    run_id: str
    kind: ProductKind
    start: datetime
    end: datetime


class CatalogReader:
    """Reads one catalog entity page by page with complete children. One per
    client."""

    def __init__(
        self,
        client: ShopifyClient,
        shop_id: str,
        entity: Entity,
        parse: Parse,
        window_cap: int = MAX_WINDOW_NODES,
    ) -> None:
        self.client = client
        self.shop_id = shop_id
        self.entity = entity
        self.parse = parse
        self.roots = WindowRoots(
            client, entity.connection, entity.page_query, window_cap
        )
        self.rejects: list[Reject] = []
        self.records = 0
        self.pages = 0
        self.moved = 0
        self._followed = False

    def read(self, window: Window) -> Iterator[Page]:
        """Records updated in the window (a ``start`` of None means all time).

        A sweep reads to the end of the connection, past the run's end. A
        record Shopify changes while the sweep runs moves there, so the sweep
        still sees every record that exists."""
        if window.start is None:
            now = datetime.now(UTC).replace(microsecond=0)
            window = replace(window, end=max(window.end, now) + SWEEP_MARGIN)
        size = self.entity.page_size
        for kept in self.roots.read(window):
            for offset in range(0, len(kept), size):
                yield self._complete(kept[offset : offset + size])

    def read_ids(self, ids: Sequence[str]) -> Iterator[Page]:
        """Current versions of these records; a deleted record is absent."""
        size = self.entity.page_size
        for offset in range(0, len(ids), size):
            batch = list(ids[offset : offset + size])
            data = self.client.query(
                self.entity.ids_query,
                {"ids": batch},
                path=f"{self.entity.connection}_by_id",
            )
            nodes = as_list(data.get("nodes"), "nodes")
            if len(nodes) != len(batch):
                raise SourceError("Direct read returned a different node count")
            self.pages += 1
            yield self._complete([as_object(n, "node") for n in nodes if n])

    def tally(self) -> Tally:
        return Tally(
            records=self.records,
            pages=self.pages + self.roots.pages,
            moved=self.moved,
            outside_window=self.roots.outside_window,
            rejects=self.rejects,
        )

    def _complete(self, roots: Sequence[JsonObject]) -> Page:
        observed_at = datetime.now(UTC)
        complete: Page = []
        for root in roots:
            whole = self._whole(root)
            if whole is None:
                self.moved += 1
                continue
            try:
                row = self.parse(self.shop_id, whole)
            except ContractError as error:
                self.rejects.append(
                    Reject(
                        required_str(whole, "id"),
                        updated_at(whole),
                        f"contract: {error}",
                    )
                )
                continue
            self.records += 1
            complete.append((row, observed_at))
        return complete

    def _whole(self, root: JsonObject) -> JsonObject | None:
        """One version of ``root`` with all of its children, or None if the
        record vanished or kept changing.

        Children beyond a first page come from later requests. The record is
        then read again: if it changed meanwhile, the children may belong to
        two versions, so the new version is completed instead."""
        for _ in range(STABLE_READS):
            self._followed = False
            whole = self._children(root, self.entity.kind, self.entity.nested)
            if whole is None or not self._followed:
                return whole
            data = self.client.query(
                self.entity.ids_query,
                {"ids": [required_str(root, "id")]},
                path=f"{self.entity.connection}_by_id",
            )
            [current] = as_list(data.get("nodes"), "nodes")
            if current is None:
                return None
            current = as_object(current, "node")
            if updated_at(current) == updated_at(root):
                return whole
            root = current
        return None

    def _children(
        self, node: JsonObject, kind: str, nested: Mapping[str, Nested]
    ) -> JsonObject | None:
        """``node`` with each nested connection replaced by all of its nodes,
        or None if the record vanished during the read."""
        node_id = required_str(node, "id")
        whole = dict(node)
        for name, connection in nested.items():
            first = as_object(as_object(node.get(name), name).get("pageInfo"), name)
            self._followed = self._followed or first.get("hasNextPage") is True
            found = follow(
                self.client,
                node_id,
                name,
                node,
                follow_query(kind, name, connection),
                f"{kind}:{name}",
            )
            if found is None:
                return None
            if connection.nested:
                children: list[JsonObject] = []
                for child in found:
                    full = self._children(child, NESTED_KINDS[name], connection.nested)
                    if full is None:
                        return None
                    children.append(full)
                found = children
            whole[name] = found
        return whole


class ProductCycleReport(CycleReport):
    RECORDS_KEY: ClassVar[str] = "products"


@dataclass
class RunReport:
    """The run's two cycle reports. Request costs cover the whole run."""

    products: CycleReport
    collections: CycleReport
    publications: int = 0

    def metadata(self) -> Mapping[str, MetaValue]:
        collections = self.collections
        return {
            **self.products.metadata(),
            "product_versions": self.products.versions,
            "collections": collections.records,
            "collection_versions": collections.versions,
            "collection_rejects": collections.rejects,
            "collection_rereads": collections.rereads,
            "open_collection_rejects": collections.open_rejects,
            "collections_moved": collections.moved,
            "collection_pages": collections.pages,
            "collection_extract_seconds": round(collections.extract_seconds, 3),
            "publications": self.publications,
            "load_ids": ",".join([*self.products.load_ids, *collections.load_ids]),
        }


def build_pipeline(settings: Settings) -> Pipeline:
    """The product catalog pipeline; its state lives in the destination."""
    return pipeline(settings, "products")


def load_products(
    settings: Settings,
    run: ProductsRun,
    transport: Transport | None = None,
    limits: ExecutionLimits | None = None,
    sleeper: Callable[[float], None] = time.sleep,
) -> RunReport:
    """Read and load one run; source failures surface as ShopifyIngestionError."""
    connection = connect(
        settings,
        REQUIRED_SCOPES,
        limits=limits or READER_LIMITS,
        transport=transport,
        sleeper=sleeper,
    )
    result = RunReport(
        ProductCycleReport(run.run_id, run.kind), CycleReport(run.run_id, run.kind)
    )
    destination = build_pipeline(settings)
    cycle = Run(
        run.run_id, run.kind, READ_MODES[run.kind], "updated_at", run.start, run.end
    )

    def load(
        entity: Entity,
        tables: RawTables,
        parse: Parse,
        report: CycleReport,
        extra: Callable[[], list[DltResource]],
    ) -> None:
        def evidence() -> list[DltResource]:
            ensure_child_tables(
                destination, settings, tables.rejects.records, tables.nested
            )
            row = _evidence(run, connection.shop_id, entity.connection, report)
            return [_append(EVIDENCE_TABLE, [row], EVIDENCE_COLUMNS), *extra()]

        run_load_cycle(
            destination,
            connection,
            cycle,
            tables,
            report,
            reader=lambda: CatalogReader(
                connection.client(), connection.shop_id, entity, parse
            ),
            evidence=evidence,
        )

    def publications() -> list[DltResource]:
        if run.kind != "sweep":
            return []
        rows, channels = read_publications(connection, run.run_id)
        result.publications = len(rows)
        return [
            _append(PUBLICATIONS_TABLE, rows, PUBLICATION_COLUMNS),
            _append(CHANNELS_TABLE, channels, CHANNEL_COLUMNS),
        ]

    load(PRODUCTS, PRODUCT_TABLES, parse_product, result.products, publications)
    load(COLLECTIONS, COLLECTION_TABLES, parse_collection, result.collections, list)
    return result


def read_publications(
    connection: Connection, run_id: str
) -> tuple[list[Row], list[Row]]:
    """Every publication of the shop with its sales channels."""
    client = connection.client()
    rows: list[Row] = []
    channels: list[Row] = []
    cursors: set[str] = set()
    cursor: str | None = None
    while True:
        data = client.query(PUBLICATIONS, {"after": cursor}, path="publications")
        page = as_object(data.get("publications"), "publications")
        observed_at = datetime.now(UTC)
        for node in objects(page.get("nodes"), "publications"):
            listed = as_object(node.get("channels"), "channels")
            if next_cursor(listed, set(), "channels") is not None:
                raise SourceError("A publication has more than one page of channels")
            row, found = parse_publication(
                connection.shop_id, run_id, node, observed_at
            )
            rows.append(row)
            channels.extend(found)
        cursor = next_cursor(page, cursors, "publications")
        if cursor is None:
            return rows, channels


def _append(name: str, rows: list[Row], columns: Sequence[Column]) -> DltResource:
    return dlt.resource(
        rows or [dlt.mark.materialize_table_schema()],
        name=name,
        write_disposition="append",
        columns=column_hints(columns),
        schema_contract=SCHEMA_CONTRACT,
    )


def _evidence(run: ProductsRun, shop_id: str, entity: str, report: CycleReport) -> Row:
    """Loaded only after the records load, so a row proves coverage."""
    # A sweep reads every record, so its own rejects say what it missed. A
    # window's suppressed duplicate rejects still leave unresolved records.
    rejects = report.rejects
    if run.kind != "sweep":
        rejects = max(rejects, report.open_rejects)
    return {
        "shop_id": shop_id,
        "batch_id": run.run_id,
        "entity": entity,
        "kind": run.kind,
        "window_start": report.window_start,
        "window_end": report.window_end,
        "completeness": "partial" if report.moved or rejects else "complete",
        "is_full_sweep": run.kind == "sweep",
        "observed_started_at": report.observed_started_at,
        "observed_finished_at": report.observed_finished_at,
        "completed_at": datetime.now(UTC),
        "records_observed": report.records,
        "versions_loaded": report.versions,
        "rejects": rejects,
        "pages": report.pages,
        "load_ids": ",".join(report.load_ids),
        "api_version": API_VERSION,
        "query_version": PRODUCT_QUERY_VERSION,
        "extraction_revision": EXTRACTION_REVISION,
    }
