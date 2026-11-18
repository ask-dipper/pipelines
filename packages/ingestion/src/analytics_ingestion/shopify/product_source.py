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
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import ClassVar, Literal

from dlt.extract.resource import DltResource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.shopify.client import (
    ExecutionLimits,
    ShopifyClient,
    Transport,
)
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.extract import next_cursor
from analytics_ingestion.shopify.graphql import Nested, follow_query
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    objects,
    required_str,
)
from analytics_ingestion.shopify.load_cycle import (
    Connection,
    CycleReport,
    EntityEvidence,
    MetaValue,
    RawTables,
    ReadMode,
    Run,
    connect,
    publish_coverage,
    run_load_cycle,
)
from analytics_ingestion.shopify.pipeline import (
    Column,
    Row,
    append_resource,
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
)
from analytics_ingestion.shopify.rejects import RejectLedger
from analytics_ingestion.shopify.settings import Settings
from analytics_ingestion.shopify.windows import (
    MAX_WINDOW_NODES,
    READER_LIMITS,
    StableRootReader,
    WindowRoots,
)

EXTRACTION_REVISION = 1
REQUIRED_SCOPES = frozenset({"read_products", "read_publications"})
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
        evidence=EntityEvidence(EVIDENCE_TABLE, entity.connection, EVIDENCE_COLUMNS),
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


class CatalogReader(StableRootReader):
    """Reads one catalog entity page by page with complete children."""

    def __init__(
        self,
        client: ShopifyClient,
        shop_id: str,
        entity: Entity,
        parse: Parse,
        window_cap: int = MAX_WINDOW_NODES,
    ) -> None:
        roots = WindowRoots(client, entity.connection, entity.page_query, window_cap)
        super().__init__(
            client, shop_id, roots, entity.page_size, entity.ids_query, parse
        )
        self.entity = entity

    def _children(self, node: JsonObject) -> JsonObject | None:
        return self._nested(node, self.entity.kind, self.entity.nested)

    def _nested(
        self, node: JsonObject, kind: str, nested: Mapping[str, Nested]
    ) -> JsonObject | None:
        node_id = required_str(node, "id")
        whole = dict(node)
        for name, connection in nested.items():
            found = self._rest(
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
                    full = self._nested(child, NESTED_KINDS[name], connection.nested)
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
        run_load_cycle(
            destination,
            connection,
            cycle,
            tables,
            report,
            reader=lambda: CatalogReader(
                connection.client(), connection.shop_id, entity, parse
            ),
            evidence=extra,
        )

    def publications() -> list[DltResource]:
        if run.kind != "sweep":
            return []
        rows, channels = read_publications(connection, run.run_id)
        result.publications = len(rows)
        return [
            append_resource(PUBLICATIONS_TABLE, rows, PUBLICATION_COLUMNS),
            append_resource(CHANNELS_TABLE, channels, CHANNEL_COLUMNS),
        ]

    load(PRODUCTS, PRODUCT_TABLES, parse_product, result.products, publications)
    load(COLLECTIONS, COLLECTION_TABLES, parse_collection, result.collections, list)
    publish_coverage(
        destination, "shopify.products", result.products, result.collections
    )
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
