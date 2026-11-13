"""dlt-native Shopify inventory source.

Every run sweeps locations, inventory items, inventory levels, transfers and
shipments through the shared Shopify load cycle (``load_cycle``), one cycle
per entity. A record loads as a version only when its content changed since
the last read, keyed by the second the run read it (``inventory_model``).
Levels are read location by location. Children beyond a first page are read
by parent ID; nothing checks that a parent stayed unchanged meanwhile, since
these records carry no reliable change time.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, datetime

import dlt
from dlt.extract.resource import DltResource
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.shopify.client import (
    ExecutionLimits,
    ShopifyClient,
    Transport,
)
from analytics_ingestion.shopify.errors import ContractError
from analytics_ingestion.shopify.extract import next_cursor
from analytics_ingestion.shopify.inventory_model import (
    EVIDENCE_COLUMNS,
    EVIDENCE_TABLE,
    ITEM_COLUMNS,
    ITEM_NESTED_TABLES,
    ITEMS_TABLE,
    LEVEL_COLUMNS,
    LEVELS_TABLE,
    LOCATION_COLUMNS,
    LOCATIONS_TABLE,
    RECORDS,
    SHIPMENT_COLUMNS,
    SHIPMENT_NESTED_TABLES,
    SHIPMENTS_TABLE,
    TRANSFER_COLUMNS,
    TRANSFER_NESTED_TABLES,
    TRANSFERS_TABLE,
    rejects_table,
    seen_table,
)
from analytics_ingestion.shopify.inventory_parse import (
    parse_item,
    parse_level,
    parse_location,
    parse_shipment,
    parse_transfer,
)
from analytics_ingestion.shopify.inventory_queries import (
    INVENTORY_QUERY_VERSION,
    ITEMS,
    LEVELS,
    LOCATION_IDS,
    LOCATIONS,
    SHIPMENTS,
    TRANSFERS,
    Listing,
)
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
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
from analytics_ingestion.shopify.product_queries import follow_query
from analytics_ingestion.shopify.queries import API_VERSION
from analytics_ingestion.shopify.settings import Settings
from analytics_ingestion.shopify.windows import follow

EXTRACTION_REVISION = 1
REQUIRED_SCOPES = frozenset(
    {
        "read_inventory",
        "read_inventory_shipments",
        "read_inventory_transfers",
        "read_locations",
        "read_products",
    }
)
READER_LIMITS = ExecutionLimits(
    max_requests=50_000, max_source_bytes=1024**3, max_active_seconds=3600
)
Parse = Callable[[str, JsonObject, datetime], Row]


@dataclass(frozen=True)
class Entity:
    """One swept entity: how to read it, parse it and where it lands."""

    listing: Listing
    # The record's name in its observation and reject table names.
    record: str
    table: str
    columns: Sequence[Column]
    nested: Mapping[tuple[str, ...], Sequence[Column]]
    parse: Parse

    @property
    def tables(self) -> RawTables:
        key, seen_columns, reject_columns = RECORDS[self.record]
        return RawTables(
            RejectLedger(
                rejects_table(self.record),
                self.table,
                key.name,
                sweeps=EVIDENCE_TABLE,
                entity=self.listing.connection,
                seen=seen_table(self.record),
            ),
            self.columns,
            self.nested,
            reject_columns,
            INVENTORY_QUERY_VERSION,
            EXTRACTION_REVISION,
            seen_columns=seen_columns,
        )


ENTITIES = (
    Entity(
        LOCATIONS, "location", LOCATIONS_TABLE, LOCATION_COLUMNS, {}, parse_location
    ),
    Entity(
        ITEMS,
        "inventory_item",
        ITEMS_TABLE,
        ITEM_COLUMNS,
        ITEM_NESTED_TABLES,
        parse_item,
    ),
    Entity(LEVELS, "inventory_level", LEVELS_TABLE, LEVEL_COLUMNS, {}, parse_level),
    Entity(
        TRANSFERS,
        "inventory_transfer",
        TRANSFERS_TABLE,
        TRANSFER_COLUMNS,
        TRANSFER_NESTED_TABLES,
        parse_transfer,
    ),
    Entity(
        SHIPMENTS,
        "inventory_shipment",
        SHIPMENTS_TABLE,
        SHIPMENT_COLUMNS,
        SHIPMENT_NESTED_TABLES,
        parse_shipment,
    ),
)


@dataclass(frozen=True)
class InventoryRun:
    """One sweep; ``end`` is the instant it was scheduled for."""

    run_id: str
    end: datetime


class InventoryReader:
    """Reads every record of one entity with complete children."""

    def __init__(self, client: ShopifyClient, shop_id: str, entity: Entity) -> None:
        self.client = client
        self.shop_id = shop_id
        self.entity = entity
        self.rejects: list[Reject] = []
        self.records = 0
        self.pages = 0
        self.moved = 0

    def read(self, window: Window) -> Iterator[Page]:
        """Every record; a sweep has no window."""
        del window
        listing = self.entity.listing
        scopes: Sequence[str | None] = [None]
        if listing.scope is not None:
            scopes = [
                required_str(node, "id")
                for page in self._pages(LOCATION_IDS, "locations")
                for node in page
            ]
        for scope in scopes:
            for nodes in self._pages(listing.page_query, listing.connection, scope):
                yield self._complete(nodes)

    def read_ids(self, ids: Sequence[str]) -> Iterator[Page]:
        """Never called: every run is a sweep, which re-reads open rejects."""
        raise NotImplementedError

    def tally(self) -> Tally:
        return Tally(self.records, self.pages, self.moved, 0, self.rejects)

    def _pages(
        self, document: str, name: str, scope: str | None = None
    ) -> Iterator[list[JsonObject]]:
        """Pages of the ``name`` connection, under node ``scope`` if given. A
        scope node that vanished counts as moved."""
        cursors: set[str] = set()
        cursor: str | None = None
        while True:
            variables: dict[str, object] = {"after": cursor}
            if scope is not None:
                variables["id"] = scope
            data = self.client.query(document, variables, path=f"{name}_page")
            if scope is not None:
                if data.get("node") is None:
                    self.moved += 1
                    return
                data = as_object(data.get("node"), name)
            page = as_object(data.get(name), name)
            self.pages += 1
            yield objects(page.get("nodes"), name)
            cursor = next_cursor(page, cursors, name)
            if cursor is None:
                return

    def _complete(self, nodes: Sequence[JsonObject]) -> Page:
        observed_at = datetime.now(UTC)
        listing = self.entity.listing
        complete: Page = []
        for node in nodes:
            node_id = required_str(node, "id")
            whole = dict(node)
            for name, connection in listing.nested.items():
                found = follow(
                    self.client,
                    node_id,
                    name,
                    node,
                    follow_query(listing.kind, name, connection),
                    f"{listing.kind}:{name}",
                )
                if found is None:
                    break
                whole[name] = found
            else:
                try:
                    row = self.entity.parse(self.shop_id, whole, observed_at)
                except ContractError as error:
                    self.rejects.append(
                        Reject(node_id, observed_at, f"contract: {error}")
                    )
                    continue
                self.records += 1
                complete.append((row, observed_at))
                continue
            self.moved += 1
        return complete


@dataclass
class RunReport:
    """One cycle report per entity, by connection name. Request costs cover
    the whole run."""

    entities: dict[str, CycleReport] = field(default_factory=dict[str, CycleReport])

    def metadata(self) -> Mapping[str, MetaValue]:
        reports = list(self.entities.values())
        first = reports[0]
        metadata: dict[str, MetaValue] = {
            key: value
            for key, value in first.metadata().items()
            if key in ("kind", "requests", "throttled", "requested_cost", "actual_cost")
        }
        metadata["min_available"] = first.metadata()["min_available"]
        for name, report in self.entities.items():
            metadata[f"{name}_records"] = report.records
            metadata[f"{name}_versions"] = report.versions
            metadata[f"{name}_rejects"] = report.rejects
            metadata[f"{name}_open_rejects"] = report.open_rejects
            metadata[f"{name}_moved"] = report.moved
            metadata[f"{name}_pages"] = report.pages
            metadata[f"{name}_extract_seconds"] = round(report.extract_seconds, 3)
        metadata["load_ids"] = ",".join(i for r in reports for i in r.load_ids)
        return metadata


def build_pipeline(settings: Settings) -> Pipeline:
    """The inventory pipeline; its state lives in the destination."""
    return pipeline(settings, "inventory")


def load_inventory(
    settings: Settings,
    run: InventoryRun,
    transport: Transport | None = None,
    limits: ExecutionLimits | None = None,
    sleeper: Callable[[float], None] = time.sleep,
) -> RunReport:
    """Sweep and load every entity; source failures surface as
    ShopifyIngestionError."""
    connection = connect(
        settings,
        REQUIRED_SCOPES,
        limits=limits or READER_LIMITS,
        transport=transport,
        sleeper=sleeper,
    )
    result = RunReport()
    destination = build_pipeline(settings)
    cycle = Run(run.run_id, "sweep", "sweep", "updated_at", run.end, run.end)
    for entity in ENTITIES:
        report = CycleReport(run.run_id, "sweep")
        result.entities[entity.listing.connection] = report
        _load(destination, settings, connection, cycle, entity, report)
    return result


def _load(
    destination: Pipeline,
    settings: Settings,
    connection: Connection,
    cycle: Run,
    entity: Entity,
    report: CycleReport,
) -> None:
    tables = entity.tables

    def evidence() -> list[DltResource]:
        ensure_child_tables(destination, settings, entity.table, entity.nested)
        row = _evidence(cycle, connection.shop_id, entity.listing.connection, report)
        return [
            dlt.resource(
                [row],
                name=EVIDENCE_TABLE,
                write_disposition="append",
                columns=column_hints(EVIDENCE_COLUMNS),
                schema_contract=SCHEMA_CONTRACT,
            )
        ]

    run_load_cycle(
        destination,
        connection,
        cycle,
        tables,
        report,
        reader=lambda: InventoryReader(connection.client(), connection.shop_id, entity),
        evidence=evidence,
    )


def _evidence(run: Run, shop_id: str, entity: str, report: CycleReport) -> Row:
    """Loaded only after the records load, so a row proves coverage."""
    return {
        "shop_id": shop_id,
        "batch_id": run.run_id,
        "entity": entity,
        "kind": run.kind,
        "window_start": report.window_start,
        "window_end": report.window_end,
        "completeness": "partial" if report.moved or report.rejects else "complete",
        "is_full_sweep": True,
        "observed_started_at": report.observed_started_at,
        "observed_finished_at": report.observed_finished_at,
        "completed_at": datetime.now(UTC),
        "records_observed": report.records,
        "versions_loaded": report.versions,
        "rejects": report.rejects,
        "pages": report.pages,
        "load_ids": ",".join(report.load_ids),
        "api_version": API_VERSION,
        "query_version": INVENTORY_QUERY_VERSION,
        "extraction_revision": EXTRACTION_REVISION,
    }
