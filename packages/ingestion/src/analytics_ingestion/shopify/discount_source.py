"""dlt-native Shopify discount source (ADR 0024).

One pipeline and dataset, independent of orders and products, loads two
entities with the shared load cycle: code and automatic discounts with their
item lists and metafields, then the redeem codes of code discounts.

Discounts keep versions (``RejectLedger.seen``) like the product catalog: a
discount loads when its content differs from the content last read.

Redeem codes are appended: each run adds only codes newer than the newest code
stored for their discount, so a discount with hundreds of thousands of codes
costs a run one read. Shopify does not always advance a discount's
``updatedAt`` when an app adds codes, so a refresh reads the codes of every
active code discount as well as those of the discounts it reads.

Run kinds:

* ``refresh``: dlt cursor on the discount's ``updated_at`` with a two-minute
  lag; the first run starts at the seed. Codes of discounts updated since the
  cursor or since the end of the last finished code read, whichever is
  earlier, and of every active code discount.
* ``reextract``: an explicit ``[start, end)`` window by ``updated_at``, for
  discounts and their codes; the refresh cursor is untouched.
* ``sweep``: every discount and every code. It finds codes added to a
  discount after it ended, and deletions (``discount_model``). The first
  sweep of a large shop reads every discount once.

``load_cycle`` owns the steps around the read and the dlt resources.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import ClassVar, Literal

from dlt.common.destination.exceptions import DestinationUndefinedEntity
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.shopify.client import (
    ExecutionLimits,
    ShopifyClient,
    Transport,
)
from analytics_ingestion.shopify.discount_model import (
    CODE_COLUMNS,
    CODE_REJECT_COLUMNS,
    CODE_REJECTS_TABLE,
    CODES_TABLE,
    DISCOUNT_COLUMNS,
    DISCOUNT_NESTED_TABLES,
    DISCOUNT_REJECT_COLUMNS,
    DISCOUNT_REJECTS_TABLE,
    DISCOUNT_SEEN_COLUMNS,
    DISCOUNT_SEEN_TABLE,
    DISCOUNTS_TABLE,
    EVIDENCE_COLUMNS,
    EVIDENCE_TABLE,
)
from analytics_ingestion.shopify.discount_parse import (
    discount_updated_at,
    parse_code,
    parse_discount,
)
from analytics_ingestion.shopify.discount_queries import (
    CODE_DISCOUNTS,
    CODES_AFTER,
    DISCOUNT_PAGE_SIZE,
    DISCOUNT_QUERY_VERSION,
    DISCOUNTS,
    DISCOUNTS_BY_ID,
    ITEM_LISTS,
    ITEMS_FOLLOW,
    METAFIELDS_FOLLOW,
    SIDES,
)
from analytics_ingestion.shopify.errors import ContractError, SourceError
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    objects,
    required_str,
)
from analytics_ingestion.shopify.load_cycle import (
    EPOCH,
    CycleReport,
    EntityEvidence,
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
from analytics_ingestion.shopify.pipeline import (
    LAG_SECONDS,
    Row,
    pipeline,
)
from analytics_ingestion.shopify.rejects import RejectLedger
from analytics_ingestion.shopify.settings import Settings
from analytics_ingestion.shopify.windows import (
    READER_LIMITS,
    StableRootReader,
    WindowRoots,
    sweep_end,
)

EXTRACTION_REVISION = 1
REQUIRED_SCOPES = frozenset({"read_discounts"})
DiscountKind = Literal["refresh", "reextract", "sweep"]
# How each run type reads discounts; see ``load_cycle``. Codes always read
# as a sweep: ``CodeReader`` chooses what to read and skips stored codes.
READ_MODES: dict[DiscountKind, ReadMode] = {
    "refresh": "refresh",
    "reextract": "bounded",
    "sweep": "sweep",
}
DISCOUNT_ENTITY = "discounts"
CODE_ENTITY = "discount_codes"
_CODE_PREFIX = "gid://shopify/DiscountRedeemCode/"

DISCOUNT_TABLES = RawTables(
    RejectLedger(
        DISCOUNT_REJECTS_TABLE,
        DISCOUNTS_TABLE,
        "discount_id",
        sweeps=EVIDENCE_TABLE,
        entity=DISCOUNT_ENTITY,
        seen=DISCOUNT_SEEN_TABLE,
    ),
    DISCOUNT_COLUMNS,
    DISCOUNT_NESTED_TABLES,
    DISCOUNT_REJECT_COLUMNS,
    DISCOUNT_QUERY_VERSION,
    EXTRACTION_REVISION,
    seen_columns=DISCOUNT_SEEN_COLUMNS,
    evidence=EntityEvidence(EVIDENCE_TABLE, DISCOUNT_ENTITY, EVIDENCE_COLUMNS),
)
CODE_TABLES = RawTables(
    RejectLedger(CODE_REJECTS_TABLE, CODES_TABLE, "code_id"),
    CODE_COLUMNS,
    {},
    CODE_REJECT_COLUMNS,
    DISCOUNT_QUERY_VERSION,
    EXTRACTION_REVISION,
    evidence=EntityEvidence(EVIDENCE_TABLE, CODE_ENTITY, EVIDENCE_COLUMNS),
)


@dataclass(frozen=True)
class DiscountsRun:
    """One run. Refresh resumes from the dlt cursor and uses ``start`` only as
    its first seed. A sweep reads everything."""

    run_id: str
    kind: DiscountKind
    start: datetime
    end: datetime


class DiscountReader(StableRootReader):
    """Reads discounts page by page with complete children."""

    def __init__(self, client: ShopifyClient, shop_id: str) -> None:
        roots = WindowRoots(
            client, "discountNodes", DISCOUNTS, stamp=discount_updated_at
        )
        super().__init__(
            client,
            shop_id,
            roots,
            DISCOUNT_PAGE_SIZE,
            DISCOUNTS_BY_ID,
            parse_discount,
        )

    def _children(self, node: JsonObject) -> JsonObject | None:
        """``node`` with its metafields and item lists replaced by all of
        their nodes, or None if the discount vanished during the read."""
        node_id = required_str(node, "id")
        metafields = self._rest(
            node_id, "metafields", node, METAFIELDS_FOLLOW, "discount:metafields"
        )
        if metafields is None:
            return None
        discount = dict(as_object(node.get("discount"), "discount"))
        for side in SIDES:
            if discount.get(side) is None:
                continue
            reduction = dict(as_object(discount[side], side))
            items = dict(as_object(reduction.get("items"), "items"))
            for name in ITEM_LISTS:
                if name not in items:
                    continue
                found = self._rest(
                    node_id,
                    name,
                    items,
                    ITEMS_FOLLOW[(side, name)],
                    f"discount:{side}:items:{name}",
                    ("discount", side, "items"),
                )
                if found is None:
                    return None
                items[name] = found
            reduction["items"] = items
            discount[side] = reduction
        return {**node, "metafields": metafields, "discount": discount}


@dataclass(frozen=True)
class CodeRead:
    """One read of code discounts: ``search`` terms, and the ``updated_at``
    start (None for all time)."""

    search: str
    start: datetime | None


class CodeReader:
    """Reads the codes of code discounts newer than those stored.

    A discount's codes come in ascending ID order, so ``stored`` (discount ID
    to the number of its newest stored code) says where its new codes start.
    A discount read twice in one run is read once."""

    def __init__(
        self,
        client: ShopifyClient,
        shop_id: str,
        reads: Sequence[CodeRead],
        stored: dict[str, int],
    ) -> None:
        self.client = client
        self.shop_id = shop_id
        self.reads = reads
        self.stored = stored
        self.roots: list[WindowRoots] = []
        self.records = 0
        self.pages = 0
        self.moved = 0
        self._done: set[str] = set()

    def read(self, window: Window) -> Iterator[Page]:
        for planned in self.reads:
            roots = WindowRoots(
                self.client,
                "codeDiscountNodes",
                CODE_DISCOUNTS,
                stamp=discount_updated_at,
                search=planned.search,
            )
            self.roots.append(roots)
            end = window.end if planned.start else sweep_end(window.end)
            for kept in roots.read(Window(window.field, planned.start, end)):
                observed_at = datetime.now(UTC)
                page: list[tuple[Row, datetime]] = []
                for node in kept:
                    page.extend((row, observed_at) for row in self._codes(node))
                yield page

    def read_ids(self, ids: Sequence[str]) -> Iterator[Page]:
        """Never called: a code that breaks the contract fails the run, so
        no code reject is ever open."""
        raise SourceError(f"Codes cannot be read again by ID: {len(ids)} asked")

    def tally(self) -> Tally:
        return Tally(
            records=self.records,
            pages=self.pages + sum(r.pages for r in self.roots),
            moved=self.moved,
            outside_window=sum(r.outside_window for r in self.roots),
            rejects=[],
        )

    def _codes(self, node: JsonObject) -> list[Row]:
        discount_id = required_str(node, "id")
        if discount_id in self._done:
            return []
        self._done.add(discount_id)
        updated = discount_updated_at(node)
        newest = self.stored.get(discount_id, 0)
        listed = as_object(
            as_object(node.get("discount"), "discount").get("codes"), "codes"
        )
        found = self._ascending(objects(listed.get("nodes"), "codes"), 0)
        more = as_object(listed.get("pageInfo"), "pageInfo").get("hasNextPage") is True
        last = max([newest, *(number for number, _ in found)])
        while more:
            data = self.client.query(
                CODES_AFTER,
                {"id": discount_id, "search": f"id:>{last}"},
                path="discount_codes",
            )
            self.pages += 1
            if data.get("node") is None:
                self.moved += 1
                return []
            discount = as_object(
                as_object(data["node"], "node").get("discount"), "discount"
            )
            page = as_object(discount.get("codes"), "codes")
            batch = self._ascending(objects(page.get("nodes"), "codes"), last)
            found += batch
            more = (
                as_object(page.get("pageInfo"), "pageInfo").get("hasNextPage") is True
            )
            if batch:
                last = batch[-1][0]
            elif more:
                raise SourceError("A page of codes was empty but not the last")
        rows: list[Row] = []
        for number, code in found:
            if number <= newest:
                continue
            try:
                rows.append(parse_code(self.shop_id, discount_id, updated, code))
            except ContractError as error:
                raise ContractError(f"Redeem code {code.get('id')}: {error}") from error
        if found:
            self.stored[discount_id] = max(newest, found[-1][0])
        self.records += len(rows)
        return rows

    @staticmethod
    def _ascending(codes: list[JsonObject], after: int) -> list[tuple[int, JsonObject]]:
        """Each code with its ID number. Reading after an ID relies on
        ascending order, so any other order fails the run."""
        numbered: list[tuple[int, JsonObject]] = []
        for code in codes:
            identity = required_str(code, "id")
            if not identity.startswith(_CODE_PREFIX):
                raise ContractError(f"Expected DiscountRedeemCode ID: {identity}")
            number = int(identity.removeprefix(_CODE_PREFIX))
            if number <= after:
                raise SourceError("Codes did not come in ascending ID order")
            numbered.append((number, code))
            after = number
        return numbered


def stored_codes(destination: Pipeline, shop_id: str) -> dict[str, int]:
    """Discount ID to the ID number of its newest stored code; empty before
    the first codes load."""
    start = len(_CODE_PREFIX) + 1
    with destination.sql_client() as client:
        codes = client.make_qualified_table_name(CODES_TABLE)
        try:
            rows: Sequence[Sequence[object]] | None = client.execute_sql(
                f"select discount_id, max(cast(substr(code_id, {start}) as bigint)) "
                f"from {codes} where shop_id = %s group by discount_id",
                shop_id,
            )
        except DestinationUndefinedEntity:
            return {}
    result: dict[str, int] = {}
    for discount_id, newest in rows or []:
        if not isinstance(newest, int):
            raise SourceError("Stored codes returned a non-integer ID")
        result[str(discount_id)] = newest
    return result


def codes_start(destination: Pipeline, shop_id: str, start: datetime) -> datetime:
    """Where a refresh's code read starts: ``start``, or earlier if the last
    finished code read ended before it, less the refresh lag.

    Each entity commits on its own, so a run that fails or stops after its
    discounts load leaves the discount cursor past discounts whose codes were
    not read. The codes' own evidence says how far codes are covered."""
    with destination.sql_client() as client:
        evidence = client.make_qualified_table_name(EVIDENCE_TABLE)
        try:
            rows: Sequence[Sequence[object]] | None = client.execute_sql(
                f"select max(window_end) from {evidence} where shop_id = %s "
                "and entity = %s and kind in ('refresh', 'sweep')",
                shop_id,
                CODE_ENTITY,
            )
        except DestinationUndefinedEntity:
            return start
    [(covered,)] = rows or [(None,)]
    if covered is None:
        return start
    if not isinstance(covered, datetime):
        raise SourceError("Discount code evidence returned a non-timestamp end")
    covered = covered.replace(tzinfo=covered.tzinfo or UTC)
    return min(start, covered - timedelta(seconds=LAG_SECONDS))


class DiscountCycleReport(CycleReport):
    RECORDS_KEY: ClassVar[str] = "discounts"


@dataclass
class RunReport:
    """The run's two cycle reports. Request costs cover the whole run."""

    discounts: CycleReport
    codes: CycleReport

    def metadata(self) -> Mapping[str, MetaValue]:
        discounts, codes = self.discounts, self.codes
        return {
            **discounts.metadata(),
            "discount_versions": discounts.versions,
            "codes": codes.records,
            "codes_moved": codes.moved,
            "code_pages": codes.pages,
            "code_extract_seconds": round(codes.extract_seconds, 3),
            "load_ids": ",".join([*discounts.load_ids, *codes.load_ids]),
        }


def build_pipeline(settings: Settings) -> Pipeline:
    """The discount pipeline; its state lives in the destination."""
    return pipeline(settings, "discounts")


def load_discounts(
    settings: Settings,
    run: DiscountsRun,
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
    shop_id = connection.shop_id
    result = RunReport(
        DiscountCycleReport(run.run_id, run.kind), CycleReport(run.run_id, run.kind)
    )
    destination = build_pipeline(settings)

    run_load_cycle(
        destination,
        connection,
        Run(
            run.run_id, run.kind, READ_MODES[run.kind], "updated_at", run.start, run.end
        ),
        DISCOUNT_TABLES,
        result.discounts,
        reader=lambda: DiscountReader(connection.client(), shop_id),
    )

    # Codes of the discounts this run read; a refresh adds those of every
    # active discount and of discounts an earlier failed run left unread.
    start = None if run.kind == "sweep" else result.discounts.window_start or run.start
    if run.kind == "refresh" and start is not None:
        start = codes_start(destination, shop_id, start)
    reads = [CodeRead("", start)]
    if run.kind == "refresh":
        reads.append(CodeRead("status:active", None))
    stored = stored_codes(destination, shop_id)
    run_load_cycle(
        destination,
        connection,
        Run(run.run_id, run.kind, "sweep", "updated_at", run.start, run.end),
        CODE_TABLES,
        result.codes,
        reader=lambda: CodeReader(connection.client(), shop_id, reads, stored),
        evidence_start=start or EPOCH,
    )
    result.codes.window_start = start or EPOCH
    publish_coverage(destination, "shopify.discounts", result.discounts, result.codes)
    return result
