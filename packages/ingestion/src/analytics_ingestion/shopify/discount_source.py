"""dlt-native Shopify discount source (ADR 0024).

One pipeline and dataset, independent of orders and products, loads two
entities with the shared load cycle: code and automatic discounts with their
item lists and metafields, then the redeem codes of code discounts.

Discounts keep versions (``RejectLedger.seen``) like the product catalog: a
discount loads when its content differs from the content last read.

Redeem codes are appended: each run adds only codes newer than the newest code
stored for their discount; the listing carries a discount's newest codes, so
one with none new costs no request. Shopify does not always advance a
discount's ``updatedAt`` when an app adds codes, so a refresh also reads new codes of
active code discounts whose codes are stored; the rest are a sweep's.

Run kinds:

* ``refresh``: dlt cursor on the discount's ``updated_at`` with a two-minute
  lag; the first run starts at the seed. Codes of discounts updated since the
  cursor or since the end of the last finished code read, whichever is
  earlier, and new codes of active code discounts already stored.
* ``reextract``: an explicit ``[start, end)`` window by ``updated_at``, for
  discounts and their codes; the refresh cursor is untouched.
* ``sweep``: every discount and every code. It finds codes added to a
  discount after it ended, and deletions (``discount_model``). The first
  sweep of a large shop reads every discount once.

``load_cycle`` owns the steps around the read and the dlt resources.
"""

from __future__ import annotations

import time
from collections.abc import Callable, Mapping, Sequence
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
from analytics_ingestion.shopify.discount_codes import (
    CodeRead,
    CodeReader,
    stored_codes,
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
    parse_discount,
)
from analytics_ingestion.shopify.discount_queries import (
    DISCOUNT_PAGE_SIZE,
    DISCOUNT_QUERY_VERSION,
    DISCOUNTS,
    DISCOUNTS_BY_ID,
    ITEM_LISTS,
    ITEMS_FOLLOW,
    METAFIELDS_FOLLOW,
    SIDES,
)
from analytics_ingestion.shopify.errors import SourceError
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    required_str,
)
from analytics_ingestion.shopify.load_cycle import (
    EPOCH,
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
    LAG_SECONDS,
    pipeline,
)
from analytics_ingestion.shopify.rejects import RejectLedger
from analytics_ingestion.shopify.settings import Settings
from analytics_ingestion.shopify.windows import (
    READER_LIMITS,
    StableRootReader,
    WindowRoots,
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

    # Codes of the discounts this run read; a refresh adds new codes of
    # active discounts already stored and of discounts an earlier failed run
    # left unread.
    start = None if run.kind == "sweep" else result.discounts.window_start or run.start
    if run.kind == "refresh" and start is not None:
        start = codes_start(destination, shop_id, start)
    stored = stored_codes(destination, shop_id)
    reads = [CodeRead("", start)]
    # Only a sweep stores the codes of discounts no refresh has read.
    if run.kind == "refresh" and stored:
        reads.append(CodeRead("status:active", None, known_only=True))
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
