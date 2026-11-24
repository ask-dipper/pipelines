"""Redeem codes of code discounts, appended rather than versioned.

``CodeReader`` reads the codes of code discounts newer than those stored;
``stored_codes`` says where each discount's stored codes end.
"""

from __future__ import annotations

from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from dlt.common.destination.exceptions import DestinationUndefinedEntity
from dlt.pipeline.pipeline import Pipeline

from analytics_ingestion.shopify.client import ShopifyClient
from analytics_ingestion.shopify.discount_model import CODES_TABLE
from analytics_ingestion.shopify.discount_parse import discount_updated_at, parse_code
from analytics_ingestion.shopify.discount_queries import CODE_DISCOUNTS, CODES_AFTER
from analytics_ingestion.shopify.errors import ContractError, SourceError
from analytics_ingestion.shopify.jsonvalue import (
    JsonObject,
    as_object,
    objects,
    required_str,
)
from analytics_ingestion.shopify.load_cycle import Page, Tally, Window
from analytics_ingestion.shopify.pipeline import Row
from analytics_ingestion.shopify.windows import WindowRoots, sweep_end

_CODE_PREFIX = "gid://shopify/DiscountRedeemCode/"


@dataclass(frozen=True)
class CodeRead:
    """One read of code discounts: ``search`` terms, and the ``updated_at``
    start (None for all time). ``known_only`` reads only the codes of
    discounts with codes already stored."""

    search: str
    start: datetime | None
    known_only: bool = False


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
                    rows = self._codes(node, planned.known_only)
                    page.extend((row, observed_at) for row in rows)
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

    def _codes(self, node: JsonObject, known_only: bool) -> list[Row]:
        discount_id = required_str(node, "id")
        if discount_id in self._done or (known_only and discount_id not in self.stored):
            return []
        self._done.add(discount_id)
        newest = self.stored.get(discount_id, 0)
        discount = as_object(node.get("discount"), "discount")
        listed = as_object(discount.get("codes"), "codes")
        # The listing holds the newest codes, newest first.
        latest = self._ascending(objects(listed.get("nodes"), "codes")[::-1], 0)
        more = as_object(listed.get("pageInfo"), "pageInfo").get("hasNextPage") is True
        if more and (not latest or latest[0][0] > newest):
            found = self._after(discount_id, newest)
        else:
            found = [(n, code) for n, code in latest if n > newest]
        rows: list[Row] = []
        for _, code in found:
            try:
                rows.append(
                    parse_code(
                        self.shop_id, discount_id, discount_updated_at(node), code
                    )
                )
            except ContractError as error:
                raise ContractError(f"Redeem code {code.get('id')}: {error}") from error
        if found:
            self.stored[discount_id] = found[-1][0]
        self.records += len(rows)
        return rows

    def _after(self, discount_id: str, last: int) -> list[tuple[int, JsonObject]]:
        """Every code after ``last``, in ascending ID order; none if the
        discount is gone."""
        found: list[tuple[int, JsonObject]] = []
        more = True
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
        return found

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
