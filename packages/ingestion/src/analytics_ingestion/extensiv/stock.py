"""Reading Extensiv stock whole, in item-ID ranges of one page each.

Extensiv can't sort stock or page it past an ID, so pages by number would
shift when an item leaves or joins mid-read and could skip one that stayed.
Each range is one answer, so an item there throughout the read is never
skipped. A read whose ranges hold fewer or more rows than Extensiv counted
for the facility, as when stock changes mid-read or a row has no item ID,
is read again, up to ``ATTEMPTS`` times.
"""

from collections.abc import Callable
from dataclasses import dataclass
from typing import cast

from requests import Session

from analytics_ingestion.extensiv.tables import BASE_URL, CUSTOMER_REL, HAL, STOCK
from analytics_ingestion.extensiv.values import exact_numbers, id_or_none
from analytics_ingestion.kit.parse import json_object

ATTEMPTS = 3
Range = tuple[int | None, int | None]


def require_sole_customer(client: Session, token: str, customer: int) -> None:
    """Stock rows name no customer, so stock is asked for with a token only
    once that token is shown to see ``customer`` and no other."""
    response = client.get(
        BASE_URL + "customers",
        headers={"Accept": HAL, "Authorization": f"Bearer {token}"},
        params={"pgsiz": 2, "pgnum": 1},
    )
    if not response.ok:
        raise ValueError(f"Extensiv customers failed: HTTP {response.status_code}")
    body = json_object(cast(object, exact_numbers(response).json())) or {}
    embedded = json_object(body.get("_embedded")) or {}
    found = embedded.get(CUSTOMER_REL)
    records = cast(list[object], found) if isinstance(found, list) else []
    seen = [
        id_or_none(
            (json_object((json_object(record) or {}).get("readOnly")) or {}).get(
                "customerId"
            )
        )
        for record in records
    ]
    total = body.get("totalResults")
    if type(total) is not int or total != 1 or seen != [customer]:
        raise ValueError(
            "Extensiv stock names no customer, and this account's user does not "
            f"see customer {customer} alone; stock is not read"
        )


@dataclass(frozen=True)
class StockReader:
    """The facility's stock, asked for with ``bearer``'s token."""

    client: Session
    bearer: Callable[[], str]
    facility: int
    page_size: int

    def read(self) -> list[list[object]]:
        """Every page of one read whose ranges hold the rows Extensiv counts."""
        loaded = whole = 0
        for _ in range(ATTEMPTS):
            pages, whole = self._ranges()
            loaded = sum(map(len, pages))
            if loaded == whole:
                return pages
        raise ValueError(
            f"Extensiv stock item ranges held {loaded} of its {whole} rows "
            f"{ATTEMPTS} times; a stock row without its item ID is in none"
        )

    def _ranges(self) -> tuple[list[list[object]], int]:
        """One answer per item-ID range ``[low, high)``, lowest first, and the
        facility's count. A range holding more than a page splits at the
        middle ID of the page it sent, or around its one ID, so each part is
        narrower, until every range fits one page. More than a page of one
        item fails, as does an item outside the range asked for."""
        ranges: list[Range] = [(None, None)]
        pages: list[list[object]] = []
        whole = -1
        while ranges:
            low, high = ranges.pop()
            records, total = self._page((low, high))
            whole = total if whole < 0 else whole
            keys = [_item_id(record) for record in records]
            ids = sorted({key for key in keys if key is not None})
            if ids and not (
                (low is None or ids[0] >= low) and (high is None or ids[-1] < high)
            ):
                raise ValueError("Extensiv sent stock outside the item range asked for")
            if total <= self.page_size:
                pages.append(records)
            elif None in keys:
                # A split would drop it; a loaded page fails on it as it's shaped.
                raise ValueError("Extensiv sent a stock row without its item ID")
            elif len(ids) > 1:
                ranges += [(ids[len(ids) // 2], high), (low, ids[len(ids) // 2])]
            elif ids and (low, high) != (one := ids[0], one + 1):
                parts = [(one + 1, high), (one, one + 1), (low, one)]
                ranges += [(a, b) for a, b in parts if a is None or b is None or a < b]
            else:
                raise ValueError(f"Extensiv has more than a page of item {ids} stock")
        return pages, whole

    def _page(self, items: Range) -> tuple[list[object], int]:
        """The first page of the facility's stock with item IDs in ``items``,
        ``[low, high)``, and the total Extensiv counts there. A page short of
        that total, or of a full page, fails."""
        low, high = items
        rql = f"facilityId=={self.facility}"
        rql += "" if low is None else f";itemId=ge={low}"
        rql += "" if high is None else f";itemId=lt={high}"
        response = self.client.get(
            BASE_URL + STOCK.path,
            headers={"Accept": HAL, "Authorization": f"Bearer {self.bearer()}"},
            params={"pgsiz": self.page_size, "pgnum": 1, "rql": rql},
        )
        if not response.ok:
            raise ValueError(
                f"Extensiv {STOCK.path} failed: HTTP {response.status_code}"
            )
        body = json_object(cast(object, exact_numbers(response).json())) or {}
        total, listed = body.get("totalResults"), body.get(STOCK.selector, [])
        if type(total) is not int or not isinstance(listed, list):
            raise ValueError(f"Extensiv {STOCK.path} answered without its records")
        records = cast(list[object], listed)
        if len(records) != min(total, self.page_size):
            raise ValueError(
                f"Extensiv {STOCK.path} said a page holds "
                f"{min(total, self.page_size)} records but sent {len(records)}"
            )
        return records, total


def _item_id(record: object) -> int | None:
    """A stock record's item ID; one sent as text matches the same number."""
    item = json_object((json_object(record) or {}).get("itemIdentifier")) or {}
    return id_or_none(item.get("id"))
