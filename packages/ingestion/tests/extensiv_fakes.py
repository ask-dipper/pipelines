"""An offline Extensiv REST API behind dlt's own HTTP session.

``FakeExtensiv`` answers through the ``throttled_adapter`` fixture, so
requests still pass through dlt's paging and retries, and a request to any
other host fails the test. ``AuthServer/api/Token`` hands out ``TOKEN`` for
the fixture client, then ``TOKEN-2`` and so on, each lasting ``expires_in``
seconds. Orders and receivers keep the records whose customer and
facility the RQL names, whose ``readOnly.lastModifiedDate``, facility-local
text, falls in its ``ge``/``lt`` bounds, and whose ID is past any ``gt``
bound, sorted by ID; ``leak`` drops the
customer and facility filter, as a misbehaving API would. Every list answers
``pgsiz`` records a page with ``totalResults``. Extensiv answers a page past
the last with no rows; the fake refuses it with a 400, so a read that asks
for one fails the test. ``hidden`` leaves that many records off each page
while still counting them, as an incomplete answer would, a path in
``refused`` answers 403, and each page served runs the next of
``between_pages``, to change the records under a read. Stock filters only
by ``facilityId`` and an ``itemId`` ``ge``/``lt`` range, as Extensiv's
does; ``ignores_range`` ignores the range. A text value equal to ``EXACT`` or
``TOO_PRECISE`` is sent as that JSON number: more digits than a float keeps,
and more decimal places than a raw amount keeps. ``ignores_after`` ignores
the ``gt`` bound and ``unsorted`` the sort, as an API that does not honor
them would. ``empty_past_end`` answers a page past the end with no
records instead of refusing it.
"""

import base64
import json
from collections.abc import Callable
from datetime import UTC, date, datetime
from pathlib import Path
from typing import cast
from urllib.parse import parse_qs, urlsplit

import requests
from analytics_client_config.sources.extensiv import ExtensivConnection

from analytics_ingestion.extensiv.source import source
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import source_rows
from tests.source_environment import (
    EXTENSIV_CLIENT_ID,
    EXTENSIV_CONNECTION,
    EXTENSIV_SECRET,
    write_settings,
)

HOST = "secure-wms.com"
TOKEN = "fixture-extensiv-token"
CUSTOMER = 12
FACILITY = 3
ZONE = "America/New_York"
ORDER_REL = "http://api.3plCentral.com/rels/orders/order"
ITEM_REL = "http://api.3plCentral.com/rels/orders/item"
RECEIVER_REL = "http://api.3plCentral.com/rels/inventory/receiver"
RECEIVE_ITEM_REL = "http://api.3plCentral.com/rels/inventory/receiveritem"
CUSTOMER_REL = "http://api.3plCentral.com/rels/customers/customer"
# Every fake dated record is modified in the first ten days of January 2026,
# facility time; START and END are those days in UTC.
START = datetime(2026, 1, 1, 5, tzinfo=UTC)
EXACT = "12345678.123456789"
TOO_PRECISE = "1.1234567896"
END = datetime(2026, 1, 11, 5, tzinfo=UTC)
Record = dict[str, object]


def local(number: int, hour: int = 12) -> str:
    """A January 2026 facility time as Extensiv writes one: no offset."""
    return f"2026-01-{number:02d}T{hour:02d}:30:00.1234567"


def _scope(customer: int, facility: int) -> Record:
    return {
        "customerIdentifier": {"name": "Brand", "id": customer},
        "facilityIdentifier": {"name": "East", "id": facility},
    }


def order(
    key: int,
    modified: str,
    *,
    packages: bool = True,
    scope: tuple[int, int] = (CUSTOMER, FACILITY),
) -> Record:
    read_only: Record = {
        "orderId": key,
        **_scope(*scope),
        "status": 1,
        "isClosed": True,
        "fullyAllocated": True,
        "creationDate": local(1, 9),
        "lastModifiedDate": modified,
        "processDate": modified,
        "createdByIdentifier": {"name": "Clerk Name", "id": 4},
    }
    if packages:
        read_only["packages"] = [
            {
                "packageId": 700 + key,
                "trackingNumber": f"Parcel-{key}",
                "carrier": "FedEx",
                "shipDate": modified,
                "packageTypeId": 1,
                "packageDefIdentifier": {"name": "Box", "id": 2},
                "length": 10.0,
                "width": 8.0,
                "height": 4.0,
                "weight": 1.5,
                "createDate": modified,
                "cod": False,
                "ucc128": 555,
                "cartonId": f"C{key}",
                "description": "Leave with Ada",
                "packageContents": [{"orderItemId": 800 + key, "qty": 1.0}],
            }
        ]
    return {
        "readOnly": read_only,
        "referenceNum": f"#{1000 + key}",
        "invoiceNumber": "INV-1",
        "billing": {
            "billingCharges": [
                {
                    "chargeType": 2,
                    "subtotal": 5,
                    "details": [{"chargePerUnit": 2.5, "numUnits": 2}],
                },
                {"subtotal": 3},
            ]
        },
        "externalId": str(key),
        "notes": "Leave at the back door",
        "totalWeight": 1.5,
        "numUnits1": 2.0,
        "routingInfo": {"carrier": "UPS", "mode": "Ground", "trackingNumber": "1Z"},
        "shipTo": {
            "name": "Ada Fixture",
            "companyName": "Fixture Co",
            "address1": "1 Main St",
            "address2": "Apt 2",
            "city": "Philadelphia",
            "state": "PA",
            "zip": "19103",
            "country": "US",
            "phoneNumber": "555-0100",
            "emailAddress": "ada@example.com",
        },
        "soldTo": {"name": "Ada Fixture", "city": "Philadelphia"},
        "billTo": {"name": "Ada Fixture", "city": "Philadelphia"},
        "_embedded": {
            ITEM_REL: [
                {
                    "readOnly": {
                        "orderItemId": 800 + key,
                        "unitIdentifier": {"name": "Each", "id": 1},
                        "fullyAllocated": True,
                        "isOrderQtySecondary": key == 2,
                        "originalPrimaryQty": 2,
                        "allocations": [{"receiveItemId": 9, "qty": 2.0}],
                    },
                    "itemIdentifier": {"sku": "BLANKET-1", "id": 41},
                    "qualifier": "",
                    "qty": 2.0,
                    "notes": "Gift wrap for Ada",
                }
            ]
        },
    }


def receiver(key: int, modified: str, kind: int = 0) -> Record:
    """A receipt; ``kind`` 1 is a return."""
    return {
        "readOnly": {
            "receiverId": key,
            **_scope(CUSTOMER, FACILITY),
            "status": 1,
            "receiverType": kind,
            "creationDate": local(1, 8),
            "lastModifiedDate": modified,
        },
        "referenceNum": f"R{key}",
        "arrivalDate": local(2, 0),
        "notes": "Dock 4, call Ada",
        "_embedded": {
            RECEIVE_ITEM_REL: [
                {
                    "readOnly": {
                        "receiveItemId": 900 + key,
                        "unitIdentifier": {"name": "Each", "id": 1},
                        "fullyShippedDate": None,
                    },
                    "itemIdentifier": {"sku": "BLANKET-1", "id": 41},
                    "qualifier": "",
                    "qty": 24.0,
                    "locationInfo": {"locationId": 5, "display": "A-01"},
                    "onHold": False,
                }
            ]
        },
    }


def stock(item: int, facility: int = FACILITY) -> Record:
    return {
        "itemIdentifier": {"sku": f"SKU-{item}", "id": item},
        "qualifier": "",
        "totalReceived": 30.0,
        "allocated": 2.0,
        "available": 20.0,
        "onHold": 1.0,
        "onHand": 23.0,
        "facilityId": facility,
    }


def _modified(read_only: Record) -> datetime:
    """A record's last-modified time; one sent without it falls inside the
    tests' window, as a malformed answer would."""
    return datetime.fromisoformat(str(read_only.get("lastModifiedDate", "2026-01-05")))


def customer(key: int) -> Record:
    return {"readOnly": {"customerId": key}, "companyInfo": {"companyName": "Brand"}}


class FakeExtensiv:
    """Extensiv's lists, with every request kept."""

    def __init__(self) -> None:
        self.orders: list[Record] = [order(key, local(key)) for key in range(1, 6)]
        self.receivers: list[Record] = [
            receiver(2, local(2)),
            receiver(4, local(4), kind=1),
        ]
        self.stock: list[Record] = [stock(41), stock(42), stock(43)]
        self.customers: list[Record] = [customer(CUSTOMER)]
        self.leak = False
        self.hidden = 0
        self.refused: set[str] = set()
        self.between_pages: list[Callable[[], object]] = []
        self.refuse_login = False
        self.expires_in = 3600
        self.ignores_after = False
        self.unsorted = False
        self.empty_past_end = False
        self.ignores_range = False
        self.customer_total: object = None
        self.customer_json = ""
        self.requests: list[tuple[str, dict[str, str]]] = []
        self.headers: list[str] = []
        self.logins: list[tuple[str, Record]] = []

    def install(self, adapter: ThrottledAdapter) -> "FakeExtensiv":
        bodies: dict[int, str] = {}

        def status(request: requests.PreparedRequest) -> int:
            code, body = self.answer(request)
            for number in (EXACT, TOO_PRECISE):
                body = body.replace(f'"{number}"', number)
            bodies[id(request)] = body
            return code

        _ = adapter(HOST, lambda request: bodies.pop(id(request)), status)
        return self

    def asked(self, path: str) -> list[dict[str, str]]:
        return [params for found, params in self.requests if found == path]

    def answer(self, request: requests.PreparedRequest) -> tuple[int, str]:
        url = urlsplit(request.url or "")
        path = url.path.lstrip("/")
        if path == "AuthServer/api/Token":
            body = request.body
            login = cast(
                Record,
                json.loads(body.decode() if isinstance(body, bytes) else str(body)),
            )
            self.logins.append((str(request.headers.get("Authorization")), login))
            if self.refuse_login:
                return 401, json.dumps({"error": "invalid_client"})
            token = TOKEN if len(self.logins) == 1 else f"{TOKEN}-{len(self.logins)}"
            return 200, json.dumps(
                {"access_token": token, "expires_in": self.expires_in}
            )
        params = {key: values[0] for key, values in parse_qs(url.query).items()}
        self.requests.append((path, params))
        self.headers.append(str(request.headers.get("Authorization")))
        if path in self.refused:
            return 403, json.dumps({"Message": "Forbidden"})
        if path == "customers" and self.customer_json:
            return 200, self.customer_json
        if path == "customers":
            return 200, json.dumps(
                {
                    "totalResults": self.customer_total or len(self.customers),
                    "_embedded": {CUSTOMER_REL: self.customers},
                }
            )
        if path == "inventory/stocksummaries":
            rows = [row for row in self.stock if self._holds(row, params["rql"])]
            return self._page(params, rows, lambda found: {"summaries": found})
        rel, held, key = {
            "orders": (ORDER_REL, self.orders, "orderId"),
            "inventory/receivers": (RECEIVER_REL, self.receivers, "receiverId"),
        }[path]
        rows = [row for row in held if self._matches(row, params["rql"])]
        if path == "inventory/receivers":
            # Extensiv lists normal receipts unless asked for another type;
            # 4 is every receipt and return.
            kinds = {"0": {0}, "1": {1}, "4": {0, 1}}[params.get("receiverType", "0")]
            rows = [row for row in rows if _read_only(row)["receiverType"] in kinds]
        if not self.unsorted:
            rows.sort(key=lambda row: int(cast(str, _read_only(row)[key])))
        return self._page(
            params, rows, lambda found: {"_embedded": {rel: found}} if found else {}
        )

    def _holds(self, row: Record, rql: str) -> bool:
        """Whether stock ``row`` is in the facility and item range ``rql`` names."""
        found = cast(Record, row["itemIdentifier"])["id"]
        # A row with no item ID falls in no range, only in the facility's all.
        item = -1 if found is None else int(cast(str, found))
        bounds = {"ge": item, "lt": item + 1, "eq": item}
        for term in rql.split(";"):
            field, _, value = term.partition("==")
            if (
                field == "facilityId"
                and not self.leak
                and value != str(row["facilityId"])
            ):
                return False
            if term.startswith("itemId=") and not self.ignores_range:
                bound, _, value = term.removeprefix("itemId=").partition("=")
                bounds[bound] = int(value)
        return bounds["ge"] <= item < bounds["lt"] and (
            found is not None or bounds == {"ge": -1, "lt": 0, "eq": -1}
        )

    def _matches(self, row: Record, rql: str) -> bool:
        read_only = _read_only(row)
        modified = _modified(read_only)
        for term in rql.split(";"):
            if term.startswith("readOnly.lastModifiedDate=ge="):
                if modified < datetime.fromisoformat(term.rsplit("=", 1)[1]):
                    return False
            elif term.startswith("readOnly.lastModifiedDate=lt="):
                if modified >= datetime.fromisoformat(term.rsplit("=", 1)[1]):
                    return False
            elif "=gt=" in term:
                field, after = term.split("=gt=")
                key = int(cast(str, read_only[field.split(".")[1]]))
                if key <= int(after) and not self.ignores_after:
                    return False
            elif not self.leak:
                field, wanted = term.split("==")
                name = field.split(".")[1]
                identifier = cast(Record, read_only[name])
                if str(identifier["id"]) != wanted:
                    return False
        return True

    def _page(
        self,
        params: dict[str, str],
        rows: list[Record],
        wrap: Callable[[list[Record]], Record],
    ) -> tuple[int, str]:
        size, page = int(params["pgsiz"]), int(params["pgnum"])
        last = max(1, -(-len(rows) // size))
        if page > last and not self.empty_past_end:
            return 400, json.dumps({"Message": f"page {page} is past the end"})
        found = rows[(page - 1) * size : page * size][self.hidden :]
        body = json.dumps({"totalResults": len(rows), **wrap(found)})
        if self.between_pages:
            self.between_pages.pop(0)()
        return 200, body


def _read_only(row: Record) -> Record:
    return cast(Record, row["readOnly"])


def basic() -> str:
    return (
        "Basic "
        + base64.b64encode(f"{EXTENSIV_CLIENT_ID}:{EXTENSIV_SECRET}".encode()).decode()
    )


def environment(root: Path, name: str = EXTENSIV_CONNECTION) -> dict[str, str]:
    """Every settings file, with the fixture account as connection ``name``'s."""
    settings = write_settings(root)
    found = root / "secrets" / f"extensiv_{EXTENSIV_CONNECTION}.json"
    if name != EXTENSIV_CONNECTION:
        _ = (root / "secrets" / f"extensiv_{name}.json").write_text(found.read_text())
    return settings


def rows(
    root: Path, sql: str, name: str = EXTENSIV_CONNECTION
) -> list[tuple[object, ...]]:
    """``sql`` against connection ``name``'s local raw file, ``raw_extensiv_<name>``."""
    return source_rows(root, f"extensiv.{name}", sql)


CONNECTION = ExtensivConnection(
    str(CUSTOMER), str(FACILITY), ZONE, date(2026, 1, 1), None
)
EXTENSIV = source(EXTENSIV_CONNECTION, CONNECTION)
TABLES = (
    "orders",
    "orders__items",
    "orders__packages",
    "order_billing",
    "order_billing__charges",
    "receivers",
    "receivers__items",
    "stock",
)


def counts(root: Path) -> dict[str, object]:
    return {
        table: rows(
            root, f"select count(*) from raw_extensiv_{EXTENSIV_CONNECTION}.{table}"
        )[0][0]
        for table in TABLES
    }


def columns(root: Path, table: str) -> set[str]:
    return {
        str(name)
        for (name,) in rows(
            root,
            "select column_name from information_schema.columns "
            f"where table_name = '{table}'",
        )
    }
