"""An offline VeraCore Public.Api behind dlt's own HTTP session.

``FakeVeraCore`` answers through the ``throttled_adapter`` fixture, so requests
still pass through dlt's paging and retries, and a request to any other host
fails the test. ``api/Login`` hands out ``TOKEN``. A dated list keeps the rows
whose time falls in ``[startDate, endDate)``, read as UTC, as VeraCore does.
Packages answer ``PAGE`` rows a page, whatever page size was asked for, and
an empty page past the end; like VeraCore, a paged request takes its window
only as ``request.startDate`` and ``request.endDate``, and answers 400
otherwise. Packages carry no ``ShippingUnitId``, as VeraCore's do not.
An unpaged list refuses a window holding more rows than ``most`` allows for
it with a 400, as VeraCore refuses one holding 5,000 or more orders.
``api/Orders`` answers the orders of the status asked for, and, between
bounds, those assigned to a stream in them (``assigned``), a time its rows
do not carry. Reports are ``tests.veracore_report_fakes``'s.
"""

import json
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import cast
from urllib.parse import parse_qs, urlsplit

import requests

from analytics_ingestion.kit.parse import json_object
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import source_rows
from tests.source_environment import (
    VERACORE_CONNECTION,
    VERACORE_HOST,
    write_settings,
)
from tests.veracore_report_fakes import ReportDesk

# Every fake dated row is in the first ten days of January 2026.
START = datetime(2026, 1, 1, tzinfo=UTC)
END = datetime(2026, 1, 11, tzinfo=UTC)
PAGE = 2
TOKEN = "fixture-bearer-token"
PREFIX = "/VeraCore/Public.Api/"
Record = dict[str, object]


def day(number: int, offset: bool = True) -> str:
    """A January 2026 day as VeraCore writes a time, with or without its Z."""
    return f"2026-01-{number:02d}T12:00:00.5{'Z' if offset else ''}"


def order(key: int, status: str = "Unfulfilled") -> Record:
    return {
        "OrderID": str(key),
        "PurchaseOrder": None,
        "ReferenceNumber": f"#{1000 + key}",
        "OrderComments": None,
        "CurrentOrderStatus": status,
        "OrderDates": {"UTCOrderDate": day(1), "UTCCompleteDate": None},
        "OrderClassification": {"OrderProcessingStream": "Default", "RushOrder": 0},
    }


def warehouse_order(key: int, created: str) -> Record:
    header = order(key)
    header["ShippingOrderItems"] = [
        {
            "QuantityToShip": 1,
            "Id": "BLANKET-1",
            "Title": "Blanket",
            "OrderLineNumber": 1,
            "OrderQuantity": 1,
            "AddedViaStream": False,
        }
    ]
    return {
        "WarehouseOrderId": 500 + key,
        "Facility": {"Id": "WHEAST", "Name": "Pennsylvania"},
        "DropShip": {"Indicator": 0, "SupplierName": None},
        "PickSlipId": str(900 + key),
        "WarehouseOrderUTCCreatedDate": created,
        "Order": header,
    }


def package(key: int, shipped: str, voided: bool = False) -> Record:
    return {
        "StoreId": None,
        "ShippingUnitId": None,
        "PickSlipId": str(900 + key),
        "Order": order(key, "Fulfilled"),
        "Shipping": {
            "UTCRecordedAsShipped": shipped,
            "FreightCarrier": "UPS",
            "FreightCode": "U11",
            "TrackingNumber": f"1Z{key:06d}",
            "ShipTo": {"FullName": "Ada Fixture", "Country": "US"},
            "Freight": {"ActualFreight": 7.25, "PublishedFreight": 7.95},
        },
        "Packing": {
            "PackageType": "Large Box",
            "PackageWeight": 1.5,
            "Items": [
                {
                    "Id": "BLANKET-1",
                    "Title": "Blanket",
                    "OrderLineNumber": 1,
                    "OrderQuantity": 1,
                    "ShippingUnitQuantity": 1,
                }
            ],
        },
        "VoidIndicator": 1 if voided else 0,
        "UTCVoidDate": shipped if voided else None,
    }


def canceled(key: int, at: str) -> Record:
    header = order(key, "Canceled")
    header["OrderDates"] = {"UTCOrderDate": day(1), "UTCCompleteDate": at}
    header["CanceledItems"] = [
        {
            "ShippedQuantity": 0,
            "CanceledQuantity": 1,
            "Id": "BLANKET-1",
            "OrderLineNumber": 1,
            "OrderQuantity": 1,
        }
    ]
    return header


def oms_order(key: int, status: str = "Complete", kit: bool = False) -> Record:
    """An ``api/Orders`` row: one shipment of one shipping unit of one offer,
    which lists two products when it is a kit and none otherwise."""
    listed = [
        {"ID": "BLANKET-1", "Description": "Blanket", "QuantityOrdered": 1},
        {"ID": "PILLOW-3", "Description": "Pillow", "QuantityOrdered": 2},
    ]
    return {
        "ID": str(key),
        "PurchaseOrder": None,
        "ReferenceNumber": f"#{1000 + key}",
        "Comments": "Leave at the door",
        "CurrentOrderStatus": status,
        "OrderDates": {"UTCOrderDate": day(1), "ServerDateCaptured": None},
        "OrderClassification": {
            "Store": "Online",
            "OrderProcessingStream": None if status == "Unprocessed" else "Default",
            "CampaignID": "BFCM",
            "RushOrder": False,
        },
        "OrderedBy": {"Name": "Ada Fixture", "Email": "ada@example.com"},
        "Shipments": [
            {
                "ShipTo": {"Name": "Ada Fixture", "City": "Austin", "Country": "US"},
                "ShippingUnits": [
                    {
                        "RequestedFreightCarrier": "UPS",
                        "RequestedFreightCode": "U11",
                        "Items": [
                            {
                                "LineNumber": 1,
                                "ID": "BUNDLE-9" if kit else "BLANKET-1",
                                "Title": "Bundle" if kit else "Blanket",
                                "QuantityOrdered": 1,
                                "Pricing": {"Price": 99.5, "PriceType": "Each"},
                                "Products": listed if kit else [],
                            }
                        ],
                    }
                ],
            }
        ],
    }


def offer(key: str) -> Record:
    return {
        "Id": key,
        "Title": f"Offer {key}",
        "OfferCreatedServerDateTime": "2016-06-20T14:09:55.67",
        "UnitOfMeasure": "Each",
        "BillOfMaterialsType": "Product List",
        "CategoryPaths": [{"Branch": 1, "Categories": [{"Description": "BEDDING"}]}],
        "Status": {"StartDate": None, "EndDate": None, "Inactive": {"Indicator": 0}},
    }


def stock(key: str) -> Record:
    return {
        "Id": key,
        "Title": f"Offer {key}",
        "UnitOfMeasure": "Each",
        "WarehouseBalances": [
            {
                "WarehouseSystemId": "WHEAST",
                "WarehouseName": "Pennsylvania",
                "Available": 21,
                "AvailableWithReserved": 27,
            },
            {
                "WarehouseSystemId": "WHWEST",
                "WarehouseName": "Texas",
                "Available": 0,
                "AvailableWithReserved": 3,
            },
        ],
    }


# Each list: its response key, the time a dated one filters on, and the
# names of its window's bounds.
DATES = ("startDate", "endDate")
LISTS = {
    "api/GetWarehouseOrders": (
        "WarehouseOrders",
        "WarehouseOrderUTCCreatedDate",
        DATES,
    ),
    "api/GetPackages": (
        "ShippingUnits",
        "Shipping.UTCRecordedAsShipped",
        ("request.startDate", "request.endDate"),
    ),
    "api/GetCanceledOrders": ("CanceledOrders", "OrderDates.UTCCompleteDate", DATES),
    "api/Orders": (
        "Orders",
        None,
        ("request.streamAssignedUTCStartDate", "request.streamAssignedUTCEndDate"),
    ),
    "api/Offers": ("Offers", None, DATES),
    "api/GetInventoryDetails": ("Inventory", None, DATES),
}
TOO_MANY = (
    "There are 5000+ orders in this date range, please define a shorter "
    "date range and try again"
)
MISSING_START = (
    "You must provide one of these: StartDate, PickSlipsIds, ShippingUnitsIds "
    "or OrdersIds"
)


class FakeVeraCore:
    """VeraCore's lists, with every request kept."""

    def __init__(self) -> None:
        self.held: dict[str, list[Record]] = {
            "api/GetWarehouseOrders": [
                warehouse_order(key, day(key, offset=key % 2 == 0))
                for key in range(1, 4)
            ],
            # The last two are identical boxes of one shipment.
            "api/GetPackages": [package(key, day(key)) for key in (1, 2, 3, 4, 5, 5)],
            "api/GetCanceledOrders": [canceled(3, day(4))],
            # Order 9 is unprocessed: no stream, so no window lists it.
            "api/Orders": [
                oms_order(1),
                oms_order(2, kit=True),
                oms_order(9, "Unprocessed"),
            ],
            "api/Offers": [offer("BLANKET-1"), offer("THROW-2")],
            "api/GetInventoryDetails": [stock("BLANKET-1"), stock("THROW-2")],
        }
        # When each order was assigned to a stream, by order ID.
        self.assigned: dict[str, str] = {"1": day(1), "2": day(2)}
        self.reports = ReportDesk()
        self.requests: list[tuple[str, dict[str, str]]] = []
        self.headers: list[str] = []
        self.logins: list[Record] = []
        # The system IDs whose sign-in VeraCore refuses.
        self.refused: set[str] = set()
        # Scripted errors in request order; None gives the normal answer.
        self.errors: dict[str, list[str | tuple[int, str] | None]] = {}
        # The most rows a window of an unpaged list may hold.
        self.most: dict[str, int] = {}

    def install(self, adapter: ThrottledAdapter) -> "FakeVeraCore":
        bodies: dict[int, str] = {}

        def status(request: requests.PreparedRequest) -> int:
            code, bodies[id(request)] = self.answer(request)
            return code

        _ = adapter(VERACORE_HOST, lambda request: bodies.pop(id(request)), status)
        return self

    def asked(self, path: str) -> list[dict[str, str]]:
        return [params for found, params in self.requests if found == path]

    def answer(self, request: requests.PreparedRequest) -> tuple[int, str]:
        url = urlsplit(request.url or "")
        assert url.path.startswith(PREFIX)
        path = url.path.removeprefix(PREFIX)
        if path == "api/Login":
            return self._login(request)
        params = {key: values[0] for key, values in parse_qs(url.query).items()}
        self.headers.append(str(request.headers.get("Authorization")))
        if path.startswith("api/reports"):
            return self.reports.answer(path, request.body)
        self.requests.append((path, params))
        if failure := self._failure(path):
            return failure
        selector, field, (start, end) = LISTS[path]
        rows = self.held[path]
        if path == "api/Orders":
            rows = self._orders(params)
            if len(rows) > self.most.get(path, len(rows)):
                return 400, json.dumps({"Error": TOO_MANY})
        if field is not None:
            if start not in params:
                return 400, json.dumps({"Message": MISSING_START})
            low = _utc(params[start])
            high = _utc(params[end])
            rows = [row for row in rows if low <= _time(row, field) < high]
            if len(rows) > self.most.get(path, len(rows)):
                return 400, json.dumps({"Error": TOO_MANY})
        if path == "api/GetPackages":
            index = int(params["request.page"])
            rows = rows[(index - 1) * PAGE : index * PAGE]
        return 200, json.dumps({selector: rows, "Error": None})

    def _failure(self, path: str) -> tuple[int, str] | None:
        scripted = self.errors.get(path)
        if not scripted:
            return None
        failure = scripted.pop(0)
        if isinstance(failure, str):
            return 200, json.dumps({"Error": failure})
        return failure

    def _login(self, request: requests.PreparedRequest) -> tuple[int, str]:
        body = request.body
        login = cast(
            Record,
            json.loads(body.decode() if isinstance(body, bytes) else str(body)),
        )
        self.logins.append(login)
        if login.get("systemId") in self.refused:
            return 200, json.dumps({"Token": None, "Error": "Invalid login"})
        return 200, json.dumps({"Token": TOKEN, "Error": None})

    def _orders(self, params: dict[str, str]) -> list[Record]:
        status = params["request.status"]
        rows = [
            row
            for row in self.held["api/Orders"]
            if status in ("All", row["CurrentOrderStatus"])
        ]
        if "request.streamAssignedUTCStartDate" not in params:
            return rows
        low = _utc(params["request.streamAssignedUTCStartDate"])
        high = _utc(params["request.streamAssignedUTCEndDate"])
        return [
            row
            for row in rows
            if str(row["ID"]) in self.assigned
            and low <= _time(self.assigned, str(row["ID"])) < high
        ]


def _utc(text: str) -> datetime:
    return datetime.fromisoformat(text).replace(tzinfo=UTC)


def _time(row: Mapping[str, object], field: str) -> datetime:
    found: object = row
    for step in field.split("."):
        holder = json_object(found)
        assert holder is not None
        found = holder[step]
    moment = datetime.fromisoformat(str(found))
    return moment if moment.tzinfo else moment.replace(tzinfo=UTC)


def environment(
    root: Path,
    settings: dict[str, object] | None = None,
    name: str = VERACORE_CONNECTION,
) -> dict[str, str]:
    """Every settings file, with ``settings`` as connection ``name``'s."""
    found = None if settings is None else {f"veracore_{name}": settings}
    return write_settings(root, found)


def rows(
    root: Path, sql: str, name: str = VERACORE_CONNECTION
) -> list[tuple[object, ...]]:
    """``sql`` against connection ``name``'s local raw file, ``raw_<name>``."""
    return source_rows(root, f"veracore.{name}", sql)
