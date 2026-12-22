"""An offline Roster API behind dlt's own HTTP session.

``FakeRoster`` answers through the ``throttled_adapter`` fixture, so requests
still pass through dlt's paging and retries, and a request to any other host
fails the test. Every list answers two rows a page, whatever page size was
asked for, so each table needs several pages. A dated list keeps the rows
whose time falls between its inclusive ``<field>Min`` and ``<field>Max``.
The events feed, as Roster's does, answers the newest ``EVENT_PAGE`` events
in the window and ignores the page index.
"""

import json
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import requests

from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import source_rows
from tests.source_environment import write_settings

# Every fake row is in the first ten days of January 2026.
START = datetime(2026, 1, 1, tzinfo=UTC)
END = datetime(2026, 1, 11, tzinfo=UTC)
PAGE = 2
EVENT_PAGE = 50
HOST = "api.getroster.com"
Record = dict[str, object]
AMBASSADOR: Record = {
    "contactId": 7,
    "emailAddress": "ada@example.com",
    "firstName": "Ada",
    "lastName": "Fixture",
}
PATHS = {
    "/v2/attributions": ("attributions", "attributionId", "updatedAt"),
    "/v2/referral-rewards": ("rewards", "referralRewardId", "updatedAt"),
    "/v2/clicks": ("clicks", "clickId", "createdAt"),
    "/v2/contacts": ("contacts", "contactId", None),
    "/v2/events": ("events", "eventId", "createdAt"),
}


def deleted(event: int, subject: int, at: str, kind: str = "attribution") -> Record:
    """A delete event, carrying the deleted row as Roster's do."""
    return {
        "eventId": event,
        "arguments": {"attribution": {"ambassador": AMBASSADOR}},
        "path": None,
        "message": "The referred order attribution was deleted.",
        "subjectId": subject,
        "subjectType": kind,
        "verb": "deleted",
        "createdAt": at,
        "updatedAt": at,
    }


def day(number: int) -> str:
    """A January 2026 day as Roster writes a time."""
    return f"2026-01-{number:02d}T00:00:00.000Z"


def reward(key: int, updated: str, status: str = "pending") -> Record:
    return {
        "referralRewardId": key,
        "attributionId": key,
        "ambassador": AMBASSADOR,
        "rewardType": "commission",
        "rewardValue": 5.25,
        "status": status,
        "internalNote": None,
        "orderDetails": {"orderId": 100 + key, "orderSubtotal": 52.5},
        "rewardSettings": {"amount": 10, "recurrence": False, "endDate": None},
        "createdAt": day(1),
        "updatedAt": updated,
    }


def attribution(key: int, updated: str) -> Record:
    return {
        "attributionId": key,
        "attributionMethod": "discountCode",
        "ambassador": AMBASSADOR,
        "newCustomer": True,
        "order": {
            "orderId": 100 + key,
            "externalOrderId": 5550000000000 + key,
            "totalPrice": 19.99,
            "cancelledAt": None,
            "discountCodes": ["A", "B"],
            "lineItems": [{"sku": "blanket"}],
        },
        "createdAt": day(1),
        "updatedAt": updated,
    }


def click(key: int, created: str) -> Record:
    return {
        "clickId": key,
        "ambassador": AMBASSADOR,
        "landingPageUrl": "https://example.com/",
        "utmParams": {"utm_source": "roster"},
        "linkClick": {"country": "US"},
        "createdAt": created,
    }


def contact(key: int) -> Record:
    return {
        "contactId": key,
        "firstName": "Ada",
        "program": {"programId": 3, "programName": "Ambassadors"},
        "shippingAddress": {"city": "Provo", "street2": None},
        "magicCode": None,
        "lifeTimePoints": 120,
    }


class FakeRoster:
    """Roster's four lists, with every request kept."""

    def __init__(self) -> None:
        self.rewards = [reward(key, day(key)) for key in range(1, 11)]
        self.attributions = [attribution(key, day(key)) for key in range(1, 4)]
        self.clicks = [click(key, day(key)) for key in range(1, 4)]
        self.contacts = [contact(key) for key in range(1, 6)]
        # Attribution 99 was deleted before anything here was read.
        self.events = [deleted(1, 99, day(4))]
        self.requests: list[tuple[str, dict[str, str]]] = []
        self.headers: list[str] = []
        # Statuses answered, in order, before a path's real answers.
        self.failures: dict[str, list[int]] = {}

    def install(self, adapter: ThrottledAdapter) -> "FakeRoster":
        """Answer every request to Roster's host from this fake."""
        bodies: dict[int, str] = {}

        def status(request: requests.PreparedRequest) -> int:
            code, bodies[id(request)] = self.answer(request)
            return code

        _ = adapter(HOST, lambda request: bodies.pop(id(request)), status)
        return self

    def asked(self, path: str) -> list[dict[str, str]]:
        """The parameters of every request for ``path``, in order."""
        return [params for found, params in self.requests if found == path]

    def answer(self, request: requests.PreparedRequest) -> tuple[int, str]:
        """The status and body of one request, which is kept."""
        url = urlsplit(request.url or "")
        params = {key: values[0] for key, values in parse_qs(url.query).items()}
        self.requests.append((url.path, params))
        self.headers.append(str(request.headers.get("Authorization")))
        status, body = self.result(url.path, params)
        return status, json.dumps({"success": status == 200, "result": body})

    def result(self, path: str, params: dict[str, str]) -> tuple[int, object]:
        failures = self.failures.get(path, [])
        if failures:
            return failures.pop(0), None
        assert path in PATHS
        rows = self.rows(path, params)
        if path == "/v2/events":
            assert params["verb"] == "deleted"
            newest = sorted(
                rows, key=lambda row: str(row.get("createdAt")), reverse=True
            )
            return 200, {"data": newest[:EVENT_PAGE], "pagination": {"totalPages": 1}}
        index = int(params["pageIndex"])
        size = int(params["pageSize"]) if path == "/v2/referral-rewards" else PAGE
        page: object = rows[(index - 1) * size : index * size]
        if path == "/v2/attributions":
            group: Record = {"summary": None, "attributions": page}
            page = [group]
        if path in ("/v2/clicks", "/v2/contacts"):
            return 200, page
        pages = -(-len(rows) // size)
        return 200, {
            "data": page,
            "pagination": {
                "totalPages": pages,
                "pageSize": size,
                "pageIndex": index,
                "totalRecords": len(rows),
            },
        }

    def held(self, name: str) -> list[Record]:
        return {
            "attributions": self.attributions,
            "rewards": self.rewards,
            "clicks": self.clicks,
            "contacts": self.contacts,
            "events": self.events,
        }[name]

    def rows(self, path: str, params: dict[str, str]) -> list[Record]:
        name, _, cursor = PATHS[path]
        rows = self.held(name)
        if cursor is None:
            return rows
        low = datetime.fromisoformat(params[f"{cursor}Min"])
        high = datetime.fromisoformat(params[f"{cursor}Max"])
        return [
            row
            for row in rows
            if low <= datetime.fromisoformat(str(row[cursor])) <= high
        ]


def environment(
    root: Path, settings: dict[str, object] | None = None
) -> dict[str, str]:
    return write_settings(root, None if settings is None else {"roster": settings})


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return source_rows(root, "roster", sql)
