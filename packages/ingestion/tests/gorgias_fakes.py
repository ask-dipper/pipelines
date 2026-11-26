"""An offline Gorgias API behind dlt's own HTTP session.

``FakeGorgias`` answers through the ``throttled_adapter`` fixture, so requests
still pass through dlt's paging and retries, and a request to any other host
fails the test. Every list answers two rows a page, whatever limit was asked
for. Lists are ordered by ``order_by``, or by id, and page by keyset as
Gorgias's do: ``meta.next_cursor`` is base64 JSON ``["next", <sort value>,
<id>]`` of a page's last row, and a cursor lists the rows after that point
in the list's order. Only events filter by ``created_datetime[gte]`` and
``created_datetime[lt]``.
"""

import base64
import json
from datetime import UTC, datetime
from pathlib import Path
from typing import cast
from urllib.parse import parse_qs, urlsplit

import requests

from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import raw_rows
from tests.source_environment import GORGIAS_DOMAIN, write_settings

# Every fake row is in the first ten days of January 2026.
START = datetime(2026, 1, 1, tzinfo=UTC)
END = datetime(2026, 1, 11, tzinfo=UTC)
PAGE = 2
Record = dict[str, object]


def day(number: int, hour: int = 12) -> str:
    """A January 2026 time as Gorgias writes one."""
    return f"2026-01-{number:02d}T{hour:02d}:00:00.123456"


def ticket(key: int, updated: str, status: str = "open") -> Record:
    return {
        "id": key,
        "uri": f"/api/tickets/{key}/",
        "status": status,
        "channel": "email",
        "via": "email",
        "spam": False,
        "subject": f"Order {key}",
        "customer": {"id": 70 + key, "email": "ada@example.com", "name": "Ada"},
        "assignee_user": {"id": 5, "name": "Agent"},
        "assignee_team": None,
        "tags": [{"id": 1, "name": "refund", "decoration": None}],
        "meta": None,
        "messages_count": 2,
        "created_datetime": day(1),
        "updated_datetime": updated,
        "trashed_datetime": None,
    }


def message(key: int, created: str) -> Record:
    return {
        "id": key,
        "ticket_id": key,
        "channel": "email",
        "via": "helpdesk",
        "from_agent": True,
        "public": True,
        "sender": {"id": 5, "email": "agent@example.com"},
        "receiver": {"id": 71, "email": "ada@example.com"},
        "body_text": "Your refund is on its way.",
        "body_html": "<p>Your refund is on its way.</p>",
        "attachments": [],
        "created_datetime": created,
    }


def customer(key: int, updated: str) -> Record:
    return {
        "id": key,
        "email": "ada@example.com",
        "name": "Ada Fixture",
        "channels": [{"type": "email", "address": "ada@example.com"}],
        "integrations": {"7": {"__integration_type__": "shopify"}},
        "created_datetime": day(1),
        "updated_datetime": updated,
    }


def event(key: int, created: str, kind: str = "ticket-created") -> Record:
    return {
        "id": key,
        "type": kind,
        "object_type": "Ticket",
        "object_id": key,
        "user_id": None,
        "data": None,
        "context": "c0ffee",
        "created_datetime": created,
    }


def survey(key: int, created: str) -> Record:
    return {
        "id": key,
        "ticket_id": key,
        "customer_id": 71,
        "score": None,
        "created_datetime": created,
    }


class FakeGorgias:
    """Gorgias's lists, with every request kept."""

    def __init__(self) -> None:
        self.lists: dict[str, list[Record]] = {
            "tickets": [ticket(key, day(key)) for key in range(1, 11)],
            "messages": [message(key, day(key)) for key in range(1, 4)],
            "customers": [customer(key, day(key)) for key in range(1, 4)],
            "events": [event(key, day(key)) for key in range(1, 6)],
            "satisfaction-surveys": [survey(key, day(key)) for key in range(1, 4)],
            "users": [
                {"id": 5, "email": "agent@example.com", "role": {"name": "agent"}}
            ],
            "teams": [{"id": 3, "name": "Support", "members": [{"id": 5}]}],
            "tags": [{"id": 1, "name": "refund", "usage": 10}],
        }
        self.requests: list[tuple[str, dict[str, str]]] = []
        self.headers: list[str] = []

    def install(self, adapter: ThrottledAdapter) -> "FakeGorgias":
        """Answer every request to the helpdesk's host from this fake."""
        _ = adapter(GORGIAS_DOMAIN, self.answer)
        return self

    def asked(self, path: str) -> list[dict[str, str]]:
        """The parameters of every request for ``path``, in order."""
        return [params for found, params in self.requests if found == path]

    def answer(self, request: requests.PreparedRequest) -> str:
        url = urlsplit(request.url or "")
        params = {key: values[0] for key, values in parse_qs(url.query).items()}
        path = url.path.removeprefix("/api/")
        self.requests.append((path, params))
        self.headers.append(str(request.headers.get("Authorization")))
        name, direction = params.get("order_by", "id:asc").split(":")
        descending = direction == "desc"

        def point(row: Record) -> tuple[str, int]:
            key = int(str(row["id"]))
            return (f"{key:020d}" if name == "id" else str(row[name]), key)

        rows = sorted(self.rows(path, params), key=point, reverse=descending)
        if "cursor" in params:
            cursor = cast(list[object], json.loads(base64.b64decode(params["cursor"])))
            after = (str(cursor[1]), int(str(cursor[2])))
            rows = [
                row
                for row in rows
                if (point(row) < after if descending else point(row) > after)
            ]
        page = rows[:PAGE]
        following = None
        if len(rows) > PAGE:
            value, key = point(page[-1])
            following = base64.b64encode(
                json.dumps(["next", value, key]).encode()
            ).decode()
        return json.dumps(
            {
                "object": "list",
                "uri": f"/api/{path}",
                "data": page,
                "meta": {"prev_cursor": None, "next_cursor": following},
            }
        )

    def rows(self, path: str, params: dict[str, str]) -> list[Record]:
        rows = self.lists[path]
        if path == "events":
            low, high = params["created_datetime[gte]"], params["created_datetime[lt]"]
            rows = [row for row in rows if low <= str(row["created_datetime"]) < high]
        return rows


def environment(
    root: Path, settings: dict[str, object] | None = None
) -> dict[str, str]:
    return write_settings(root, None if settings is None else {"gorgias": settings})


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return raw_rows(root / "state/gorgias/local/gorgias.duckdb", sql)
