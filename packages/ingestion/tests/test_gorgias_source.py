"""Gorgias reads one window through dlt's REST source, against an offline fake."""

import base64
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest
from requests import PreparedRequest, Response
from requests.adapters import HTTPAdapter

from analytics_ingestion.gorgias import source
from analytics_ingestion.gorgias.source import GORGIAS
from analytics_ingestion.kit.windowed import load
from tests.conftest import ThrottledAdapter
from tests.gorgias_fakes import (
    END,
    START,
    FakeGorgias,
    day,
    environment,
    event,
    rows,
    ticket,
)
from tests.source_environment import GORGIAS_EMAIL, GORGIAS_KEY

TABLES = {
    "tickets",
    "messages",
    "customers",
    "events",
    "satisfaction_surveys",
    "users",
    "teams",
    "tags",
}


def test_a_window_loads_every_page_in_the_declared_shape(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    gorgias = FakeGorgias().install(throttled_adapter)

    report = load(GORGIAS, environment(tmp_path), (START, END))

    assert {name: report[f"{name}_rows"] for name in TABLES} == {
        "tickets": 10,
        "messages": 3,
        "customers": 3,
        "events": 5,
        "satisfaction_surveys": 3,
        "users": 1,
        "teams": 1,
        "tags": 1,
    }
    basic = base64.b64encode(f"{GORGIAS_EMAIL}:{GORGIAS_KEY}".encode()).decode()
    assert set(gorgias.headers) == {f"Basic {basic}"}
    # Objects give their fields as columns, lists stay JSON, times are UTC.
    assert rows(
        tmp_path,
        "select id, customer__id, customer__email, assignee_user__id, "
        "assignee_team__id, tags::json->0->>'name', updated_datetime, "
        "_synced_at is not null from raw_gorgias.tickets order by 1 limit 1",
    ) == [
        (1, 71, "ada@example.com", 5, None, "refund")
        + (datetime(2026, 1, 1, 12, 0, 0, 123456, tzinfo=UTC), True)
    ]
    # Undeclared fields, such as the HTML body, are dropped, and no list
    # becomes a table of its own.
    assert "body_html" not in {
        name
        for (name,) in rows(
            tmp_path,
            "select column_name from information_schema.columns "
            "where table_name = 'messages'",
        )
    }
    assert {
        name
        for (name,) in rows(
            tmp_path,
            "select table_name from information_schema.tables "
            "where table_schema = 'raw_gorgias' and table_name not like '_dlt%'",
        )
    } == TABLES


def test_lists_without_a_time_filter_read_only_the_window(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    gorgias = FakeGorgias().install(throttled_adapter)
    window = (START + timedelta(days=6), START + timedelta(days=8))

    report = load(GORGIAS, environment(tmp_path), window, ["tickets", "events"])

    # Tickets 7 and 8 are in the window; 9 and 10 are newer, 6 older.
    assert report["tickets_rows"] == 2
    asked = gorgias.asked("tickets")
    assert {params["order_by"] for params in asked} == {"updated_datetime:desc"}
    # The read starts at the window's end, so 9 and 10 are never asked for:
    # 8 and 7, then 6 ends it.
    assert json.loads(base64.b64decode(asked[0]["cursor"])) == [
        "next",
        "2026-01-09T00:00:00.000000",
        0,
    ]
    assert len(asked) == 2
    assert rows(tmp_path, "select min(id), max(id) from raw_gorgias.tickets") == [
        (7, 8)
    ]
    # Events are filtered by Gorgias itself.
    [first] = gorgias.asked("events")
    assert (first["created_datetime[gte]"], first["created_datetime[lt]"]) == (
        "2026-01-07T00:00:00",
        "2026-01-09T00:00:00",
    )
    assert report["events_rows"] == 0


def test_a_window_read_again_keeps_one_row_at_its_latest_state(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    env = environment(tmp_path)
    gorgias = FakeGorgias().install(throttled_adapter)
    _ = load(GORGIAS, env, (START, END), ["tickets"])
    gorgias.lists["tickets"][2] = ticket(3, day(10, hour=20), status="closed")

    _ = load(GORGIAS, env, (START + timedelta(days=9), END), ["tickets"])

    assert rows(
        tmp_path,
        "select count(*), count(*) filter (where status = 'closed') "
        "from raw_gorgias.tickets",
    ) == [(10, 1)]


def test_a_delete_lands_in_events(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    gorgias = FakeGorgias().install(throttled_adapter)
    gorgias.lists["events"].append(event(9, day(4, hour=13), kind="ticket-deleted"))

    _ = load(GORGIAS, environment(tmp_path), (START, END), ["events"])

    assert rows(
        tmp_path,
        "select object_type, object_id from raw_gorgias.events "
        "where type = 'ticket-deleted'",
    ) == [("Ticket", 9)]


def test_an_event_keeps_only_the_details_staging_reads(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    gorgias = FakeGorgias().install(throttled_adapter)
    answered = event(10, day(5), kind="satisfaction-survey-responded")
    answered["data"] = {"score": 4, "body_text": "Quick reply."}
    merged = event(11, day(6), kind="ticket-merged")
    merged["data"] = {"source_ticket": {"id": 8, "customer": {"email": "a@b.c"}}}
    gorgias.lists["events"] += [answered, merged]

    _ = load(GORGIAS, environment(tmp_path), (START, END), ["events"])

    assert rows(
        tmp_path,
        "select id, data__score, data__body_text, data__source_ticket__id "
        "from raw_gorgias.events where id >= 10 order by 1",
    ) == [(10, 4, "Quick reply.", None), (11, None, None, 8)]


@pytest.fixture(autouse=True)
def clock(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    waits: list[float] = []
    monkeypatch.setattr(source, "sleep", waits.append)
    monkeypatch.setattr(source, "monotonic", lambda: sum(waits))
    return waits


def test_account_limit_pauses_the_next_request(
    tmp_path: Path,
    clock: list[float],
    monkeypatch: pytest.MonkeyPatch,
    throttled_adapter: ThrottledAdapter,
) -> None:
    _ = FakeGorgias().install(throttled_adapter)
    send = HTTPAdapter.send

    def busy(
        adapter: HTTPAdapter, request: PreparedRequest, **_kwargs: object
    ) -> Response:
        response = send(adapter, request)
        response.headers["X-Gorgias-Account-Api-Call-Limit"] = (
            "30/40" if not clock else "29/40"
        )
        return response

    monkeypatch.setattr(HTTPAdapter, "send", busy)
    _ = load(GORGIAS, environment(tmp_path), (START, END), ["tickets"])
    assert clock[:2] == [5, 0.625]
