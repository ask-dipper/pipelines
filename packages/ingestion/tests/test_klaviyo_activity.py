"""Klaviyo events, profiles and flow figures for a window of days."""

from datetime import UTC, date, datetime
from pathlib import Path
from typing import cast
from urllib.parse import parse_qs, urlsplit

import pytest

from analytics_ingestion.kit.window import DayRequest
from analytics_ingestion.klaviyo.activity import load
from tests.duckdb_reads import coverage
from tests.klaviyo_fakes import FakeKlaviyo, record, rows
from tests.source_environment import KLAVIYO_KEY as KEY
from tests.source_environment import write_environment

NOW = datetime(2026, 11, 14, 15, 0, tzinfo=UTC)
CLIENT = """\
sources:
  klaviyo:
    schedule:
      start: "2026-11-01T00:00:00+00:00"
      refresh: daily
"""


def event(identity: str, attributions: list[str]) -> dict[str, object]:
    found = record(
        "event",
        identity,
        {"metric": "PO1", "profile": "P1"},
        datetime="2026-11-10T12:00:00+00:00",
        uuid=f"uuid-{identity}",
        event_properties={"$value": 42.5, "OrderId": "1001"},
    )
    relationships = found["relationships"]
    assert isinstance(relationships, dict)
    relationships["attributions"] = {
        "data": [{"type": "attribution", "id": a} for a in attributions]
    }
    return found


def attribution(identity: str, event_id: str) -> dict[str, object]:
    return record(
        "attribution",
        identity,
        {
            "event": event_id,
            "attributed-event": "E0",
            "flow": "F1",
            "flow-message": "FM1",
            "campaign": None,
        },
    )


def fake(monkeypatch: pytest.MonkeyPatch) -> FakeKlaviyo:
    return FakeKlaviyo(
        {
            "events": [
                {
                    "data": [event("E1", ["AT1"])],
                    "included": [
                        attribution("AT1", "E1"),
                        record("metric", "PO1"),
                        record("profile", "P1"),
                    ],
                },
                {"data": [event("E2", [])]},
            ],
            "profiles": [
                [
                    record(
                        "profile",
                        "P1",
                        email="a@example.com",
                        updated="2026-11-10T13:00:00+00:00",
                        properties={"Tier": "Gold"},
                        subscriptions={
                            "email": {"marketing": {"consent": "SUBSCRIBED"}}
                        },
                    )
                ]
            ],
        },
        reports={
            "flow-series-reports": {
                "date_times": [
                    "2026-11-09T00:00:00+00:00",
                    "2026-11-10T00:00:00+00:00",
                ],
                "results": [
                    {
                        "groupings": {
                            "flow_id": "F1",
                            "flow_message_id": "FM1",
                            "send_channel": "email",
                            "flow_name": "Welcome",
                            "flow_message_name": "Welcome email",
                        },
                        "statistics": {"recipients": [10, 20], "conversions": [1, 0]},
                    }
                ],
            }
        },
    ).install(monkeypatch)


def query(klaviyo: FakeKlaviyo, path: str) -> dict[str, list[str]]:
    return next(
        parse_qs(urlsplit(r.url or "").query)
        for r in klaviyo.requests
        if urlsplit(r.url or "").path == path
    )


def test_a_requested_window_loads_events_attributions_profiles_and_flows(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = fake(monkeypatch)
    env = write_environment(monkeypatch, tmp_path, CLIENT)

    report = load(env, DayRequest(date(2026, 11, 9), date(2026, 11, 10)), now=NOW)

    assert report["events_rows"] == 2
    assert (report["window_start"], report["window_end"]) == (
        "2026-11-09",
        "2026-11-10",
    )
    events = query(klaviyo, "/api/events")
    assert events["filter"] == [
        (
            'and(equals(metric_id,"PO1"),'
            "greater-or-equal(datetime,2026-11-09T00:00:00+00:00),"
            "less-than(datetime,2026-11-11T00:00:00+00:00))"
        )
    ]
    assert events["include"] == ["metric,profile,attributions"]
    assert events["page[size]"] == ["1000"]
    profiles = query(klaviyo, "/api/profiles")
    assert profiles["filter"] == [
        (
            "and(greater-than(updated,2026-11-08T23:59:59+00:00),"
            "less-than(updated,2026-11-11T00:00:00+00:00))"
        )
    ]
    assert profiles["additional-fields[profile]"] == ["subscriptions"]
    assert rows(
        tmp_path,
        "select id, metric_id, profile_id, event_properties::json->>'OrderId' "
        "from raw_klaviyo.events order by id",
    ) == [("E1", "PO1", "P1", "1001"), ("E2", "PO1", "P1", "1001")]
    assert rows(
        tmp_path,
        "select event_id, id, flow_id, flow_message_id, campaign_id "
        "from raw_klaviyo.event_attributions",
    ) == [("E1", "AT1", "F1", "FM1", None)]
    assert rows(
        tmp_path,
        "select id, email, properties::json->>'Tier' from raw_klaviyo.profiles",
    ) == [("P1", "a@example.com", "Gold")]
    assert rows(
        tmp_path,
        "select flow_message_name, day::varchar, recipients, conversions "
        "from raw_klaviyo.flow_daily order by day",
    ) == [
        ("Welcome email", "2026-11-09", 10.0, 1.0),
        ("Welcome email", "2026-11-10", 20.0, 0.0),
    ]
    [attributes] = klaviyo.posted()
    assert attributes["timeframe"] == {
        "start": "2026-11-09T00:00:00",
        "end": "2026-11-10T23:59:59",
    }
    assert attributes["interval"] == "daily"
    assert "flow_message_name" in cast(list[str], attributes["group_by"])


def test_a_reread_merges_and_a_requested_window_publishes_no_coverage(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = fake(monkeypatch)
    env = write_environment(monkeypatch, tmp_path, CLIENT)
    request = DayRequest(date(2026, 11, 9), date(2026, 11, 10))
    _ = load(env, request, now=NOW)
    _ = load(env, request, now=NOW)
    assert rows(tmp_path, "select count(*) from raw_klaviyo.events") == [(2,)]
    assert rows(tmp_path, "select count(*) from raw_klaviyo.flow_daily") == [(2,)]
    raw = tmp_path / "state/klaviyo/local/klaviyo.duckdb"
    assert "klaviyo.activity" not in coverage(raw)


def test_recent_runs_start_at_the_schedule_and_reread_the_lookback(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = fake(monkeypatch)
    env = write_environment(monkeypatch, tmp_path, CLIENT)

    first = load(env, now=NOW)
    second = load(env, now=NOW)

    assert (first["window_start"], first["window_end"]) == ("2026-11-01", "2026-11-07")
    assert (second["window_start"], second["window_end"]) == (
        "2026-11-05",
        "2026-11-11",
    )
    raw = tmp_path / "state/klaviyo/local/klaviyo.duckdb"
    assert coverage(raw)["klaviyo.activity"] == datetime(2026, 11, 12, tzinfo=UTC)


def test_only_the_conversion_and_listed_metrics_events_are_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = fake(monkeypatch)
    settings = {
        "api_key": KEY,
        "conversion_metric_id": "PO1",
        "event_metric_ids": "SC1,PO1",
    }
    env = write_environment(monkeypatch, tmp_path, CLIENT, {"klaviyo": settings})

    _ = load(env, DayRequest(date(2026, 11, 9), date(2026, 11, 9)), now=NOW)

    # Each metric's first page carries the filter; later pages follow links.
    filters = [
        query["filter"][0]
        for r in klaviyo.requests
        if urlsplit(r.url or "").path == "/api/events"
        and "filter" in (query := parse_qs(urlsplit(r.url or "").query))
    ]
    assert [f.split("),", 1)[0] for f in filters] == [
        'and(equals(metric_id,"PO1"',
        'and(equals(metric_id,"SC1"',
    ]
