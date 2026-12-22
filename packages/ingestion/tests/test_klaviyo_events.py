"""Klaviyo's windowed tables: events and what they bring along, and flow
figures, against an offline fake."""

from pathlib import Path
from typing import cast
from urllib.parse import parse_qs, urlsplit

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.windowed import load
from analytics_ingestion.klaviyo.events import AGGREGATE
from analytics_ingestion.klaviyo.source import KLAVIYO
from tests.client_files import attach_only
from tests.klaviyo_fakes import (
    ACTIVITY,
    PAGES,
    REPORTS,
    WINDOW,
    FakeKlaviyo,
    Page,
    environment,
    event,
    fake,
    metric,
    query,
    record,
    rows,
)
from tests.source_environment import KLAVIYO_KEY as KEY


def test_events_are_read_by_their_datetime_with_what_they_bring_along(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = fake(monkeypatch)

    report = load(KLAVIYO, environment(tmp_path), WINDOW, sorted(ACTIVITY))

    assert report["events_rows"] == 3
    events = query(klaviyo, "/api/events")
    assert events["filter"] == [
        (
            "and(greater-or-equal(datetime,2026-11-10T07:00:00+00:00),"
            "less-than(datetime,2026-11-11T07:00:00+00:00))"
        )
    ]
    assert events["include"] == ["attributions"]
    assert events["page[size]"] == ["1000"]
    # Only the profiles the window's conversion events are for, by id: P2
    # opened an email.
    profiles = query(klaviyo, "/api/profiles")
    assert profiles["filter"] == ['any(id,["P1"])']
    assert profiles["additional-fields[profile]"] == ["subscriptions"]
    assert rows(
        tmp_path,
        "select id, metric_id, profile_id, event_properties::json->>'OrderId' "
        "from raw_klaviyo.events order by id",
    ) == [
        ("E1", "PO1", "P1", "1001"),
        ("E2", "PO1", "P1", "1001"),
        ("E3", "OE1", "P2", "1001"),
    ]
    assert rows(
        tmp_path,
        "select event_id, id, flow_id, flow_message_id, campaign_id "
        "from raw_klaviyo.event_attributions",
    ) == [("E1", "AT1", "F1", "FM1", None)]
    assert rows(
        tmp_path,
        "select id, email, properties::json->>'Tier' from raw_klaviyo.profiles",
    ) == [("P1", "a@example.com", "Gold")]


def test_profile_ids_prune_the_profiles_klaviyo_deleted_or_merged(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = environment(tmp_path)
    _ = fake(
        monkeypatch,
        events=[[event("E1", []), event("E2", [], profile="P9")]],
        profiles=[
            [
                record("profile", "P1", updated="2026-11-10T13:00:00Z"),
                record("profile", "P9", updated="2026-11-10T13:00:00Z"),
            ]
        ],
    )
    _ = load(KLAVIYO, env, WINDOW, ["profiles"])
    assert rows(tmp_path, "select id from raw_klaviyo.profiles order by id") == [
        ("P1",),
        ("P9",),
    ]

    # P1 has since been deleted, or merged into P9.
    klaviyo = fake(monkeypatch, profiles=[[record("profile", "P9")]])
    report = load(KLAVIYO, env, WINDOW, ["profile_ids"])

    assert report["profile_ids_rows"] == 1
    assert query(klaviyo, "/api/profiles") == {
        "fields[profile]": ["created"],
        "page[size]": ["100"],
    }
    assert rows(tmp_path, "select id from raw_klaviyo.profile_ids") == [("P9",)]
    assert rows(tmp_path, "select id from raw_klaviyo.profiles") == [("P9",)]


def test_flow_figures_cover_the_account_days_the_window_touches(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = fake(monkeypatch)

    _ = load(KLAVIYO, environment(tmp_path), WINDOW, ["flow_daily"])

    # 07:00 UTC is midnight in Denver, so the window is one account day.
    [attributes] = klaviyo.posted()
    assert attributes["timeframe"] == {
        "start": "2026-11-10T00:00:00",
        "end": "2026-11-10T23:59:59",
    }
    assert attributes["interval"] == "daily"
    assert attributes["conversion_metric_id"] == "PO1"
    assert "flow_message_name" in cast(list[str], attributes["group_by"])
    assert rows(
        tmp_path,
        "select flow_message_name, day::varchar, recipients, conversions "
        "from raw_klaviyo.flow_daily order by day",
    ) == [
        ("Welcome email", "2026-11-10", 10.0, 1.0),
        ("Welcome email", "2026-11-11", 20.0, 0.0),
    ]


def test_windowed_tables_merge_and_snapshots_replace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = environment(tmp_path)
    _ = fake(monkeypatch)
    _ = load(KLAVIYO, env, WINDOW)
    _ = fake(
        monkeypatch,
        metrics=[[metric("M2", "Clicked Email")]],
        events=[{"data": [event("E1", [])]}],
    )

    _ = load(KLAVIYO, env, WINDOW)

    assert rows(tmp_path, "select id, name from raw_klaviyo.metrics") == [
        ("M2", "Clicked Email")
    ]
    assert rows(tmp_path, "select count(*) from raw_klaviyo.events") == [(3,)]
    assert rows(tmp_path, "select count(*) from raw_klaviyo.flow_daily") == [(2,)]


def test_tables_without_a_conversion_never_look_for_its_metric(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = fake(monkeypatch)
    _ = load(
        KLAVIYO, environment(tmp_path, {"api_key": KEY}), WINDOW, ["events", "lists"]
    )
    assert "/api/metrics" not in klaviyo.paths()


def test_events_and_attributions_merge_without_deduplicating(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = fake(monkeypatch)
    _ = load(KLAVIYO, environment(tmp_path), WINDOW, sorted(ACTIVITY))

    # Klaviyo returns each event once a read, and dlt's deduplication of a
    # day of wide events ran out of memory; profiles repeat across pages.
    schema = attach_only(tmp_path / "state/klaviyo/local").default_schema
    deduplicated = {
        name: schema.tables[name].get("x-stage-data-deduplicated", False)
        for name in sorted(ACTIVITY)
    }
    assert deduplicated == {
        "event_attributions": True,
        "events": True,
        "flow_daily": False,
        "profiles": False,
    }


def test_excluded_metrics_are_never_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Klaviyo cannot leave a metric out, so the others are read one by one.
    by_metric: dict[str, list[Page]] = {
        "events@M1": [{"data": [event("E1", [], "M1")]}],
        "events@M3": [{"data": [event("E3", [], "M3")]}],
    }
    klaviyo = fake(monkeypatch, **by_metric)
    settings: dict[str, object] = {"api_key": KEY, "excluded_metric_ids": "M2,M9"}

    report = load(KLAVIYO, environment(tmp_path, settings), WINDOW, ["events"])

    filters = [
        query
        for r in klaviyo.requests
        if urlsplit(r.url or "").path == "/api/events"
        for query in parse_qs(urlsplit(r.url or "").query).get("filter", [])
    ]
    window = (
        "greater-or-equal(datetime,2026-11-10T07:00:00+00:00),"
        "less-than(datetime,2026-11-11T07:00:00+00:00)"
    )
    assert filters == [
        f'and(equals(metric_id,"{metric}"),{window})' for metric in ("M1", "M3")
    ]
    assert report["events_rows"] == 2
    assert rows(
        tmp_path, "select id, metric_id from raw_klaviyo.events order by id"
    ) == [
        ("E1", "M1"),
        ("E3", "M3"),
    ]


@pytest.mark.parametrize(
    ("detail", "loads"),
    [(f"{AGGREGATE}: M2.", True), ("Something else is wrong.", False)],
)
def test_an_aggregate_metric_is_skipped_and_any_other_refusal_fails(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, detail: str, loads: bool
) -> None:
    # Klaviyo keeps only totals for an aggregate metric and refuses to list
    # its events; the metrics API does not say which metrics those are.
    pages: dict[str, list[Page]] = {
        **PAGES,
        "events@M1": [{"data": [event("E1", [], "M1")]}],
        "events@M3": [{"data": [event("E3", [], "M3")]}],
    }
    _ = FakeKlaviyo(
        pages, failures={"events@M2": [(400, detail)]}, reports=REPORTS
    ).install(monkeypatch)
    settings: dict[str, object] = {"api_key": KEY, "excluded_metric_ids": "M9"}
    env = environment(tmp_path, settings)

    if not loads:
        with pytest.raises(PipelineStepFailed, match=detail):
            _ = load(KLAVIYO, env, WINDOW, ["events"])
        return
    _ = load(KLAVIYO, env, WINDOW, ["events"])
    assert rows(tmp_path, "select id from raw_klaviyo.events order by id") == [
        ("E1",),
        ("E3",),
    ]


@pytest.mark.parametrize("excluded", ["", "M1,", "M1 M2"])
def test_excluded_metrics_must_be_ids_separated_by_commas(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, excluded: str
) -> None:
    klaviyo = fake(monkeypatch)
    settings: dict[str, object] = {"api_key": KEY, "excluded_metric_ids": excluded}
    with pytest.raises(ValueError, match="excluded_metric_ids"):
        _ = load(KLAVIYO, environment(tmp_path, settings), WINDOW, ["events"])
    assert not klaviyo.requests


def test_included_metrics_reads_only_listed_metrics_without_listing_all(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pages: dict[str, list[Page]] = {
        "events@M1": [{"data": [event("E1", [], "M1")]}],
        "events@M3": [{"data": [event("E3", [], "M3")]}],
    }
    klaviyo = FakeKlaviyo(pages, reports=REPORTS).install(monkeypatch)
    settings: dict[str, object] = {"api_key": KEY, "included_metric_ids": "M3,M1"}

    _ = load(KLAVIYO, environment(tmp_path, settings), WINDOW, ["events"])

    assert rows(tmp_path, "select id from raw_klaviyo.events order by id") == [
        ("E1",),
        ("E3",),
    ]
    assert not any(r.url and "/api/metrics" in r.url for r in klaviyo.requests)


def test_included_and_excluded_metrics_cannot_both_be_set(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = fake(monkeypatch)
    settings: dict[str, object] = {
        "api_key": KEY,
        "included_metric_ids": "M1",
        "excluded_metric_ids": "M2",
    }
    with pytest.raises(ValueError, match="not both"):
        _ = load(KLAVIYO, environment(tmp_path, settings), WINDOW, ["events"])
    assert not klaviyo.requests


def test_wrong_metric_fails_the_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pages: dict[str, list[Page]] = {"events@M1": [[event("E1", [], "M2")]]}
    _ = fake(monkeypatch, **pages)
    env = environment(tmp_path, {"api_key": KEY, "included_metric_ids": "M1"})
    with pytest.raises(PipelineStepFailed, match="different metric"):
        _ = load(KLAVIYO, env, WINDOW, ["events"])
