"""Klaviyo reads one window through dlt's REST client, against an offline fake."""

from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.windowed import load
from analytics_ingestion.klaviyo.source import KLAVIYO
from tests.client_files import attach_only
from tests.klaviyo_fakes import (
    ACTIVITY,
    DEFINITIONS,
    FAILED,
    WINDOW,
    FakeKlaviyo,
    Page,
    environment,
    fake,
    metric,
    query,
    rows,
)
from tests.source_environment import KLAVIYO_KEY as KEY


def test_a_window_loads_every_table(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = fake(monkeypatch)

    report = load(KLAVIYO, environment(tmp_path), WINDOW)

    assert {name: report[f"{name}_rows"] for name in ("metrics", "list_members")} == {
        "metrics": 3,
        "list_members": 2,
    }
    first = klaviyo.requests[0]
    assert first.headers["Authorization"] == f"Klaviyo-API-Key {KEY}"
    assert first.headers["revision"] == "2026-10-15"
    assert query(klaviyo, "/api/metrics")["fields[metric]"] == [
        "name,created,updated,integration"
    ]
    assert query(klaviyo, "/api/mapped-metrics")["include"] == ["metric,custom-metric"]
    assert rows(
        tmp_path,
        "select id, name, integration::json->>'name' from raw_klaviyo.metrics "
        "order by id",
    ) == [
        ("M1", "Opened Email", "Klaviyo"),
        ("M2", "Opened Email", "Klaviyo"),
        ("M3", "Opened Email", "Klaviyo"),
    ]
    assert rows(
        tmp_path,
        "select id, metric_id, custom_metric_id from raw_klaviyo.mapped_metrics "
        "order by id",
    ) == [("added_to_cart", None, None), ("revenue", "M3", None)]
    assert rows(tmp_path, "select id, timezone from raw_klaviyo.account") == [
        ("AbC123", "America/Denver")
    ]
    assert {
        name
        for (name,) in rows(
            tmp_path,
            "select table_name from information_schema.tables "
            "where table_schema = 'raw_klaviyo' and table_name not like '_dlt%'",
        )
    } == DEFINITIONS | ACTIVITY


def test_children_are_keyed_under_their_parent(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = fake(monkeypatch)

    _ = load(KLAVIYO, environment(tmp_path), WINDOW)

    assert rows(
        tmp_path,
        "select campaign_id, id, definition::json->>'name' "
        "from raw_klaviyo.campaign_messages",
    ) == [("C1", "CM1", "Email")]
    assert rows(
        tmp_path,
        "select list_id, profile_id, joined_group_at is not null "
        "from raw_klaviyo.list_members order by profile_id",
    ) == [("L1", "P1", True), ("L1", "P2", True)]
    assert rows(
        tmp_path, "select segment_id, profile_id from raw_klaviyo.segment_members"
    ) == [("S1", "P1")]
    assert "/api/campaigns/C1/campaign-messages" not in klaviyo.paths()
    campaigns = [
        parse_qs(urlsplit(r.url or "").query).get("include")
        for r in klaviyo.requests
        if urlsplit(r.url or "").path == "/api/campaigns"
    ]
    assert ["campaign-messages"] in campaigns
    assert query(klaviyo, "/api/lists/L1/profiles")["fields[profile]"] == [
        "joined_group_at"
    ]


def test_only_the_tables_asked_for_are_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = fake(monkeypatch)

    report = load(KLAVIYO, environment(tmp_path), WINDOW, ["list_members"])

    # The lists are read to reach their members, but not stored.
    assert set(klaviyo.paths()) == {"/api/lists", "/api/lists/L1/profiles"}
    assert report["list_members_rows"] == 2
    assert rows(
        tmp_path,
        "select count(*) from information_schema.tables where table_name = 'lists'",
    ) == [(0,)]


def test_an_empty_table_is_still_created(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeKlaviyo().install(monkeypatch)
    _ = load(KLAVIYO, environment(tmp_path), WINDOW)
    assert rows(tmp_path, "select count(*) from raw_klaviyo.custom_metrics") == [(0,)]
    assert rows(tmp_path, "select count(*) from raw_klaviyo.events") == [(0,)]


def test_campaign_values_count_the_one_placed_order_metric_without_a_setting(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = environment(tmp_path, {"api_key": KEY})
    klaviyo = fake(monkeypatch, metrics=[[metric("M1"), metric("M9", "Placed Order")]])
    _ = load(KLAVIYO, env, WINDOW, ["campaign_values"])
    [values] = klaviyo.posted()
    assert values["conversion_metric_id"] == "M9"
    assert values["timeframe"] == {"key": "last_365_days"}
    assert rows(
        tmp_path,
        "select campaign_message_id, recipients, conversion_value, opens "
        "from raw_klaviyo.campaign_values",
    ) == [("CM1", 100.0, 42.5, None)]

    twice: list[Page] = [[metric("M8", "Placed Order"), metric("M9", "Placed Order")]]
    _ = fake(monkeypatch, metrics=twice)
    with pytest.raises(PipelineStepFailed, match="conversion_metric_id"):
        _ = load(KLAVIYO, env, WINDOW, ["campaign_values"])


def test_rate_limits_are_retried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = FakeKlaviyo(
        {"metrics": [[metric("M1")]]}, failures={"metrics": [429, 429]}
    ).install(monkeypatch)
    report = load(KLAVIYO, environment(tmp_path), WINDOW, ["metrics"])
    assert report["metrics_rows"] == 1
    assert klaviyo.paths().count("/api/metrics") == 3


def test_a_failed_page_loads_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = environment(tmp_path)
    _ = FakeKlaviyo({"metrics": [[metric("M1")]]}).install(monkeypatch)
    _ = load(KLAVIYO, env, WINDOW, ["metrics"])
    _ = FakeKlaviyo({"metrics": [[metric("M2")]]}, failures={"metrics": [400]}).install(
        monkeypatch
    )
    with pytest.raises(PipelineStepFailed, match=FAILED):
        _ = load(KLAVIYO, env, WINDOW, ["metrics"])
    assert rows(tmp_path, "select id from raw_klaviyo.metrics") == [("M1",)]


def test_a_changed_value_type_fails_the_load(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    broken = metric("M1")
    broken["attributes"] = {"name": "Opened Email", "created": "yesterday"}
    _ = FakeKlaviyo({"metrics": [[broken]]}).install(monkeypatch)
    with pytest.raises(PipelineStepFailed):
        _ = load(KLAVIYO, environment(tmp_path), WINDOW, ["metrics"])


@pytest.mark.parametrize(
    "settings", [{}, {"api_key": ""}, {"api_key": "AbC123"}, {"key": KEY}]
)
def test_settings_are_checked_before_any_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, settings: dict[str, object]
) -> None:
    klaviyo = FakeKlaviyo().install(monkeypatch)
    with pytest.raises(ValueError, match="klaviyo.json"):
        _ = load(KLAVIYO, environment(tmp_path, settings), WINDOW)
    assert not klaviyo.requests


def test_every_table_and_column_is_described(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeKlaviyo().install(monkeypatch)
    _ = load(KLAVIYO, environment(tmp_path), WINDOW)
    schema = attach_only(tmp_path / "state/klaviyo/local").default_schema
    tables = [name for name in schema.tables if not name.startswith("_dlt")]
    assert set(tables) == DEFINITIONS | ACTIVITY
    missing = [
        name
        for name in tables
        if not (schema.tables[name].get("description") or "").strip()
    ] + [
        f"{name}.{column}"
        for name in tables
        for column, hints in schema.get_table_columns(name).items()
        if not column.startswith("_dlt")
        and not (hints.get("description") or "").strip()
    ]
    assert missing == []
    assert schema.get_table_columns("metrics")["integration"].get("data_type") == "json"


def test_the_manifest_windows_activity_and_snapshots_the_rest() -> None:
    windowed = {
        (table.name, table.window_field) for table in KLAVIYO.tables if table.windowed
    }
    assert windowed == {
        ("events", "datetime"),
        ("event_attributions", "datetime"),
        ("profiles", "updated"),
        ("flow_daily", "day"),
    }
    assert {t.name for t in KLAVIYO.tables if not t.windowed} == DEFINITIONS
    assert KLAVIYO.table("profile_ids").prunes == "profiles"
    parents = {t.name: t.parent for t in KLAVIYO.tables if t.parent}
    assert parents == {"list_members": "lists", "segment_members": "segments"}
