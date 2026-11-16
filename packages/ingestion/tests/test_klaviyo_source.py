"""Klaviyo sweep through dlt's REST client, against an offline fake."""

from datetime import timedelta
from pathlib import Path
from urllib.parse import parse_qs, urlsplit

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.klaviyo.source import ENTITIES, KlaviyoRun, load
from tests.client_files import attach_only
from tests.duckdb_reads import coverage
from tests.klaviyo_fakes import (
    SEEN,
    FakeKlaviyo,
    account,
    environment,
    metric,
    record,
    rows,
)
from tests.source_environment import KLAVIYO_KEY as KEY

SWEEP = KlaviyoRun("run-1", SEEN)


def test_a_sweep_reads_every_page_of_every_entity(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = FakeKlaviyo(
        {
            "accounts": [[account()]],
            "metrics": [[metric("M1"), metric("M2")], [metric("M3")]],
            "mapped-metrics": [
                [
                    record("mapped-metric", "revenue", {"metric": "M3"}),
                    record("mapped-metric", "added_to_cart", {"metric": None}),
                ]
            ],
        }
    ).install(monkeypatch)

    report = load(environment(tmp_path), SWEEP)

    assert report["metrics_rows"] == 3
    assert report["custom_metrics_rows"] == 0
    first = klaviyo.requests[0]
    assert first.headers["Authorization"] == f"Klaviyo-API-Key {KEY}"
    assert first.headers["revision"] == "2026-10-15"
    queries = {
        urlsplit(r.url or "").path: parse_qs(urlsplit(r.url or "").query)
        for r in klaviyo.requests
        if "page" not in (r.url or "")
    }
    assert queries["/api/metrics"] == {
        "fields[metric]": ["name,created,updated,integration"]
    }
    assert queries["/api/mapped-metrics"] == {
        "fields[mapped-metric]": ["updated"],
        "include": ["metric,custom-metric"],
        "fields[metric]": ["id"],
        "fields[custom-metric]": ["id"],
    }
    assert rows(
        tmp_path,
        "select id, name, integration::json->>'name', "
        "_seen_at = $$2026-11-13 12:00:00+00$$"
        " from raw_klaviyo.metrics order by id",
    ) == [
        ("M1", "Opened Email", "Klaviyo", True),
        ("M2", "Opened Email", "Klaviyo", True),
        ("M3", "Opened Email", "Klaviyo", True),
    ]
    assert rows(
        tmp_path,
        "select id, metric_id, custom_metric_id from raw_klaviyo.mapped_metrics "
        "order by id",
    ) == [("added_to_cart", None, None), ("revenue", "M3", None)]
    assert rows(tmp_path, "select id, timezone from raw_klaviyo.account") == [
        ("AbC123", "America/Denver")
    ]


def test_evidence_appends_per_entity_and_rows_merge_on_id(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = environment(tmp_path)
    _ = FakeKlaviyo({"metrics": [[metric("M1"), metric("M2")]]}).install(monkeypatch)
    _ = load(env, SWEEP)
    _ = FakeKlaviyo({"metrics": [[metric("M2", "Clicked Email")]]}).install(monkeypatch)
    _ = load(env, KlaviyoRun("run-2", SEEN + timedelta(days=1)))

    assert rows(
        tmp_path,
        "select id, name, _seen_at > $$2026-11-13 12:00:00+00$$"
        " from raw_klaviyo.metrics order by id",
    ) == [("M1", "Opened Email", False), ("M2", "Clicked Email", True)]
    assert rows(
        tmp_path,
        "select run_id, row_count from raw_klaviyo.klaviyo_batch_evidence "
        "where entity = 'metrics' order by run_id",
    ) == [("run-1", 2), ("run-2", 1)]
    assert rows(
        tmp_path,
        "select count(*) from raw_klaviyo.klaviyo_batch_evidence",
    ) == [(8,)]
    evidence_columns = {
        name
        for (name,) in rows(
            tmp_path,
            "select column_name from information_schema.columns "
            "where table_name = 'klaviyo_batch_evidence'",
        )
    }
    assert not {"id", "_seen_at", "name"} & evidence_columns


def test_an_empty_entity_still_creates_its_table(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeKlaviyo().install(monkeypatch)
    _ = load(environment(tmp_path), SWEEP)
    assert rows(tmp_path, "select count(*) from raw_klaviyo.custom_metrics") == [(0,)]
    assert rows(
        tmp_path,
        "select row_count from raw_klaviyo.klaviyo_batch_evidence "
        "where entity = 'custom_metrics'",
    ) == [(0,)]


def test_rate_limits_are_retried(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = FakeKlaviyo(
        {"metrics": [[metric("M1")]]}, failures={"metrics": [429, 429]}
    ).install(monkeypatch)
    report = load(environment(tmp_path), SWEEP)
    assert report["metrics_rows"] == 1
    assert klaviyo.paths().count("/api/metrics") == 3


def test_a_failed_page_loads_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    env = environment(tmp_path)
    _ = FakeKlaviyo({"metrics": [[metric("M1")]]}).install(monkeypatch)
    _ = load(env, SWEEP)
    _ = FakeKlaviyo({"metrics": [[metric("M2")]]}, failures={"metrics": [400]}).install(
        monkeypatch
    )
    with pytest.raises(PipelineStepFailed):
        _ = load(env, KlaviyoRun("run-2", SEEN + timedelta(days=1)))
    assert rows(tmp_path, "select id from raw_klaviyo.metrics") == [("M1",)]
    assert rows(
        tmp_path,
        "select distinct run_id from raw_klaviyo.klaviyo_batch_evidence",
    ) == [("run-1",)]


def test_a_changed_value_type_fails_the_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    broken = metric("M1")
    broken["attributes"] = {"name": "Opened Email", "created": "yesterday"}
    _ = FakeKlaviyo({"metrics": [[broken]]}).install(monkeypatch)
    with pytest.raises(PipelineStepFailed):
        _ = load(environment(tmp_path), SWEEP)


@pytest.mark.parametrize(
    "settings", [{}, {"api_key": ""}, {"api_key": "AbC123"}, {"key": KEY}]
)
def test_settings_are_checked_before_any_request(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, settings: dict[str, object]
) -> None:
    klaviyo = FakeKlaviyo().install(monkeypatch)
    with pytest.raises(ValueError, match="klaviyo.json"):
        _ = load(environment(tmp_path, settings), SWEEP)
    assert not klaviyo.requests


def test_every_table_and_column_is_described(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeKlaviyo().install(monkeypatch)
    _ = load(environment(tmp_path), SWEEP)
    pipeline = attach_only(tmp_path / "state/klaviyo/local")
    schema = pipeline.default_schema
    tables = [name for name in schema.tables if not name.startswith("_dlt")]
    assert set(tables) == {e.table for e in ENTITIES} | {"klaviyo_batch_evidence"}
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


def test_a_sweep_is_complete_until_it_started(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    _ = FakeKlaviyo().install(monkeypatch)

    _ = load(environment(tmp_path), SWEEP)

    raw = tmp_path / "state/klaviyo/local/klaviyo.duckdb"
    assert coverage(raw) == {"klaviyo": SEEN}
