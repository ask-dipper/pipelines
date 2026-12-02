"""Fairing reads one window of response updates, every response id and every
question, and drops the responses Fairing deleted."""

import json
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import parse_qs, urlencode, urlsplit

import dagster as dg
import pytest
import requests

from analytics_ingestion.defs.sources import for_source
from analytics_ingestion.fairing.source import FAIRING
from analytics_ingestion.kit.windowed import load
from tests.client_files import client
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import raw_rows
from tests.source_environment import FAIRING_KEY, write_settings

JOB_NAME = "fairing_load"
build_definitions = for_source("fairing")

HOST = "app.fairing.co"
START = datetime(2026, 11, 1, tzinfo=UTC)
END = datetime(2026, 11, 2, tzinfo=UTC)
DATABASE = "state/fairing/local/fairing.duckdb"
Record = dict[str, object]


class FakeFairing:
    """Fairing's ``/api/responses`` and ``/api/questions``: a page of at most
    ``limit`` rows after ``starting_after``, with a ``next`` link that keeps
    the filters, served through dlt's own session."""

    def __init__(
        self, responses: list[Record], questions: list[Record] | None = None
    ) -> None:
        self.responses = responses
        self.questions = questions or []
        self.asked: list[requests.PreparedRequest] = []

    def install(self, adapter: ThrottledAdapter) -> "FakeFairing":
        _ = adapter(HOST, self.answer)
        return self

    def answer(self, request: requests.PreparedRequest) -> str:
        self.asked.append(request)
        url = urlsplit(request.url or "")
        if url.path == "/api/questions":
            return json.dumps({"data": self.questions})
        assert url.path == "/api/responses"
        asked = {name: values[0] for name, values in parse_qs(url.query).items()}
        found = [
            row
            for row in self.responses
            if asked.get("updated_at_min", "") <= str(row["updated_at"])
            and str(row["updated_at"]) <= asked.get("updated_at_max", "9999")
        ]
        after = asked.get("starting_after")
        if after is not None:
            found = found[[row["id"] for row in found].index(after) + 1 :]
        page = found[: int(asked["limit"])]
        more = len(found) > len(page)
        following = {**asked, "starting_after": str(page[-1]["id"])} if more else {}
        link = f"https://{HOST}/api/responses?{urlencode(following)}"
        return json.dumps({"data": page, "next": link if more else None, "prev": None})

    def paths(self) -> list[str]:
        return [urlsplit(request.url or "").path for request in self.asked]


def response(response_id: str, updated: str = "2026-11-01T10:00:00Z") -> Record:
    return {
        "id": response_id,
        "response_id": 7,
        "question_id": 12,
        "question": "How did you hear about us?",
        "question_type": "single_response",
        "response": "Podcast",
        "other": False,
        "available_responses": ["Podcast", "Instagram"],
        "inserted_at": "2026-11-01T09:00:00+00:00",
        "updated_at": updated,
        "response_provided_at": "2026-11-01T08:59:59Z",
        "customer_id": "5550001",
        "order_id": "4440001",
        "order_total": "120.00",
        "email": "buyer@example.com",
        "something_new": "dropped",
    }


def question(question_id: int) -> Record:
    return {
        "id": question_id,
        "prompt": "How did you hear about us?",
        "type": "single_response",
        "allow_other": True,
        "responses": [{"id": 7, "value": "Podcast", "clarification_question": None}],
        "inserted_at": "2025-01-01T00:00:00Z",
        "updated_at": "2025-01-02T00:00:00Z",
        "published_at": None,
    }


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return raw_rows(root / DATABASE, sql)


def test_a_window_reads_responses_updated_in_it_page_by_page(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("analytics_ingestion.fairing.source.PAGE_SIZE", 2)
    later = response("r4", "2026-11-03T00:00:00Z")
    fairing = FakeFairing([response("r1"), response("r2"), response("r3"), later])
    _ = fairing.install(throttled_adapter)

    report = load(FAIRING, write_settings(tmp_path), (START, END), ["responses"])

    assert report["responses_rows"] == 3
    first = fairing.asked[0]
    assert first.headers["Authorization"] == FAIRING_KEY
    assert parse_qs(urlsplit(first.url or "").query) == {
        "limit": ["2"],
        "updated_at_min": ["2026-11-01T00:00:00Z"],
        "updated_at_max": ["2026-11-02T00:00:00Z"],
        "sort": ["updated_at_asc"],
    }
    assert len(fairing.asked) == 2
    assert rows(
        tmp_path,
        "select id, question_id, other, available_responses, order_total, "
        "updated_at from raw_fairing.responses order by id",
    ) == [
        (name, "12", "false", '["Podcast", "Instagram"]', "120.00", _at(10))
        for name in ("r1", "r2", "r3")
    ]


def test_a_response_read_again_keeps_one_row_at_its_latest_state(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    env = write_settings(tmp_path)
    _ = FakeFairing([response("r1")]).install(throttled_adapter)
    _ = load(FAIRING, env, (START, END), ["responses"])
    edited = response("r1", "2026-11-01T11:00:00Z") | {"response": "Instagram"}
    _ = FakeFairing([edited]).install(throttled_adapter)

    _ = load(FAIRING, env, (START, END), ["responses"])

    assert rows(tmp_path, "select id, response from raw_fairing.responses") == [
        ("r1", "Instagram")
    ]


def test_response_ids_drop_the_responses_fairing_deleted(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    env = write_settings(tmp_path)
    _ = FakeFairing([response("r1"), response("r2")]).install(throttled_adapter)
    _ = load(FAIRING, env, (START, END))
    fairing = FakeFairing([response("r2")]).install(throttled_adapter)

    report = load(FAIRING, env, (START, END), ["response_ids"])

    assert report["response_ids_rows"] == 1
    assert parse_qs(urlsplit(fairing.asked[0].url or "").query) == {
        "limit": ["1000"],
        "sort": ["inserted_at_asc"],
    }
    assert rows(tmp_path, "select id from raw_fairing.responses") == [("r2",)]


def test_questions_are_a_snapshot_with_their_options_as_json_text(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    env = write_settings(tmp_path)
    _ = FakeFairing([], [question(12), question(13)]).install(throttled_adapter)
    _ = load(FAIRING, env, (START, END), ["questions"])
    fairing = FakeFairing([], [question(13)]).install(throttled_adapter)

    _ = load(FAIRING, env, (START, END), ["questions"])

    assert fairing.paths() == ["/api/questions"]
    options = '[{"id": 7, "value": "Podcast", "clarification_question": null}]'
    assert rows(
        tmp_path, "select id, allow_other, responses from raw_fairing.questions"
    ) == [("13", "true", options)]


def test_a_missing_api_key_fails_before_any_request(tmp_path: Path) -> None:
    env = write_settings(tmp_path, {"fairing": {}})

    with pytest.raises(ValueError, match="fairing.json"):
        _ = load(FAIRING, env, (START, END))


def test_responses_are_daily_partitions_and_the_lists_snapshots(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    env = write_settings(tmp_path)
    body = "sources:\n  fairing: {history_start: 2026-01-01}\n"
    loaded = build_definitions(client(monkeypatch, tmp_path, body), env)
    graph = loaded.resolve_asset_graph()

    def key(table: str) -> dg.AssetKey:
        return dg.AssetKey(["raw", "fairing", table])

    assert set(graph.get_all_asset_keys()) == {
        key("responses"),
        key("response_ids"),
        key("questions"),
    }
    assert graph.get(key("responses")).is_partitioned
    assert not graph.get(key("response_ids")).is_partitioned
    assert not graph.get(key("questions")).is_partitioned
    job = loaded.resolve_job_def(JOB_NAME)
    assert job.tags["analytics/dataset"] == "raw_fairing"
    assert job.tags.get("analytics/startable") == "true"


def _at(hour: int) -> datetime:
    return datetime(2026, 11, 1, hour, tzinfo=UTC)
