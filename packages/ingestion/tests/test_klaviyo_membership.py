"""List and segment membership, read several lists at a time."""

import threading
import time
from pathlib import Path

import pytest
import requests
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.windowed import load
from analytics_ingestion.klaviyo.membership import WORKERS
from analytics_ingestion.klaviyo.source import KLAVIYO
from tests.klaviyo_fakes import WINDOW, FakeKlaviyo, Page, environment, record, rows
from tests.source_environment import KLAVIYO_KEY as KEY

LISTS = WORKERS * 3


def pages() -> dict[str, list[Page]]:
    """Three lists a reader, each with two pages of two members."""
    found: dict[str, list[Page]] = {
        "lists": [[record("list", f"L{n}", name=f"List {n}") for n in range(LISTS)]]
    }
    for n in range(LISTS):
        found[f"lists/L{n}/profiles"] = [
            [record("profile", f"P{n}-{page}-{at}") for at in range(2)]
            for page in range(2)
        ]
    return found


class Slow(FakeKlaviyo):
    """Answers after a short wait, counting requests in flight at once."""

    def __init__(self, found: dict[str, list[Page]]) -> None:
        super().__init__(found)
        self.lock = threading.Lock()
        self.active = 0
        self.most = 0

    def answer(self, request: requests.PreparedRequest) -> requests.Response:
        with self.lock:
            self.active += 1
            self.most = max(self.most, self.active)
        try:
            time.sleep(0.05)
            return super().answer(request)
        finally:
            with self.lock:
                self.active -= 1


def test_every_list_is_read_several_at_a_time(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = Slow(pages())
    _ = klaviyo.install(monkeypatch)

    report = load(KLAVIYO, environment(tmp_path), WINDOW, ["list_members"])

    assert report["list_members_rows"] == LISTS * 4
    assert rows(
        tmp_path,
        "select count(distinct list_id), count(distinct profile_id) "
        "from raw_klaviyo.list_members",
    ) == [(LISTS, LISTS * 4)]
    # Several lists at once, never more than the readers.
    assert 1 < klaviyo.most <= WORKERS


def test_a_failed_list_fails_the_load_and_stops_the_rest(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = FakeKlaviyo(pages(), failures={"lists/L0/profiles": [400]}).install(
        monkeypatch
    )

    with pytest.raises(PipelineStepFailed):
        _ = load(KLAVIYO, environment(tmp_path), WINDOW, ["list_members"])

    # Lists not yet started when L0 failed are never read.
    read = {p for p in klaviyo.paths() if p.endswith("/profiles")}
    assert len(read) < LISTS


def test_excluded_lists_keep_their_definition_but_not_their_members(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    klaviyo = FakeKlaviyo(pages()).install(monkeypatch)
    settings: dict[str, object] = {"api_key": KEY, "excluded_list_ids": "L0,L1"}

    report = load(
        KLAVIYO, environment(tmp_path, settings), WINDOW, ["lists", "list_members"]
    )

    assert report["lists_rows"] == LISTS
    assert report["list_members_rows"] == (LISTS - 2) * 4
    read = {p for p in klaviyo.paths() if p.endswith("/profiles")}
    assert not read & {"lists/L0/profiles", "lists/L1/profiles"}


def test_repeated_parent_fails_before_starting_member_requests(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    found = pages()
    found["lists"] = [[record("list", "L1")], [record("list", "L1")]]
    fake = FakeKlaviyo(found).install(monkeypatch)
    with pytest.raises(PipelineStepFailed, match="repeated Klaviyo membership"):
        _ = load(KLAVIYO, environment(tmp_path), WINDOW, ["list_members"])
    assert set(fake.paths()) == {"/api/lists"}
