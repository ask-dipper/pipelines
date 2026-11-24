"""A Roster reread records only the deletions Roster confirms by id."""

from datetime import date, timedelta
from pathlib import Path

import pytest
import requests

from analytics_ingestion.kit.window import DayRequest
from analytics_ingestion.roster.reread import reread
from analytics_ingestion.roster.source import load
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import coverage
from tests.roster_fakes import (
    STARTED,
    FakeRoster,
    environment,
    live_rewards,
    rows,
)

HISTORY = DayRequest(date(2026, 1, 1), date(2026, 1, 10))
REWARDS = "/v2/referral-rewards"
LATER = STARTED + timedelta(hours=1)


def loaded(tmp_path: Path, throttled_adapter: ThrottledAdapter) -> FakeRoster:
    """A fake Roster whose ten rewards are all in raw."""
    roster = FakeRoster().install(throttled_adapter)
    _ = load(environment(tmp_path), HISTORY, STARTED)
    roster.requests.clear()
    return roster


def test_a_reread_records_the_rows_roster_confirms_are_gone(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = loaded(tmp_path, throttled_adapter)
    del roster.rewards[4]  # Roster deletes reward 5.

    report = reread(environment(tmp_path), 120, LATER)

    assert (report["referral_rewards_deleted"], report["attributions_deleted"]) == (
        1,
        0,
    )
    assert rows(
        tmp_path,
        "select table_name, row_key, confirmed_at = $$2026-01-11 13:00:00+00$$ "
        "from raw_roster.deletions",
    ) == [("referral_rewards", 5, True)]
    # The row stays in raw; a reader leaves it out.
    assert rows(tmp_path, "select count(*) from raw_roster.referral_rewards") == [(10,)]
    assert live_rewards(tmp_path) == [1, 2, 3, 4, 6, 7, 8, 9, 10]


def test_a_reread_reads_history_in_windows_then_the_recent_days(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = loaded(tmp_path, throttled_adapter)

    report = reread(environment(tmp_path), 120, LATER)

    starts = list(
        dict.fromkeys(params["updatedAtMin"] for params in roster.asked(REWARDS))
    )
    # 119 days of history in windows of 30, then the routine read.
    assert report["windows"] == 4
    assert starts == [
        "2025-09-13T13:00:00.000Z",
        "2025-10-13T13:00:00.000Z",
        "2025-11-12T13:00:00.000Z",
        "2025-12-12T13:00:00.000Z",
        "2026-01-08T13:00:00.000Z",
    ]
    assert roster.asked(REWARDS)[-1]["updatedAtMax"] == "2026-01-11T13:00:00.000Z"
    # Only attributions and rewards are reread, and it claims no coverage.
    assert roster.asked("/v2/clicks") == roster.asked("/v2/contacts") == []
    assert coverage(tmp_path / "state/roster/local/roster.duckdb") == {}


def test_a_row_the_reread_skipped_is_looked_up_before_it_counts_as_deleted(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = loaded(tmp_path, throttled_adapter)
    del roster.rewards[4]  # Roster deletes reward 5.
    roster.skipped = {7}  # The list misses reward 7, which still exists.
    roster.rewards[5]["status"] = "approved"  # Reward 7, after the delete.

    report = reread(environment(tmp_path), 120, LATER)

    assert (
        report["referral_rewards_restored"],
        report["referral_rewards_deleted"],
    ) == (
        1,
        1,
    )
    assert rows(tmp_path, "select row_key from raw_roster.deletions") == [(5,)]
    assert rows(
        tmp_path,
        "select status, order_details__order_subtotal "
        "from raw_roster.referral_rewards where referral_reward_id = 7",
    ) == [("approved", "52.5")]
    assert live_rewards(tmp_path) == [1, 2, 3, 4, 6, 7, 8, 9, 10]


def test_a_reread_only_judges_the_days_it_covers(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = loaded(tmp_path, throttled_adapter)
    del roster.rewards[1]  # Reward 2, updated 2026-01-02.
    del roster.rewards[7]  # Reward 9, updated 2026-01-09.

    _ = reread(environment(tmp_path), 5, LATER)

    assert rows(tmp_path, "select row_key from raw_roster.deletions") == [(9,)]


def test_a_deletion_stays_after_it_ages_out_of_later_rereads(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = loaded(tmp_path, throttled_adapter)
    del roster.rewards[4]
    _ = reread(environment(tmp_path), 120, LATER)

    # A later, shorter reread covers only days after reward 5's.
    _ = reread(environment(tmp_path), 2, LATER + timedelta(days=1))

    assert 5 not in live_rewards(tmp_path)


def test_a_deleted_row_roster_returns_again_is_live_again(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = loaded(tmp_path, throttled_adapter)
    removed = roster.rewards.pop(4)
    _ = reread(environment(tmp_path), 120, LATER)
    assert 5 not in live_rewards(tmp_path)

    roster.rewards.insert(4, removed)
    _ = reread(environment(tmp_path), 120, LATER + timedelta(days=1))

    assert 5 in live_rewards(tmp_path)


def test_a_lookup_roster_refuses_fails_the_reread_and_records_nothing(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = loaded(tmp_path, throttled_adapter)
    del roster.rewards[4]
    roster.failures[f"{REWARDS}/5"] = [401]

    with pytest.raises(requests.HTTPError, match="401"):
        _ = reread(environment(tmp_path), 120, LATER)

    assert rows(tmp_path, "select count(*) from raw_roster.deletions") == [(0,)]


def test_a_reread_needs_at_least_one_day(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = FakeRoster().install(throttled_adapter)
    with pytest.raises(ValueError, match="days must be at least 1"):
        _ = reread(environment(tmp_path), 0, LATER)
    assert not roster.requests
