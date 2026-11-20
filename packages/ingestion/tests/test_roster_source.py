"""Roster loads through dlt's REST source, against an offline fake."""

from datetime import date, timedelta
from pathlib import Path

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.window import DayRequest
from analytics_ingestion.roster.source import load
from analytics_ingestion.roster.tables import TABLES
from tests.client_files import attach_only
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import coverage
from tests.roster_fakes import (
    STARTED,
    FakeRoster,
    attribution,
    day,
    environment,
    reward,
    rows,
)
from tests.source_environment import ROSTER_TOKEN

# Every fake row: the first ten days of January 2026.
HISTORY = DayRequest(date(2026, 1, 1), date(2026, 1, 10))
REWARDS = "/v2/referral-rewards"


def test_a_routine_run_loads_every_page_in_the_declared_shape(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = FakeRoster().install(throttled_adapter)
    roster.attributions = [attribution(key, day(9)) for key in range(1, 4)]

    report = load(environment(tmp_path), started=STARTED)

    # Rewards 9 and 10 changed in the three days before the run.
    assert (report["attributions_rows"], report["referral_rewards_rows"]) == (3, 2)
    assert (report["clicks_rows"], report["contacts_rows"]) == (0, 5)
    assert set(roster.headers) == {f"Bearer {ROSTER_TOKEN}"}
    # Nested fields are columns, numbers keep JSON's spelling and the one
    # list stays a list.
    assert rows(
        tmp_path,
        "select attribution_id, ambassador__email_address, order__order_id, "
        "order__external_order_id, order__total_price, new_customer, "
        "order__discount_codes::json->>1, order__cancelled_at, updated_at, "
        "_synced_at = $$2026-01-11 12:00:00+00$$ "
        "from raw_roster.attributions order by 1 limit 1",
    ) == [
        (1, "ada@example.com", "101", "5550000000001", "19.99", "true")
        + ("B", None, "2026-01-09T00:00:00.000Z", True)
    ]
    assert rows(
        tmp_path,
        "select contact_id, program__program_name, shipping_address__city, "
        "magic_code, life_time_points from raw_roster.contacts order by 1 limit 1",
    ) == [(1, "Ambassadors", "Provo", None, "120")]
    # Undeclared fields are dropped and no list becomes a table of its own.
    assert {
        name
        for (name,) in rows(
            tmp_path,
            "select table_name from information_schema.tables "
            "where table_schema = 'raw_roster' and table_name not like '_dlt%'",
        )
    } == {table.name for table in TABLES} | {"deletions"}
    assert coverage(tmp_path / "state/roster/local/roster.duckdb") == {
        "roster": STARTED
    }


def test_the_first_run_starts_three_days_before_it_began(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = FakeRoster().install(throttled_adapter)

    _ = load(environment(tmp_path), started=STARTED)

    [first, *_] = roster.asked(REWARDS)
    # Roster times out without an upper bound, and recent rewards are slow.
    assert (first["updatedAtMin"], first["updatedAtMax"], first["pageSize"]) == (
        "2026-01-08T12:00:00.000Z",
        "2026-01-11T12:00:00.000Z",
        "50",
    )
    assert roster.asked("/v2/clicks")[0]["createdAtMin"] == "2026-01-08T12:00:00.000Z"
    assert rows(
        tmp_path, "select referral_reward_id from raw_roster.referral_rewards"
    ) == [(9,), (10,)]


def test_a_routine_run_rereads_three_days_before_the_newest_row_and_merges(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    env = environment(tmp_path)
    roster = FakeRoster().install(throttled_adapter)
    _ = load(env, started=STARTED)
    roster.rewards[8] = reward(9, day(13), status="approved")
    roster.rewards.append(reward(11, day(14)))
    roster.requests.clear()

    _ = load(env, started=STARTED + timedelta(days=4))

    # Three days before the newest row, 2026-01-10, is before the first run
    # started, and no run reads from before that.
    assert roster.asked(REWARDS)[0]["updatedAtMin"] == "2026-01-08T12:00:00.000Z"
    assert rows(
        tmp_path,
        "select referral_reward_id, status, _synced_at > $$2026-01-12 00:00:00+00$$ "
        "from raw_roster.referral_rewards order by 1",
    ) == [(9, "approved", True), (10, "pending", True), (11, "pending", True)]

    # Nothing changed for a month: the next run still starts three days
    # before the newest row loaded, not three days before the run.
    roster.requests.clear()
    _ = load(env, started=STARTED + timedelta(days=30))

    assert roster.asked(REWARDS)[0]["updatedAtMin"].startswith("2026-01-11T00:00:00")
    assert rows(tmp_path, "select count(*) from raw_roster.referral_rewards") == [(3,)]


def test_requested_days_load_only_those_days_and_keep_the_cursor(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    env = environment(tmp_path)
    roster = FakeRoster().install(throttled_adapter)
    _ = load(env, started=STARTED)
    roster.rewards.append(reward(11, day(14)))
    _ = load(env, started=STARTED + timedelta(days=4))
    roster.requests.clear()
    started = STARTED + timedelta(days=5)

    report = load(env, DayRequest(date(2026, 1, 2), date(2026, 1, 4)), started)

    [first, *_] = roster.asked(REWARDS)
    assert (first["updatedAtMin"], first["updatedAtMax"], first["pageSize"]) == (
        "2026-01-02T00:00:00.000Z",
        "2026-01-05T00:00:00.000Z",
        "250",
    )
    assert (report["window_start"], report["window_end"]) == (
        "2026-01-02T00:00:00.000Z",
        "2026-01-05T00:00:00.000Z",
    )
    assert report["referral_rewards_rows"] == 3
    # Contacts have no dates, so only a routine run reads them.
    assert roster.asked("/v2/contacts") == []
    assert rows(
        tmp_path,
        "select referral_reward_id from raw_roster.referral_rewards "
        "where referral_reward_id < 9 order by 1",
    ) == [(2,), (3,), (4,)]

    # The next routine run starts from the newest row a routine run loaded,
    # 2026-01-14, not from the days just requested.
    roster.requests.clear()
    _ = load(env, started=started + timedelta(days=1))
    assert roster.asked(REWARDS)[0]["updatedAtMin"].startswith("2026-01-11T00:00:00")


def test_requested_days_publish_no_coverage_and_end_when_the_run_began(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = FakeRoster().install(throttled_adapter)

    report = load(environment(tmp_path), DayRequest(date(2026, 1, 9)), STARTED)

    assert report["window_end"] == "2026-01-11T12:00:00.000Z"
    assert roster.asked(REWARDS)[0]["updatedAtMax"] == "2026-01-11T12:00:00.000Z"
    assert coverage(tmp_path / "state/roster/local/roster.duckdb") == {}
    with pytest.raises(ValueError, match="start 2026-01-12 must be before"):
        _ = load(environment(tmp_path), DayRequest(date(2026, 1, 12)), STARTED)


@pytest.mark.parametrize(
    ("request_", "sizes"),
    [(HISTORY, ["250", "50", "10"]), (None, ["50", "10"])],
    ids=["requested", "routine"],
)
def test_a_timed_out_read_is_repeated_with_smaller_reward_pages(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    request_: DayRequest | None,
    sizes: list[str],
) -> None:
    roster = FakeRoster().install(throttled_adapter)
    roster.slow_rewards = 10

    report = load(environment(tmp_path), request_, STARTED)

    asked = [params["pageSize"] for params in roster.asked(REWARDS)]
    assert list(dict.fromkeys(asked)) == sizes
    assert report["referral_rewards_rows"] == (10 if request_ else 2)


def test_a_timeout_at_the_smallest_page_fails_the_run(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = FakeRoster().install(throttled_adapter)
    roster.slow_rewards = 5

    with pytest.raises(PipelineStepFailed):
        _ = load(environment(tmp_path), started=STARTED)

    assert coverage(tmp_path / "state/roster/local/roster.duckdb") == {}


def test_a_refused_request_fails_without_smaller_pages_and_loads_nothing(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    env = environment(tmp_path)
    roster = FakeRoster().install(throttled_adapter)
    _ = load(env, started=STARTED)
    roster.requests.clear()
    roster.failures[REWARDS] = [401]
    roster.rewards.append(reward(11, day(11)))

    with pytest.raises(PipelineStepFailed):
        _ = load(env, started=STARTED + timedelta(days=1))

    assert {params["pageSize"] for params in roster.asked(REWARDS)} == {"50"}
    assert rows(
        tmp_path, "select referral_reward_id from raw_roster.referral_rewards"
    ) == [(9,), (10,)]


def test_a_short_contacts_read_keeps_the_contacts_already_loaded(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    env = environment(tmp_path)
    roster = FakeRoster().install(throttled_adapter)
    _ = load(env, started=STARTED)
    # Roster answers successfully with only the first two contacts.
    del roster.contacts[2:]

    _ = load(env, started=STARTED + timedelta(days=1))

    assert rows(tmp_path, "select count(*) from raw_roster.contacts") == [(5,)]


def test_an_empty_account_still_creates_every_table(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = FakeRoster().install(throttled_adapter)
    roster.rewards, roster.attributions, roster.clicks, roster.contacts = [], [], [], []

    _ = load(environment(tmp_path), started=STARTED)

    for table in (
        "attributions",
        "referral_rewards",
        "clicks",
        "contacts",
        "deletions",
    ):
        assert rows(tmp_path, f"select count(*) from raw_roster.{table}") == [(0,)]


def test_a_record_without_its_key_fails_the_run(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = FakeRoster().install(throttled_adapter)
    del roster.contacts[0]["contactId"]

    with pytest.raises(PipelineStepFailed, match="without contactId"):
        _ = load(environment(tmp_path), started=STARTED)


@pytest.mark.parametrize("settings", [{}, {"api_token": ""}, {"token": "x"}])
def test_settings_are_checked_before_any_request(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, settings: dict[str, object]
) -> None:
    roster = FakeRoster().install(throttled_adapter)
    with pytest.raises(ValueError, match="roster.json"):
        _ = load(environment(tmp_path, settings), started=STARTED)
    assert not roster.requests


def test_every_table_and_column_is_described(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    _ = FakeRoster().install(throttled_adapter)
    _ = load(environment(tmp_path), started=STARTED)
    schema = attach_only(tmp_path / "state/roster/local").default_schema
    tables = [name for name in schema.tables if not name.startswith("_dlt")]
    assert set(tables) == {table.name for table in TABLES} | {"deletions"}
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
