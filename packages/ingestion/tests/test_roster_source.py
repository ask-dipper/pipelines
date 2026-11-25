"""Roster reads one window through dlt's REST source, against an offline fake."""

from datetime import timedelta
from pathlib import Path

import duckdb
import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.windowed import load
from analytics_ingestion.roster.source import ROSTER
from tests.client_files import attach_only
from tests.conftest import ThrottledAdapter
from tests.roster_fakes import (
    END,
    START,
    FakeRoster,
    attribution,
    contact,
    day,
    deleted,
    environment,
    reward,
    rows,
)
from tests.source_environment import ROSTER_TOKEN

REWARDS = "/v2/referral-rewards"
TABLES = {"attributions", "referral_rewards", "clicks", "contacts", "delete_events"}


def test_a_window_loads_every_page_in_the_declared_shape(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = FakeRoster().install(throttled_adapter)

    report = load(ROSTER, environment(tmp_path), (START, END))

    assert {name: report[f"{name}_rows"] for name in TABLES} == {
        "attributions": 3,
        "referral_rewards": 10,
        "clicks": 3,
        "contacts": 5,
        "delete_events": 1,
    }
    assert set(roster.headers) == {f"Bearer {ROSTER_TOKEN}"}
    # Nested fields are columns, numbers keep JSON's spelling and the one
    # list stays a list.
    assert rows(
        tmp_path,
        "select attribution_id, ambassador__email_address, order__order_id, "
        "order__external_order_id, order__total_price, new_customer, "
        "order__discount_codes::json->>1, order__cancelled_at, updated_at, "
        "_synced_at is not null from raw_roster.attributions order by 1 limit 1",
    ) == [
        (1, "ada@example.com", "101", "5550000000001", "19.99", "true")
        + ("B", None, "2026-01-01T00:00:00.000Z", True)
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
    } == TABLES


def test_dated_tables_ask_roster_for_the_window_and_contacts_for_everything(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = FakeRoster().install(throttled_adapter)
    start = START + timedelta(days=8)

    report = load(ROSTER, environment(tmp_path), (start, END))

    [first, *_] = roster.asked(REWARDS)
    # Recent rewards are slow, so pages are small.
    assert (first["updatedAtMin"], first["updatedAtMax"], first["pageSize"]) == (
        "2026-01-09T00:00:00.000Z",
        "2026-01-11T00:00:00.000Z",
        "10",
    )
    assert roster.asked("/v2/clicks")[0]["createdAtMin"] == "2026-01-09T00:00:00.000Z"
    assert roster.asked("/v2/attributions")[0]["pageSize"] == "5000"
    assert "updatedAtMin" not in roster.asked("/v2/contacts")[0]
    assert (report["referral_rewards_rows"], report["contacts_rows"]) == (2, 5)


def test_a_window_read_again_keeps_one_row_at_its_latest_state(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    env = environment(tmp_path)
    roster = FakeRoster().install(throttled_adapter)
    _ = load(ROSTER, env, (START, END))
    roster.rewards[8] = reward(9, day(10), status="approved")

    _ = load(ROSTER, env, (START + timedelta(days=9), END))

    assert rows(
        tmp_path,
        "select count(*), count(*) filter (where status = 'approved') "
        "from raw_roster.referral_rewards",
    ) == [(10, 1)]


def test_delete_events_walk_back_through_a_feed_that_ignores_the_page(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = FakeRoster().install(throttled_adapter)
    # 120 deletes on 2026-01-05, a second apart, and one the day after.
    roster.events = [
        deleted(key, 500 + key, f"2026-01-05T00:{key // 60:02d}:{key % 60:02d}.000Z")
        for key in range(120)
    ] + [deleted(200, 9, day(7), kind="referralReward")]
    window = (START + timedelta(days=4), START + timedelta(days=5))

    report = load(ROSTER, environment(tmp_path), window, ["delete_events"])

    asked = roster.asked("/v2/events")
    # Each request ends at the oldest delete the last one returned.
    assert [params["createdAtMax"] for params in asked] == [
        "2026-01-06T00:00:00.000Z",
        "2026-01-05T00:01:10.000Z",
        "2026-01-05T00:00:21.000Z",
    ]
    assert {params["createdAtMin"] for params in asked} == {"2026-01-05T00:00:00.000Z"}
    assert report["delete_events_rows"] == 122  # Two boundary events, read twice.
    assert rows(
        tmp_path,
        "select count(*), min(subject_id), max(subject_id), "
        "count(distinct subject_type) from raw_roster.delete_events",
    ) == [(120, 500, 619, 1)]
    # The deleted row each event carries is not loaded.
    assert {
        name
        for (name,) in rows(
            tmp_path,
            "select column_name from information_schema.columns "
            "where table_name = 'delete_events' and column_name not like '_dlt%'",
        )
    } == {
        "event_id",
        "subject_type",
        "subject_id",
        "message",
        "created_at",
        "_synced_at",
    }


def test_a_dataset_from_before_the_move_still_loads(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    """Before the source moved to windows, a reread kept confirmed deletions in
    a ``deletions`` table of its own shape; it stays, and nothing writes it."""
    env = environment(tmp_path)
    database = tmp_path / "state/roster/local/roster.duckdb"
    database.parent.mkdir(parents=True)
    with duckdb.connect(str(database)) as db:
        _ = db.execute(
            "create schema raw_roster; create table raw_roster.deletions "
            "(table_name varchar not null, row_key bigint not null, "
            "confirmed_at timestamptz not null)"
        )
    _ = FakeRoster().install(throttled_adapter)

    report = load(ROSTER, env, (START, END))

    assert report["delete_events_rows"] == 1
    assert rows(tmp_path, "select count(*) from raw_roster.deletions") == [(0,)]


def test_only_the_tables_asked_for_are_read(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = FakeRoster().install(throttled_adapter)

    report = load(ROSTER, environment(tmp_path), (START, END), ["clicks"])

    assert {path for path, _ in roster.requests} == {"/v2/clicks"}
    assert report["clicks_rows"] == 3
    assert "contacts_rows" not in report


def test_contacts_are_a_snapshot_that_drops_a_contact_roster_no_longer_has(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    env = environment(tmp_path)
    roster = FakeRoster().install(throttled_adapter)
    _ = load(ROSTER, env, (START, END))
    roster.contacts = [contact(2), contact(6)]

    _ = load(ROSTER, env, (START, END), ["contacts"])

    assert rows(tmp_path, "select contact_id from raw_roster.contacts order by 1") == [
        (2,),
        (6,),
    ]


def test_an_empty_window_loads_nothing(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = FakeRoster().install(throttled_adapter)
    roster.rewards, roster.attributions, roster.clicks, roster.contacts = [], [], [], []
    roster.events = []

    report = load(ROSTER, environment(tmp_path), (START, END))

    assert [report[f"{name}_rows"] for name in sorted(TABLES)] == [0] * 5
    assert {path for path, _ in roster.requests} == {
        "/v2/attributions",
        "/v2/referral-rewards",
        "/v2/clicks",
        "/v2/contacts",
        "/v2/events",
    }


def test_a_refused_request_fails_the_window_and_loads_nothing(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    env = environment(tmp_path)
    roster = FakeRoster().install(throttled_adapter)
    _ = load(ROSTER, env, (START, END))
    roster.failures[REWARDS] = [401]
    roster.attributions.append(attribution(4, day(10)))

    with pytest.raises(PipelineStepFailed):
        _ = load(ROSTER, env, (START, END))

    assert rows(tmp_path, "select count(*) from raw_roster.attributions") == [(3,)]


def test_a_record_without_its_key_fails_the_window(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    roster = FakeRoster().install(throttled_adapter)
    del roster.contacts[0]["contactId"]

    with pytest.raises(PipelineStepFailed, match="without contactId"):
        _ = load(ROSTER, environment(tmp_path), (START, END))


@pytest.mark.parametrize("settings", [{}, {"api_token": ""}, {"token": "x"}])
def test_settings_are_checked_before_any_request(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, settings: dict[str, object]
) -> None:
    roster = FakeRoster().install(throttled_adapter)
    with pytest.raises(ValueError, match="roster.json"):
        _ = load(ROSTER, environment(tmp_path, settings), (START, END))
    assert not roster.requests


def test_every_table_and_column_is_described(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    _ = FakeRoster().install(throttled_adapter)
    _ = load(ROSTER, environment(tmp_path), (START, END))
    schema = attach_only(tmp_path / "state/roster/local").default_schema
    tables = [name for name in schema.tables if not name.startswith("_dlt")]
    assert set(tables) == TABLES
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


def test_the_manifest_declares_three_dated_tables_and_a_contacts_snapshot() -> None:
    assert {
        (table.name, table.primary_key, table.window_field) for table in ROSTER.tables
    } == {
        ("attributions", ("attribution_id",), "updated_at"),
        ("referral_rewards", ("referral_reward_id",), "updated_at"),
        ("clicks", ("click_id",), "created_at"),
        ("contacts", ("contact_id",), None),
        ("delete_events", ("event_id",), "created_at"),
    }
