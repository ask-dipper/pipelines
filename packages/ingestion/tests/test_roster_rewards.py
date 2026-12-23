"""A repeated ID can hide a different reward even on a full page."""

from datetime import timedelta
from math import ceil

import pytest

from analytics_ingestion.roster.rewards import RosterRewardShortfall, reward_records
from tests.roster_fakes import END, START, day, reward


def page(size: int, index: int, total: int, overlap: bool) -> object:
    keys = list(range(1, total + 1))
    if overlap:
        keys[500] = 500
    rows = [reward(key, day(2)) for key in keys[(index - 1) * size : index * size]]
    return {
        "success": True,
        "result": {
            "data": rows,
            "pagination": {
                "pageIndex": index,
                "pageSize": size,
                "totalRecords": total,
                "totalPages": ceil(total / size),
            },
        },
    }


@pytest.mark.parametrize("permanent", [False, True])
def test_repeat_at_a_shared_250_and_100_boundary(permanent: bool) -> None:
    calls: list[int] = []

    def fetch(params: dict[str, str | int]) -> object:
        size = int(params["pageSize"])
        calls.append(size)
        return page(size, int(params["pageIndex"]), 600, permanent or 500 % size == 0)

    found = reward_records(fetch, START, END, 250)
    if permanent:
        with pytest.raises(RosterRewardShortfall, match="expected 600"):
            _ = next(found)
    else:
        assert {r["referralRewardId"] for r in found} == set(range(1, 601))
        assert len(calls) == 4
    assert calls[:3] == [250] * 3
    assert len(calls) <= 9


def test_changed_total_restarts_without_mixing_the_two_reads() -> None:
    totals = iter([501, 502, 502, 502, 502])

    def fetch(params: dict[str, str | int]) -> object:
        return page(
            int(params["pageSize"]), int(params["pageIndex"]), next(totals), False
        )

    assert len(list(reward_records(fetch, START, END, 250))) == 502


def test_a_window_starting_inside_a_millisecond_keeps_its_rewards() -> None:
    """Roster filters by whole milliseconds, so it answers the whole of the
    millisecond a window starts in."""
    start = START + timedelta(microseconds=500)

    def fetch(params: dict[str, str | int]) -> object:
        pagination = {"pageIndex": 1, "pageSize": 250, "totalRecords": 1}
        return {
            "success": True,
            "result": {
                "data": [reward(1, str(params["updatedAtMin"]))],
                "pagination": {**pagination, "totalPages": 1},
            },
        }

    assert len(list(reward_records(fetch, start, END, 250))) == 1
