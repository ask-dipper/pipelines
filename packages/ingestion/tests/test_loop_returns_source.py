"""Loop Returns reads one window of update times and merges it on its key."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from analytics_ingestion.kit.windowed import load
from analytics_ingestion.loop_returns.source import (
    REQUEST_TIMEOUT_SECONDS,
    STATES,
    windowed,
)
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import source_rows
from tests.loop_returns_fakes import SHOP_ID, FakeLoop, api_return
from tests.source_environment import LOOP_KEY, write_settings

START = datetime(2026, 7, 22, tzinfo=UTC)
END = datetime(2026, 7, 23, tzinfo=UTC)


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return source_rows(root, "loop_returns", sql)


def test_a_window_reads_every_page_of_its_updates_without_personal_data(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    api = FakeLoop(
        [api_return(number, f"2026-07-22T0{number}:00:00+00:00") for number in range(5)]
        + [api_return(9, "2026-07-24T00:00:00+00:00")]
    ).install(throttled_adapter)

    report = load(windowed(SHOP_ID), write_settings(tmp_path), (START, END))

    assert report["returns_rows"] == 5
    assert (report["window_start"], report["window_end"]) == (
        "2026-07-22T00:00:00+00:00",
        "2026-07-23T00:00:00+00:00",
    )
    # Padded by a second, since the API's bounds may be exclusive.
    assert (api.asked[0]["from"], api.asked[0]["to"]) == (
        "2026-07-21T23:59:59+00:00",
        "2026-07-23T00:00:01+00:00",
    )
    assert (api.asked[0]["paginate"], api.asked[0]["pageSize"]) == ("true", "750")
    # Two pages of closed returns, a third with the last, and one empty
    # answer for each other state.
    assert len(api.asked) == 3 + 4
    assert set(api.keys) == {LOOP_KEY}
    assert rows(
        tmp_path,
        "select return_id, shop_id, shopify_order_id, exchange_total, refund "
        "from raw_loop_returns.returns order by return_id limit 1",
    ) == [("0", SHOP_ID, "12600441897332", None, Decimal("174.480000000"))]
    columns = {
        str(name)
        for (name,) in rows(
            tmp_path,
            "select column_name from information_schema.columns "
            "where table_name = 'returns'",
        )
    }
    assert not columns & {"email", "customer", "tracking_number", "line_items"}
    # The states each request asks for are neither a column nor a table.
    assert not {name for name in columns if "state" in name} - {"return_state"}
    assert rows(
        tmp_path,
        "select table_name from information_schema.tables where table_schema = "
        "'raw_loop_returns' and table_name not like '_dlt%' order by 1",
    ) == [("returns",), ("returns__exchange_lines",), ("returns__return_lines",)]
    assert rows(
        tmp_path,
        "select sku, count(*) from raw_loop_returns.returns__return_lines group by sku",
    ) == [("SKU-1", 5)]


def test_a_return_read_again_keeps_one_row_at_its_latest_state(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    api = FakeLoop([api_return(1, "2026-07-22T01:00:00+00:00", state="open")])
    _ = api.install(throttled_adapter)
    api.records[0]["exchanges"] = [{"exchange_id": 3, "total": "5.25", "tax": "N/A"}]
    env = write_settings(tmp_path)
    _ = load(windowed(SHOP_ID), env, (START, END))
    assert rows(
        tmp_path,
        "select exchange_id, total, tax from raw_loop_returns.returns__exchange_lines",
    ) == [("3", Decimal("5.25"), None)]

    api.records = [
        api_return(
            1,
            "2026-07-22T01:00:00+00:00",
            state="closed",
            updated_at="2026-07-22T05:00:00+00:00",
        )
    ]
    _ = load(windowed(SHOP_ID), env, (START, END))

    assert rows(
        tmp_path, "select return_id, return_state from raw_loop_returns.returns"
    ) == [("1", "closed")]
    assert (
        rows(tmp_path, "select * from raw_loop_returns.returns__exchange_lines") == []
    )


def test_a_cancelled_return_leaves_its_open_state(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    # Loop cancels rather than deletes, and lists a cancelled return only
    # when asked for that state.
    api = FakeLoop([api_return(1, "2026-07-22T01:00:00+00:00", state="open")])
    _ = api.install(throttled_adapter)
    env = write_settings(tmp_path)
    _ = load(windowed(SHOP_ID), env, (START, END))

    api.records = [
        api_return(
            1,
            "2026-07-22T01:00:00+00:00",
            state="cancelled",
            updated_at="2026-07-22T05:00:00+00:00",
        ),
        api_return(2, "2026-07-22T06:00:00+00:00", state="review"),
    ]
    _ = load(windowed(SHOP_ID), env, (START, END))

    assert rows(
        tmp_path,
        "select return_id, return_state from raw_loop_returns.returns "
        "order by return_id",
    ) == [("1", "cancelled"), ("2", "review")]
    assert {query["state"] for query in api.asked} == set(STATES)


def test_an_empty_window_loads_nothing(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    api = FakeLoop().install(throttled_adapter)

    report = load(windowed(SHOP_ID), write_settings(tmp_path), (START, END))

    assert report["returns_rows"] == 0
    assert len(api.asked) == len(STATES)


def test_each_request_waits_for_a_slow_page(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    api = FakeLoop().install(throttled_adapter)

    _ = load(windowed(SHOP_ID), write_settings(tmp_path), (START, END))

    # Loop's list endpoint can take over a minute for a full page.
    assert set(api.timeouts) == {REQUEST_TIMEOUT_SECONDS} == {180}
