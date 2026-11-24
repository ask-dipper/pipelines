"""Loop Returns reads one window of update times and merges it on its key."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

from analytics_ingestion.kit.dagster import Load
from analytics_ingestion.kit.partitioned import WindowedSource, load
from analytics_ingestion.loop_returns import source as loop
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import raw_rows
from tests.loop_returns_fakes import SHOP_ID, FakeLoop, api_return
from tests.source_environment import LOOP_KEY, write_settings

START = datetime(2026, 7, 22, tzinfo=UTC)
END = datetime(2026, 7, 23, tzinfo=UTC)
DATABASE = "state/loop_returns/local/loop_returns.duckdb"


def windowed() -> WindowedSource:
    return WindowedSource(
        "loop_returns",
        lambda env: loop.pipeline(env, SHOP_ID),
        lambda env, start, end: loop.read(env, SHOP_ID, start, end),
        START.date(),
        asset="loop_returns_raw",
        job=Load("loop_returns_load", "loop_return_headers_raw"),
        description="Loop Returns return headers.",
        schedule=None,
    )


def rows(root: Path, sql: str) -> list[tuple[object, ...]]:
    return raw_rows(root / DATABASE, sql)


def test_a_window_reads_every_page_of_its_updates_without_personal_data(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    api = FakeLoop(
        [api_return(number, f"2026-07-22T0{number}:00:00+00:00") for number in range(5)]
        + [api_return(9, "2026-07-24T00:00:00+00:00")]
    ).install(throttled_adapter)

    report = load(windowed(), write_settings(tmp_path), START, END)

    assert report["returns_rows"] == report["dagster/row_count"] == 5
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
    assert len(api.asked) == 3
    assert set(api.keys) == {LOOP_KEY}
    assert rows(
        tmp_path,
        "select return_id, shop_id, shopify_order_id, exchange_total, refund "
        "from loop_return_headers_raw.returns order by return_id limit 1",
    ) == [("0", SHOP_ID, "12600441897332", None, Decimal("174.480000000"))]
    columns = {
        name
        for (name,) in rows(
            tmp_path,
            "select column_name from information_schema.columns "
            "where table_name = 'returns'",
        )
    }
    assert not columns & {"email", "customer", "tracking_number", "line_items"}


def test_a_return_read_again_keeps_one_row_at_its_latest_state(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    api = FakeLoop([api_return(1, "2026-07-22T01:00:00+00:00", state="open")])
    _ = api.install(throttled_adapter)
    env = write_settings(tmp_path)
    _ = load(windowed(), env, START, END)

    api.records = [
        api_return(
            1,
            "2026-07-22T01:00:00+00:00",
            state="closed",
            updated_at="2026-07-22T05:00:00+00:00",
        )
    ]
    _ = load(windowed(), env, START, END)

    assert rows(
        tmp_path, "select return_id, return_state from loop_return_headers_raw.returns"
    ) == [("1", "closed")]


def test_an_empty_window_loads_nothing(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    api = FakeLoop().install(throttled_adapter)

    report = load(windowed(), write_settings(tmp_path), START, END)

    assert report["dagster/row_count"] == 0
    assert len(api.asked) == 1


def test_each_request_waits_for_a_slow_page(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    api = FakeLoop().install(throttled_adapter)

    _ = load(windowed(), write_settings(tmp_path), START, END)

    # Loop's list endpoint can take over a minute for a full page.
    assert api.timeouts == [loop.REQUEST_TIMEOUT_SECONDS] == [180]
