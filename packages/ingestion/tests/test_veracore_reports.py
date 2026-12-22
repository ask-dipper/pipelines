"""VeraCore's Dynamic Reporting tables: a task, its status, then its rows."""

from datetime import UTC, date, datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit import windowed
from analytics_ingestion.kit.windowed import load
from analytics_ingestion.veracore import reports
from analytics_ingestion.veracore.source import source
from tests.conftest import ThrottledAdapter
from tests.source_environment import SETTINGS, VERACORE_CONNECTION
from tests.veracore_fakes import END, START, FakeVeraCore, environment, rows
from tests.veracore_report_fakes import STOCK, receipt

VERACORE = source(VERACORE_CONNECTION, "America/New_York")
SNAPSHOTS = ["inventory_balances", "backorders_detail"]
FIXTURE = SETTINGS[f"veracore_{VERACORE_CONNECTION}"]
NAMED = {**FIXTURE, "receipts_report": "LOL Receipts"}


@pytest.fixture(autouse=True)
def waits(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """The pauses between status checks, none of them slept."""
    slept: list[float] = []
    monkeypatch.setattr(reports.time, "sleep", slept.append)
    return slept


def test_a_report_is_started_waited_for_and_read(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, waits: list[float]
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)

    report = load(VERACORE, environment(tmp_path), (START, END), SNAPSHOTS)

    assert report["inventory_balances_rows"] == 1
    assert report["backorders_detail_rows"] == 1
    assert veracore.reports.asked == [
        {"reportName": "Inventory (By Warehouse)"},
        {
            "reportName": "Backorders Detail",
            # Every day there is, past the report's own 30.
            "filterCriteria": [
                {
                    "filterColumnName": "Order Date",
                    "startDate": "01/01/2000",
                    "endDate": "01/12/2026",
                }
            ],
        },
    ]
    # Created and Processing are waited through, though only one is documented.
    assert waits == [reports.POLL_SECONDS] * 4
    assert veracore.reports.polls == 6
    assert rows(
        tmp_path,
        "select product_id, product_warehouse_id, product_version_id, "
        "product_version_on_hand_quantity, warehouse_reorder_point "
        "from raw_veracore_oms.inventory_balances",
    ) == [("BLANKET-1", "WHEAST", "LOT-7", "30", None)]


def test_a_column_loads_from_its_alias_and_other_headings_are_dropped(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    _ = FakeVeraCore().install(throttled_adapter)

    _ = load(VERACORE, environment(tmp_path), (START, END), ["backorders_detail"])

    assert rows(
        tmp_path,
        "select order_id, product_id, stream, quantity_ordered, "
        "quantity_backordered, ship_to_city from raw_veracore_oms.backorders_detail",
    ) == [("9", "THROW-2", "Default", "2", "2", "Austin")]
    loaded = {
        str(name)
        for (name,) in rows(
            tmp_path,
            "select column_name from information_schema.columns "
            "where table_name = 'backorders_detail'",
        )
    }
    assert not {name for name in loaded if "name" in name or "address" in name}


def test_balances_keep_one_copy_per_day(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, monkeypatch: pytest.MonkeyPatch
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    env = environment(tmp_path)
    # Read one old window on two reporting days. 03:00 UTC is still the 10th.
    captures = iter(datetime(2026, 1, 11, h, tzinfo=UTC) for h in (2, 3, 6))

    def today(zone: ZoneInfo) -> date:
        return next(captures).astimezone(zone).date()

    monkeypatch.setattr(windowed, "capture_day", today)
    evening = (START, END)
    _ = load(VERACORE, env, evening, ["inventory_balances"])
    veracore.reports.held["Inventory (By Warehouse)"] = [
        {**STOCK, "Product Version On Hand Quantity": "12"}
    ]
    _ = load(VERACORE, env, evening, ["inventory_balances"])
    veracore.reports.held["Inventory (By Warehouse)"] = [
        {**STOCK, "Product Version On Hand Quantity": "9"}
    ]

    _ = load(
        VERACORE,
        env,
        evening,
        ["inventory_balances"],
    )

    # A later read of a day replaces that day's copy and no other.
    assert rows(
        tmp_path,
        "select cast(_snapshot_date as varchar), product_version_on_hand_quantity "
        "from raw_veracore_oms.inventory_balances order by 1",
    ) == [("2026-01-10", "12"), ("2026-01-11", "9")]


def test_backorders_are_replaced_by_each_read(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    env = environment(tmp_path)
    _ = load(VERACORE, env, (START, END), ["backorders_detail"])
    veracore.reports.held["Backorders Detail"] = []

    _ = load(VERACORE, env, (START, END), ["backorders_detail"])

    assert rows(
        tmp_path, "select count(*) from raw_veracore_oms.backorders_detail"
    ) == [(0,)]


def test_a_connection_can_name_another_report(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    veracore.reports.held["Stock by site"] = [STOCK, STOCK]
    settings = {**FIXTURE, "inventory_report": "Stock by site"}

    report = load(
        VERACORE, environment(tmp_path, settings), (START, END), ["inventory_balances"]
    )

    assert report["inventory_balances_rows"] == 2
    assert veracore.reports.asked == [{"reportName": "Stock by site"}]


def test_receipts_wait_for_a_report_name_and_the_table_still_exists(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)

    report = load(VERACORE, environment(tmp_path), (START, END), ["receipts"])

    assert report["receipts_rows"] == 0
    assert veracore.reports.asked == []
    assert rows(tmp_path, "select count(*) from raw_veracore_oms.receipts") == [(0,)]


def test_receipts_ask_for_the_windows_days_and_a_reread_replaces_them(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    env = environment(tmp_path, NAMED)
    window = (datetime(2026, 1, 2, 6, tzinfo=UTC), datetime(2026, 1, 3, 6, tzinfo=UTC))
    _ = load(VERACORE, env, window, ["receipts"])
    # The second receipt of 09:15 was a mistake, voided at the warehouse.
    veracore.reports.held["LOL Receipts"] = [
        receipt("BLANKET-1", "01/02/2026 09:15:00 AM", 44)
    ]

    _ = load(VERACORE, env, window, ["receipts"])

    # VeraCore filters whole days in its own zone: a day wider on each side.
    assert veracore.reports.asked[0] == {
        "reportName": "LOL Receipts",
        "filterCriteria": [
            {
                "filterColumnName": "Transaction Date & Time",
                "startDate": "01/01/2026",
                "endDate": "01/04/2026",
            }
        ],
    }
    # Rows of a time the reread lists are replaced; other days stay.
    assert rows(
        tmp_path,
        "select product_id, transaction_date_time, transaction_quantity, "
        "transaction_details from raw_veracore_oms.receipts order by 2",
    ) == [
        ("BLANKET-1", "01/02/2026 09:15:00 AM", "44", "PO 77"),
        ("BLANKET-1", "01/05/2026 02:00:00 PM", "5", "PO 77"),
    ]


@pytest.mark.parametrize(
    ("status", "message"),
    [
        ("Request Too Large", "over VeraCore's 100 MB limit"),
        ("Failed", "answered status 'Failed'"),
    ],
)
def test_a_report_that_will_not_finish_fails_the_read(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, status: str, message: str
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    veracore.reports.waits = ["Created", status]

    with pytest.raises(PipelineStepFailed, match=message):
        _ = load(VERACORE, environment(tmp_path), (START, END), ["inventory_balances"])


def test_a_report_still_running_after_the_wait_fails_the_read(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, waits: list[float]
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    veracore.reports.waits = ["Processing"] * 1000

    with pytest.raises(PipelineStepFailed, match="was not done after 900 seconds"):
        _ = load(VERACORE, environment(tmp_path), (START, END), ["inventory_balances"])
    assert sum(waits) == reports.WAIT_SECONDS


def test_a_report_without_a_required_column_fails_the_read(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    veracore.reports.held["Inventory (By Warehouse)"] = [
        {name: value for name, value in STOCK.items() if name != "Product ID"}
    ]

    with pytest.raises(PipelineStepFailed, match="has no column 'Product ID'"):
        _ = load(VERACORE, environment(tmp_path), (START, END), ["inventory_balances"])


def test_a_report_the_user_cannot_read_fails_the_read(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    _ = FakeVeraCore().install(throttled_adapter)
    settings = {**FIXTURE, "backorders_report": "Missing"}

    with pytest.raises(PipelineStepFailed, match="api/reports failed: HTTP 500"):
        _ = load(
            VERACORE,
            environment(tmp_path, settings),
            (START, END),
            ["backorders_detail"],
        )
