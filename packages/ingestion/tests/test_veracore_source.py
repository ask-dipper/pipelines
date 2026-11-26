"""VeraCore reads one window through dlt's REST source, against an offline fake."""

from datetime import timedelta
from pathlib import Path

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.windowed import load
from analytics_ingestion.veracore.source import VERACORE
from tests.conftest import ThrottledAdapter
from tests.source_environment import SETTINGS
from tests.veracore_fakes import (
    END,
    START,
    TOKEN,
    FakeVeraCore,
    canceled,
    day,
    environment,
    package,
    rows,
)

TABLES = ("warehouse_orders", "packages", "canceled_orders", "offers", "inventory")


def test_a_window_signs_in_once_and_loads_every_table(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)

    report = load(VERACORE, environment(tmp_path), (START, END))

    assert {name: report[f"{name}_rows"] for name in TABLES} == {
        "warehouse_orders": 3,
        "packages": 6,
        "canceled_orders": 1,
        "offers": 2,
        "inventory": 2,
    }
    assert veracore.logins == [
        {
            "userName": "fixture-user",
            "password": "fixture-password",
            "systemId": "FIXOMS",
        }
    ]
    assert set(veracore.headers) == {f"Bearer {TOKEN}"}
    # Bounds are UTC whole seconds, [start, end), asked an hour at a time.
    orders = veracore.asked("api/GetWarehouseOrders")
    assert len(orders) == 240
    assert orders[0] == {
        "startDate": "2026-01-01T00:00:00",
        "endDate": "2026-01-01T01:00:00",
    }
    assert orders[-1] == {
        "startDate": "2026-01-10T23:00:00",
        "endDate": "2026-01-11T00:00:00",
    }
    # Packages page until a page comes back empty, with the window under
    # the names a paged request takes.
    packages = veracore.asked("api/GetPackages")
    assert [ask["request.page"] for ask in packages] == ["1", "2", "3", "4"]
    assert {ask["request.startDate"] for ask in packages} == {"2026-01-01T00:00:00"}


def test_nested_lists_hang_off_the_root_and_times_stay_text(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    _ = FakeVeraCore().install(throttled_adapter)

    _ = load(VERACORE, environment(tmp_path), (START, END))

    assert rows(
        tmp_path,
        "select warehouse_order_id, order__order_id, facility__id, "
        "warehouse_order_utc_created_date, order__purchase_order "
        "from raw_veracore.warehouse_orders order by 1",
    ) == [
        ("501", "1", "WHEAST", "2026-01-01T12:00:00.5", None),
        ("502", "2", "WHEAST", "2026-01-02T12:00:00.5Z", None),
        ("503", "3", "WHEAST", "2026-01-03T12:00:00.5", None),
    ]
    assert rows(
        tmp_path,
        "select count(*), sum(quantity_to_ship) "
        "from raw_veracore.warehouse_orders__items",
    ) == [(3, 1 * 3)]
    assert rows(
        tmp_path,
        "select p.pick_slip_id, p.shipping__freight__actual_freight, "
        "i.shipping_unit_quantity from raw_veracore.packages p "
        "join raw_veracore.packages__items i on i._dlt_parent_id = p._dlt_id "
        "order by 1 limit 1",
    ) == [("901", pytest.approx(7.25), 1)]
    assert rows(
        tmp_path,
        "select count(*) from raw_veracore.inventory__warehouse_balances",
    ) == [(4,)]
    # Offers keep their lists as JSON in one column.
    assert rows(
        tmp_path,
        "select category_paths is not null from raw_veracore.offers limit 1",
    ) == [(True,)]


def test_declared_columns_exist_before_any_row_fills_them(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    veracore.held["api/GetCanceledOrders"] = []

    _ = load(VERACORE, environment(tmp_path), (START, END))

    columns = {
        name
        for (name,) in rows(
            tmp_path,
            "select column_name from information_schema.columns "
            "where table_name = 'canceled_orders__items'",
        )
    }
    assert {"canceled_quantity", "shipped_quantity", "id"} <= columns
    packages = {
        name
        for (name,) in rows(
            tmp_path,
            "select column_name from information_schema.columns "
            "where table_name = 'packages'",
        )
    }
    assert "utc_void_date" in packages
    # Undeclared fields, such as the ship-to name, never load.
    assert "shipping__ship_to__country" in packages
    assert "shipping__ship_to__full_name" not in packages


def test_a_reread_window_replaces_its_packages(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    env = environment(tmp_path)
    _ = load(VERACORE, env, (START, END), ["packages"])
    veracore.held["api/GetPackages"][0] = package(1, day(1), voided=True)

    _ = load(VERACORE, env, (START, END), ["packages"])

    # The void replaces package 1, and the identical boxes stay two rows.
    assert rows(
        tmp_path,
        "select count(*), count(*) filter (where void_indicator = '1'), "
        "count(*) filter (where pick_slip_id = '905'), "
        "(select count(*) from raw_veracore.packages__items) "
        "from raw_veracore.packages",
    ) == [(6, 1, 2, 6)]


def test_a_narrower_window_replaces_only_its_own_packages(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    env = environment(tmp_path)
    _ = load(VERACORE, env, (START, END), ["packages"])
    veracore.held["api/GetPackages"] = [package(2, day(2), voided=True)]

    _ = load(
        VERACORE,
        env,
        (START + timedelta(days=1), START + timedelta(days=2)),
        ["packages"],
    )

    assert rows(
        tmp_path,
        "select pick_slip_id, void_indicator from raw_veracore.packages order by 1",
    ) == [
        ("901", "0"),
        ("902", "1"),
        ("903", "0"),
        ("904", "0"),
        ("905", "0"),
        ("905", "0"),
    ]


def test_a_busy_window_is_read_an_hour_at_a_time(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    # VeraCore refuses a window holding 5,000 or more orders, which one busy
    # day can; an hour holds far fewer.
    veracore = FakeVeraCore().install(throttled_adapter)
    veracore.most = {"api/GetWarehouseOrders": 1, "api/GetCanceledOrders": 1}
    veracore.held["api/GetCanceledOrders"] = [canceled(3, day(4)), canceled(4, day(5))]
    window = (START, START + timedelta(days=5, hours=6, minutes=30))

    report = load(VERACORE, environment(tmp_path), window)

    assert (report["warehouse_orders_rows"], report["canceled_orders_rows"]) == (3, 2)
    asked = veracore.asked("api/GetCanceledOrders")
    assert len(asked) == 127
    assert asked[-1] == {
        "startDate": "2026-01-06T06:00:00",
        "endDate": "2026-01-06T06:30:00",
    }


def test_an_error_answer_fails_the_read(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    veracore.errors["api/GetCanceledOrders"] = ["Access denied"]

    with pytest.raises(PipelineStepFailed, match="Access denied"):
        _ = load(VERACORE, environment(tmp_path), (START, END), ["canceled_orders"])


def test_a_bad_host_fails_before_any_request(tmp_path: Path) -> None:
    settings = {**SETTINGS["veracore"], "host": "example.com"}

    with pytest.raises(ValueError, match=r"veracore.json host must be"):
        _ = load(VERACORE, environment(tmp_path, settings), (START, END))
