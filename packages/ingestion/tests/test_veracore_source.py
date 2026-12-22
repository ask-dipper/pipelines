"""VeraCore reads one window through dlt's REST source, against an offline fake."""

from datetime import timedelta
from pathlib import Path

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.windowed import load
from analytics_ingestion.veracore import reports
from analytics_ingestion.veracore.source import source
from tests.conftest import ThrottledAdapter
from tests.source_environment import SETTINGS, VERACORE_CONNECTION
from tests.veracore_fakes import (
    END,
    START,
    TOKEN,
    TOO_MANY,
    FakeVeraCore,
    canceled,
    day,
    environment,
    package,
    rows,
)

HOUR = timedelta(hours=1)
VERACORE = source(VERACORE_CONNECTION, "UTC")
TABLES = ("warehouse_orders", "packages", "canceled_orders", "offers", "inventory")
ALL = (*TABLES, "orders", "inventory_balances", "backorders_detail", "receipts")


def test_a_window_signs_in_once_and_loads_every_table(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)

    waits: list[float] = []
    monkeypatch.setattr(reports.time, "sleep", waits.append)

    report = load(VERACORE, environment(tmp_path), (START, END))

    assert {name: report[f"{name}_rows"] for name in ALL} == {
        "warehouse_orders": 3,
        "packages": 6,
        "canceled_orders": 1,
        "offers": 2,
        "inventory": 2,
        "orders": 3,
        "inventory_balances": 1,
        "backorders_detail": 1,
        "receipts": 0,
    }
    assert veracore.logins == [
        {
            "userName": "fixture-user",
            "password": "fixture-password",
            "systemId": "FIXOMS",
        }
    ]
    assert set(veracore.headers) == {f"Bearer {TOKEN}"}
    # Bounds are UTC whole seconds, [start, end), asked in one request
    # while the window holds fewer orders than VeraCore's cap.
    assert veracore.asked("api/GetWarehouseOrders") == [
        {"startDate": "2026-01-01T00:00:00", "endDate": "2026-01-11T00:00:00"}
    ]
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
        "from raw_veracore_oms.warehouse_orders order by 1",
    ) == [
        ("501", "1", "WHEAST", "2026-01-01T12:00:00.5", None),
        ("502", "2", "WHEAST", "2026-01-02T12:00:00.5Z", None),
        ("503", "3", "WHEAST", "2026-01-03T12:00:00.5", None),
    ]
    assert rows(
        tmp_path,
        "select count(*), sum(quantity_to_ship) "
        "from raw_veracore_oms.warehouse_orders__items",
    ) == [(3, 1 * 3)]
    assert rows(
        tmp_path,
        "select p.pick_slip_id, p.shipping__freight__actual_freight, "
        "i.shipping_unit_quantity from raw_veracore_oms.packages p "
        "join raw_veracore_oms.packages__items i on i._dlt_parent_id = p._dlt_id "
        "order by 1 limit 1",
    ) == [("901", pytest.approx(7.25), 1)]
    assert rows(
        tmp_path,
        "select count(*) from raw_veracore_oms.inventory__warehouse_balances",
    ) == [(4,)]
    # Offers keep their lists as JSON in one column.
    assert rows(
        tmp_path,
        "select category_paths is not null from raw_veracore_oms.offers limit 1",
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
        "(select count(*) from raw_veracore_oms.packages__items) "
        "from raw_veracore_oms.packages",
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
        "select pick_slip_id, void_indicator from raw_veracore_oms.packages order by 1",
    ) == [
        ("901", "0"),
        ("902", "1"),
        ("903", "0"),
        ("904", "0"),
        ("905", "0"),
        ("905", "0"),
    ]


def test_a_window_over_the_cap_is_halved_until_each_half_fits(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    # VeraCore refuses a range holding 5,000 or more orders, which one busy
    # day, or even one busy hour, can. Here the cap is one order.
    veracore = FakeVeraCore().install(throttled_adapter)
    veracore.most = {"api/GetWarehouseOrders": 1, "api/GetCanceledOrders": 1}
    veracore.held["api/GetCanceledOrders"] = [
        canceled(key, f"2026-01-01T00:{minute}:00")
        for key, minute in ((3, 10), (4, 20), (5, 40))
    ]

    report = load(VERACORE, environment(tmp_path), (START, START + HOUR))

    assert report["canceled_orders_rows"] == 3
    # Each refused range is asked again as two halves, earlier half first.
    assert [
        (ask["startDate"][11:16], ask["endDate"][11:16])
        for ask in veracore.asked("api/GetCanceledOrders")
    ] == [
        ("00:00", "01:00"),
        ("00:00", "00:30"),
        ("00:00", "00:15"),
        ("00:15", "00:30"),
        ("00:30", "01:00"),
    ]


def test_orders_too_many_for_one_second_fail_the_read(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    # Bounds are whole seconds, so a second is as small as a range gets.
    veracore = FakeVeraCore().install(throttled_adapter)
    veracore.most = {"api/GetCanceledOrders": 1}
    veracore.held["api/GetCanceledOrders"] = [
        canceled(key, "2026-01-01T00:10:00") for key in (3, 4)
    ]

    with pytest.raises(PipelineStepFailed, match=r"5000\+ orders"):
        _ = load(
            VERACORE,
            environment(tmp_path),
            (START, START + HOUR),
            ["canceled_orders"],
        )
    assert veracore.asked("api/GetCanceledOrders")[-1] == {
        "startDate": "2026-01-01T00:10:00",
        "endDate": "2026-01-01T00:10:01",
    }


def test_the_cap_fails_a_paged_list_rather_than_loading_nothing(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    veracore.errors["api/GetPackages"] = [TOO_MANY]

    with pytest.raises(PipelineStepFailed, match=r"5000\+ orders"):
        _ = load(VERACORE, environment(tmp_path), (START, END), ["packages"])


def test_an_error_answer_fails_the_read(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    veracore.errors["api/GetCanceledOrders"] = ["Access denied"]

    with pytest.raises(PipelineStepFailed, match="Access denied"):
        _ = load(VERACORE, environment(tmp_path), (START, END), ["canceled_orders"])


def test_a_bad_host_fails_before_any_request(tmp_path: Path) -> None:
    settings = {**SETTINGS[f"veracore_{VERACORE_CONNECTION}"], "host": "example.com"}

    with pytest.raises(ValueError, match=r"veracore_oms.json host must be"):
        _ = load(VERACORE, environment(tmp_path, settings), (START, END))


def test_null_packages_is_a_terminal_page_but_missing_is_not(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    api = FakeVeraCore().install(throttled_adapter)
    env = environment(tmp_path)
    api.errors["api/GetPackages"] = [(200, '{"ShippingUnits":null}'), (200, "{}")]
    report = load(VERACORE, env, (START, END), ["packages"])
    assert report["packages_rows"] == 0
    with pytest.raises(PipelineStepFailed, match="malformed ShippingUnits"):
        _ = load(VERACORE, env, (START, END), ["packages"])
