"""VeraCore's order list: unprocessed orders first, then the window's."""

from datetime import timedelta
from pathlib import Path
from typing import cast

import pytest
from dlt.extract.source import DltSource
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.windowed import load
from analytics_ingestion.veracore.orders import products
from analytics_ingestion.veracore.source import source
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import coverage, raw_file
from tests.source_environment import SETTINGS, VERACORE_CONNECTION, write_settings
from tests.veracore_fakes import (
    END,
    START,
    FakeVeraCore,
    day,
    environment,
    oms_order,
    rows,
)

VERACORE = source(VERACORE_CONNECTION, "UTC")
TIMEOUT = "An unexpected error occurred: Execution Timeout Expired."
LOW = "request.streamAssignedUTCStartDate"
HIGH = "request.streamAssignedUTCEndDate"


def test_orders_are_the_unprocessed_ones_and_the_windows(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)

    report = load(VERACORE, environment(tmp_path), (START, END), ["orders"])

    assert report["orders_rows"] == 3
    # No window lists an order without a stream, so those are asked first.
    assert veracore.asked("api/Orders") == [
        {"request.status": "Unprocessed"},
        {
            "request.status": "All",
            LOW: "2026-01-01T00:00:00",
            HIGH: "2026-01-11T00:00:00",
        },
    ]
    assert rows(
        tmp_path,
        "select id, current_order_status, order_classification__campaign_id, "
        "order_classification__order_processing_stream "
        "from raw_veracore_oms.orders order by 1",
    ) == [
        ("1", "Complete", "BFCM", "Default"),
        ("2", "Complete", "BFCM", "Default"),
        ("9", "Unprocessed", "BFCM", None),
    ]


def test_a_kit_lists_its_products_and_a_plain_offer_is_its_own(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    _ = FakeVeraCore().install(throttled_adapter)

    _ = load(VERACORE, environment(tmp_path), (START, END), ["orders"])

    assert rows(
        tmp_path,
        "select o.id, p.offer_id, p.product_id, p.quantity_ordered, "
        "p.requested_freight_code, p.ship_to_city, p.shipment_number "
        "from raw_veracore_oms.orders o join raw_veracore_oms.orders__products p "
        "on p._dlt_parent_id = o._dlt_id order by 1, 3",
    ) == [
        ("1", "BLANKET-1", "BLANKET-1", 1, "U11", "Austin", 1),
        ("2", "BUNDLE-9", "BLANKET-1", 1, "U11", "Austin", 1),
        ("2", "BUNDLE-9", "PILLOW-3", 2, "U11", "Austin", 1),
        ("9", "BLANKET-1", "BLANKET-1", 1, "U11", "Austin", 1),
    ]
    loaded = {
        str(name)
        for (name,) in rows(
            tmp_path,
            "select column_name from information_schema.columns "
            "where table_name in ('orders', 'orders__products')",
        )
    }
    # Names, emails and comments never load.
    assert not {name for name in loaded if "name" in name or "email" in name}
    assert "comments" not in loaded


def test_multi_box_repeats_do_not_multiply_partial_cancellations() -> None:
    unit = {
        "Items": [{"ID": "A", "QuantityOrdered": 2}, {"ID": "B", "QuantityOrdered": 0}]
    }
    shipment = {"ShippingUnits": [unit, unit], "ShipTo": {"City": "Austin"}}
    other = {**shipment, "ShipTo": {"City": "Denver"}}
    order: dict[str, object] = {
        "CurrentOrderStatus": "Canceled",
        "Shipments": [shipment, {**shipment, "ShippingUnits": [unit]}, shipment, other],
    }
    assert [(p["ship_to_city"], p["quantity_ordered"]) for p in products(order)] == [
        ("Austin", 2),
        ("Austin", 0),
        ("Denver", 2),
        ("Denver", 0),
    ]


def test_an_order_processed_later_replaces_its_unprocessed_row(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    env = environment(tmp_path)
    _ = load(VERACORE, env, (START, END), ["orders"])
    veracore.held["api/Orders"][2] = oms_order(9, "Processed", kit=True)
    veracore.assigned["9"] = day(3)

    _ = load(VERACORE, env, (START, END), ["orders"])

    assert rows(
        tmp_path,
        "select current_order_status, (select count(*) from "
        "raw_veracore_oms.orders__products p where p._dlt_parent_id = o._dlt_id), "
        "(select count(*) from raw_veracore_oms.orders__products) "
        "from raw_veracore_oms.orders o where id = '9'",
    ) == [("Processed", 2, 5)]


def test_an_order_both_requests_list_loads_once(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    # An order assigned to its stream between the two requests is in both.
    veracore = FakeVeraCore().install(throttled_adapter)
    veracore.assigned["9"] = day(3)

    _ = load(VERACORE, environment(tmp_path), (START, END), ["orders"])

    assert rows(
        tmp_path,
        "select (select count(*) from raw_veracore_oms.orders where id = '9'), "
        "count(*) from raw_veracore_oms.orders__products",
    ) == [(1, 4)]


@pytest.mark.parametrize("body", ['{"message":"private"}', "", "<html>private</html>"])
def test_a_missing_orders_endpoint_cannot_empty_or_advance_a_window(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, body: str
) -> None:
    api = FakeVeraCore().install(throttled_adapter)
    system = SETTINGS[f"veracore_{VERACORE_CONNECTION}"]
    env = write_settings(
        tmp_path,
        {"veracore_east": system, "veracore_west": {**system, "system_id": "WEST01"}},
    )
    east = source("east", "UTC")
    nine = START + timedelta(hours=9)
    step = timedelta(minutes=15)
    api.assigned = {str(i + 1): (nine + step * i).isoformat() for i in range(3)}
    api.held["api/Orders"].append(oms_order(3))
    _ = load(east, env, (START, nine), ["orders"])

    def contents(name: str) -> list[tuple[object, ...]]:
        return rows(
            tmp_path,
            f"""
            select o.id, o.current_order_status, p.product_id, p.quantity_ordered
            from raw_veracore_{name}.orders o
            join raw_veracore_{name}.orders__products p
            on o._dlt_id = p._dlt_parent_id order by 1, 3
        """,
            name,
        )

    initial = contents("east")
    assert initial == [("9", "Unprocessed", "BLANKET-1", 1)]

    api.held["api/Orders"][-2] = oms_order(9)
    api.assigned["9"] = nine.isoformat()
    api.errors["api/Orders"] = [None, (404, body)]
    with pytest.raises(
        PipelineStepFailed, match="veracore_east api/Orders.*HTTP 404"
    ) as failed:
        _ = load(east, env, (nine, nine + step), ["orders"])
    assert all(
        fragment not in str(failed.value)
        for fragment in ("private", "https://", "fixture-bearer-token")
    )
    assert len(api.asked("api/Orders")) == 4
    assert contents("east") == initial
    assert not coverage(raw_file(tmp_path, "veracore.east"))
    _ = load(source("west", "UTC"), env, (START, nine + 2 * step), ["orders"])
    _ = load(east, env, (nine, nine + 2 * step), ["orders"])
    assert (
        contents("east")
        == contents("west")
        == [
            ("1", "Complete", "BLANKET-1", 1),
            ("2", "Complete", "BLANKET-1", 1),
            ("2", "Complete", "PILLOW-3", 2),
            ("9", "Complete", "BLANKET-1", 1),
        ]
    )


def test_service_unavailable_retries_without_splitting(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    api = FakeVeraCore().install(throttled_adapter)
    api.errors["api/Orders"] = [None, (503, "Service temporarily unavailable")]
    report = load(VERACORE, environment(tmp_path), (START, END), ["orders"])
    assert report["orders_rows"] == 3
    _, refused, again = api.asked("api/Orders")
    assert refused == again


def test_timed_out_orders_retry_both_halves(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    veracore.errors["api/Orders"] = [None, TIMEOUT, TIMEOUT]
    window = (START, START + timedelta(days=4))

    report = load(VERACORE, environment(tmp_path), window, ["orders"])

    assert report["orders_rows"] == 3
    assert [
        (ask.get(LOW, "")[8:10], ask.get(HIGH, "")[8:10])
        for ask in veracore.asked("api/Orders")
    ] == [
        ("", ""),
        ("01", "05"),
        ("01", "03"),
        ("01", "02"),
        ("02", "03"),
        ("03", "05"),
    ]


@pytest.mark.parametrize("unprocessed", [True, False])
def test_order_timeouts_fail_when_no_more_splits_are_allowed(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, unprocessed: bool
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    # A successful first half must not reset the budget for its sibling.
    veracore.errors["api/Orders"] = (
        [TIMEOUT] if unprocessed else [None, TIMEOUT, None, *([TIMEOUT] * 7)]
    )

    with pytest.raises(PipelineStepFailed, match="Execution Timeout Expired"):
        _ = load(VERACORE, environment(tmp_path), (START, END), ["orders"])
    assert len(veracore.asked("api/Orders")) == (1 if unprocessed else 10)


def test_a_window_of_orders_over_the_cap_is_halved(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    veracore = FakeVeraCore().install(throttled_adapter)
    veracore.most = {"api/Orders": 1}

    window = (START, START + timedelta(days=2))
    report = load(VERACORE, environment(tmp_path), window, ["orders"])

    assert report["orders_rows"] == 3
    assert [
        (ask["request.status"], ask.get(LOW, "")[8:10], ask.get(HIGH, "")[8:10])
        for ask in veracore.asked("api/Orders")
    ] == [
        ("Unprocessed", "", ""),
        ("All", "01", "03"),
        ("All", "01", "02"),
        ("All", "02", "03"),
    ]


@pytest.mark.parametrize("body", ["{}", '{"Orders":null}', '{"Orders":[{}]}'])
def test_orders_require_explicit_list(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, body: str
) -> None:
    api = FakeVeraCore().install(throttled_adapter)
    api.errors["api/Orders"] = [None, (200, body)]
    with pytest.raises(PipelineStepFailed, match="malformed Orders"):
        _ = load(VERACORE, environment(tmp_path), (START, END), ["orders"])


def test_server_limit_splits_the_order_period_not_the_waiting_list(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    api = FakeVeraCore().install(throttled_adapter)
    api.errors["api/Orders"] = [None, (500, "<html>timeout</html>")]
    report = load(VERACORE, environment(tmp_path), (START, END), ["orders"])
    assert report["orders_rows"] == 3
    _, whole, left, right = api.asked("api/Orders")
    assert (
        left[LOW] == whole[LOW]
        and left[HIGH] == right[LOW]
        and right[HIGH] == whole[HIGH]
    )


def test_explicit_empty_orders_on_quiet_days(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    api = FakeVeraCore().install(throttled_adapter)
    api.errors["api/Orders"] = [
        None,
        (
            404,
            (
                '{"Orders":[],"Error":"Unable to retrieve any orders '
                'for the provided parameters: Status = All"}'
            ),
        ),
    ]
    report = load(VERACORE, environment(tmp_path), (START, END), ["orders"])
    assert report["orders_rows"] == 1


def test_range_refusal_with_partial_rows_cannot_be_merged(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    api = FakeVeraCore().install(throttled_adapter)
    api.errors["api/Orders"] = [
        None,
        (400, '{"Error":"5000+ orders","Orders":[{"Id":1}]}'),
    ]
    with pytest.raises(PipelineStepFailed, match="rows alongside a range refusal"):
        _ = load(VERACORE, environment(tmp_path), (START, END), ["orders"])


def test_stream_assignment_wins_before_merge(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    api = FakeVeraCore().install(throttled_adapter)
    api.errors["api/Orders"] = [
        (200, '{"Orders":[{"ID":"2","CurrentOrderStatus":"Unprocessed"}]}')
    ]
    api.most["api/Orders"] = 1
    opened = VERACORE.read(environment(tmp_path), START, END)
    assert isinstance(opened, DltSource)
    found = cast(list[dict[str, object]], list(opened.with_resources("orders")))
    assert len(found) == 2
    assert [row["current_order_status"] for row in found] == ["Complete", "Complete"]
