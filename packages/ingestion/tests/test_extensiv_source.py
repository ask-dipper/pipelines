"""Extensiv reads one window through dlt's REST source, against an offline fake."""

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import cast
from zoneinfo import ZoneInfo

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.extensiv import source as extensiv_source
from analytics_ingestion.extensiv.values import utc
from analytics_ingestion.kit.windowed import load
from tests.conftest import ThrottledAdapter
from tests.extensiv_fakes import (
    CUSTOMER,
    END,
    EXACT,
    EXTENSIV,
    FACILITY,
    START,
    TABLES,
    TOKEN,
    ZONE,
    FakeExtensiv,
    Record,
    basic,
    columns,
    counts,
    customer,
    environment,
    local,
    order,
    rows,
)
from tests.source_environment import EXTENSIV_CONNECTION, EXTENSIV_SECRET


def test_a_window_signs_in_once_and_asks_only_for_its_scope_and_days(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    extensiv = FakeExtensiv().install(throttled_adapter)

    report = load(EXTENSIV, environment(tmp_path), (START, END))

    assert {
        name: report[f"{name}_rows"] for name in ("orders", "receivers", "stock")
    } == {
        "orders": 5,
        "receivers": 2,
        "stock": 3,
    }
    assert extensiv.logins == [
        (basic(), {"grant_type": "client_credentials", "user_login_id": "abc123"})
    ]
    assert set(extensiv.headers) == {f"Bearer {TOKEN}"}
    # Whole facility days: 05:00 UTC is midnight in New York in January.
    asked, billing = sorted(extensiv.asked("orders"), key=lambda ask: ask["detail"])
    assert billing["detail"] == "BillingDetails"
    schema = f"raw_extensiv_{EXTENSIV_CONNECTION}"
    assert rows(
        tmp_path,
        f"select allocated_primary_qty from {schema}.orders__items "
        "order by read_only__order_item_id limit 2",
    ) == [(2,), (None,)]
    assert rows(
        tmp_path,
        "select charge_index, charge_per_unit, num_units, subtotal "
        f"from {schema}.order_billing__charges order by 1 limit 1",
    ) == [(0, Decimal("2.5"), 2, 5)]
    assert asked["rql"] == (
        f"readOnly.customerIdentifier.id=={CUSTOMER};"
        f"readOnly.facilityIdentifier.id=={FACILITY};"
        "readOnly.lastModifiedDate=ge=2026-01-01T00:00:00;"
        "readOnly.lastModifiedDate=lt=2026-01-11T00:00:00"
    )
    assert (asked["sort"], asked["detail"], asked["itemdetail"]) == (
        "readOnly.orderId",
        "All",
        "Allocations",
    )
    [receipts] = extensiv.asked("inventory/receivers")
    assert (receipts["receiverType"], receipts["itemDetail"]) == ("4", "None")
    [stock] = extensiv.asked("inventory/stocksummaries")
    assert stock["rql"] == f"facilityId=={FACILITY}"


@pytest.mark.parametrize(
    ("window", "days"),
    [
        # The fall-back day is 25 hours long: 04:00 UTC to 05:00 UTC.
        (
            (
                datetime(2026, 11, 1, 4, tzinfo=UTC),
                datetime(2026, 11, 2, 5, tzinfo=UTC),
            ),
            ("2026-11-01T00:00:00", "2026-11-02T00:00:00"),
        ),
        # The spring-forward day is 23 hours long: 05:00 UTC to 04:00 UTC.
        (
            (datetime(2026, 3, 8, 5, tzinfo=UTC), datetime(2026, 3, 9, 4, tzinfo=UTC)),
            ("2026-03-08T00:00:00", "2026-03-09T00:00:00"),
        ),
        # An hour that straddles facility midnight asks for both days.
        (
            (
                datetime(2026, 1, 2, 4, 30, tzinfo=UTC),
                datetime(2026, 1, 2, 5, 30, tzinfo=UTC),
            ),
            ("2026-01-01T00:00:00", "2026-01-03T00:00:00"),
        ),
    ],
)
def test_a_window_asks_for_each_facility_day_it_touches_across_dst(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    window: tuple[datetime, datetime],
    days: tuple[str, str],
) -> None:
    low, high = days
    extensiv = FakeExtensiv().install(throttled_adapter)

    _ = load(EXTENSIV, environment(tmp_path), window)

    for asked in extensiv.asked("orders") + extensiv.asked("inventory/receivers"):
        assert asked["rql"].endswith(
            f"readOnly.lastModifiedDate=ge={low};readOnly.lastModifiedDate=lt={high}"
        )


def test_receipts_include_returns(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    _ = FakeExtensiv().install(throttled_adapter)

    _ = load(EXTENSIV, environment(tmp_path), (START, END), ["receivers"])

    assert rows(
        tmp_path,
        f"select read_only__receiver_id, read_only__receiver_type "
        f"from raw_extensiv_{EXTENSIV_CONNECTION}.receivers order by 1",
    ) == [(2, 0), (4, 1)]


def test_lists_page_past_the_last_id_read_and_never_past_the_end(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(extensiv_source, "PAGE_SIZE", 2)
    extensiv = FakeExtensiv().install(throttled_adapter)

    report = load(EXTENSIV, environment(tmp_path), (START, END))

    assert report["orders_rows"] == 5
    asked = [ask for ask in extensiv.asked("orders") if ask["detail"] == "All"]
    assert [ask["rql"].rsplit(";", 1)[1] for ask in asked[1:]] == [
        "readOnly.orderId=gt=2",
        "readOnly.orderId=gt=4",
    ]
    assert {(ask["pgnum"], ask["pgsiz"]) for ask in asked} == {("1", "2")}
    assert len(extensiv.asked("inventory/receivers")) == 1
    # Stock past one page splits into item ranges of one page each.
    assert [
        (ask["rql"], ask["pgnum"]) for ask in extensiv.asked("inventory/stocksummaries")
    ] == [
        (f"facilityId=={FACILITY}", "1"),
        (f"facilityId=={FACILITY};itemId=lt=42", "1"),
        (f"facilityId=={FACILITY};itemId=ge=42", "1"),
    ]


def test_lines_and_packages_load_as_nested_tables_and_times_are_utc(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    extensiv = FakeExtensiv().install(throttled_adapter)
    # A shipped order that Extensiv sent without packages loads with none.
    extensiv.orders[0] = order(1, local(1), packages=False)

    _ = load(EXTENSIV, environment(tmp_path), (START, END))

    schema = f"raw_extensiv_{EXTENSIV_CONNECTION}"
    assert rows(
        tmp_path,
        f"select tracking_number, carrier, ship_date from {schema}.orders__packages "
        "where package_id = 702",
    ) == [("Parcel-2", "FedEx", datetime(2026, 1, 2, 17, 30, 0, 123456, tzinfo=UTC))]
    assert counts(tmp_path) == {
        "orders": 5,
        "orders__items": 5,
        "orders__packages": 4,
        "order_billing": 5,
        "order_billing__charges": 10,
        "receivers": 2,
        "receivers__items": 2,
        "stock": 3,
    }
    assert rows(
        tmp_path,
        "select read_only__order_id, read_only__last_modified_date, ship_to__city, "
        f"ship_to__zip, routing_info__carrier from {schema}.orders order by 1 limit 1",
    ) == [
        (
            1,
            datetime(2026, 1, 1, 17, 30, 0, 123456, tzinfo=UTC),
            "Philadelphia",
            "19103",
            "UPS",
        )
    ]
    assert rows(
        tmp_path,
        "select o.read_only__order_id, i.item_identifier__sku, i.qty, p.package_id, "
        f"p.create_date from {schema}.orders o "
        f"join {schema}.orders__items i on i._dlt_parent_id = o._dlt_id "
        f"join {schema}.orders__packages p on p._dlt_parent_id = o._dlt_id "
        "order by 1 limit 1",
    ) == [(2, "BLANKET-1", 2, 702, datetime(2026, 1, 2, 17, 30, 0, 123456, tzinfo=UTC))]
    assert rows(
        tmp_path,
        "select r.read_only__receiver_id, r.arrival_date, i.location_info__display "
        f"from {schema}.receivers r join {schema}.receivers__items i "
        "on i._dlt_parent_id = r._dlt_id order by 1 limit 1",
    ) == [(2, datetime(2026, 1, 2, 5, 30, 0, 123456, tzinfo=UTC), "A-01")]


def test_names_streets_contacts_and_notes_never_load(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    _ = FakeExtensiv().install(throttled_adapter)

    _ = load(EXTENSIV, environment(tmp_path), (START, END))

    found = {table: columns(tmp_path, table) for table in TABLES}
    assert "charge_label" not in found["order_billing__charges"]
    personal = {
        name
        for names in found.values()
        for name in names
        if any(
            part in name
            for part in (
                "name",
                "address",
                "phone",
                "email",
                "company",
                "notes",
                "description",
                "sold_to",
                "bill_to",
            )
        )
    }
    assert personal == {
        "read_only__facility_identifier__name",
        "read_only__unit_identifier__name",
        "package_def_identifier__name",
    }
    assert {
        "ship_to__city",
        "ship_to__state",
        "ship_to__zip",
        "ship_to__country",
    } <= found["orders"]


@pytest.mark.parametrize(
    "outsider",
    [
        order(9, local(3), scope=(CUSTOMER + 1, FACILITY)),
        order(9, local(3), scope=(CUSTOMER, FACILITY + 1)),
    ],
)
def test_a_record_outside_the_scope_fails_before_anything_loads(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, outsider: dict[str, object]
) -> None:
    extensiv = FakeExtensiv().install(throttled_adapter)
    extensiv.leak = True
    extensiv.orders.append(outsider)

    with pytest.raises(PipelineStepFailed, match="outside customer"):
        _ = load(EXTENSIV, environment(tmp_path), (START, END))

    assert not (tmp_path / "state").exists() or not any(
        rows(
            tmp_path,
            "select 1 from information_schema.tables where table_name = 'orders'",
        )
    )


@pytest.mark.parametrize(
    "customers",
    [
        [customer(CUSTOMER), customer(CUSTOMER + 1)],
        [customer(CUSTOMER), {"readOnly": {}}],
        [{"readOnly": {}}],
        [customer(CUSTOMER + 1)],
        [],
    ],
)
def test_stock_is_read_only_when_the_user_sees_this_customer_alone(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, customers: list[Record]
) -> None:
    """Stock rows name no customer, so the check comes before the request: an
    empty answer would otherwise replace the stock already loaded."""
    extensiv = FakeExtensiv().install(throttled_adapter)
    env = environment(tmp_path)
    _ = load(EXTENSIV, env, (START, END), ["stock"])
    extensiv.customers, extensiv.stock = customers, []

    with pytest.raises(PipelineStepFailed, match="stock is not read"):
        _ = load(EXTENSIV, env, (START, END), ["stock"])

    assert len(extensiv.asked("inventory/stocksummaries")) == 1
    assert rows(
        tmp_path, f"select count(*) from raw_extensiv_{EXTENSIV_CONNECTION}.stock"
    ) == [(3,)]


def test_orders_and_receivers_load_without_the_customer_list(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    extensiv = FakeExtensiv().install(throttled_adapter)
    extensiv.customers.append(customer(CUSTOMER + 1))

    report = load(
        EXTENSIV, environment(tmp_path), (START, END), ["orders", "receivers"]
    )

    assert (report["orders_rows"], report["receivers_rows"]) == (5, 2)
    assert extensiv.asked("customers") == []


def test_amounts_keep_every_digit(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    extensiv = FakeExtensiv().install(throttled_adapter)
    embedded = cast(Record, extensiv.orders[0]["_embedded"])
    cast(list[Record], next(iter(embedded.values())))[0]["fulfillInvSalePrice"] = EXACT

    _ = load(EXTENSIV, environment(tmp_path), (START, END), ["orders"])

    assert rows(
        tmp_path,
        f"select fulfill_inv_sale_price from raw_extensiv_{EXTENSIV_CONNECTION}"
        ".orders__items where fulfill_inv_sale_price is not null",
    ) == [(Decimal(EXACT),)]


def test_stock_without_a_qualifier_loads_as_unqualified(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    extensiv = FakeExtensiv().install(throttled_adapter)
    del extensiv.stock[0]["qualifier"]
    extensiv.stock[1]["qualifier"] = None

    _ = load(EXTENSIV, environment(tmp_path), (START, END), ["stock"])

    assert (
        rows(
            tmp_path,
            f"select qualifier from raw_extensiv_{EXTENSIV_CONNECTION}.stock",
        )
        == [("",)] * 3
    )


def test_an_empty_window_still_creates_the_line_and_package_tables(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    """dlt creates a nested table only when a row needs it; staging reads the
    line and package tables, so they exist empty. A top-level table with no
    rows yet is skipped by the build instead (analytics_missing_raw_tables)."""
    extensiv = FakeExtensiv().install(throttled_adapter)
    extensiv.orders, extensiv.receivers = [], []

    _ = load(EXTENSIV, environment(tmp_path), (START, END))

    nested = (
        "orders__items",
        "orders__packages",
        "receivers__items",
        "order_billing__charges",
    )
    assert {
        table: rows(
            tmp_path, f"select count(*) from raw_extensiv_{EXTENSIV_CONNECTION}.{table}"
        )[0][0]
        for table in nested
    } == dict.fromkeys(nested, 0)
    assert "item_identifier__sku" in columns(tmp_path, "orders__items")


def test_reading_a_window_twice_gives_the_same_rows(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    _ = FakeExtensiv().install(throttled_adapter)
    env = environment(tmp_path)

    _ = load(EXTENSIV, env, (START, END))
    first = counts(tmp_path)
    _ = load(EXTENSIV, env, (START, END))

    assert counts(tmp_path) == first
    assert all(count for count in first.values())


def test_a_reread_order_replaces_its_row_and_packages_and_keeps_the_rest(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    extensiv = FakeExtensiv().install(throttled_adapter)
    env = environment(tmp_path)
    _ = load(EXTENSIV, env, (START, END))
    read_only = cast(Record, extensiv.orders[0]["readOnly"])
    extensiv.orders[0]["billing"] = {"billingCharges": []}
    read_only.update(status=2, lastModifiedDate=local(9), packages=[])

    _ = load(EXTENSIV, env, (END - timedelta(days=2), END))

    schema = f"raw_extensiv_{EXTENSIV_CONNECTION}"
    assert counts(tmp_path)["order_billing__charges"] == 8
    assert rows(
        tmp_path,
        f"select o.read_only__order_id, o.read_only__status, count(p._dlt_id) "
        f"from {schema}.orders o left join {schema}.orders__packages p "
        "on p._dlt_parent_id = o._dlt_id group by 1, 2 order by 1",
    ) == [(1, 2, 0), (2, 1, 1), (3, 1, 1), (4, 1, 1), (5, 1, 1)]


def test_a_refused_sign_in_names_no_secret(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    extensiv = FakeExtensiv().install(throttled_adapter)
    extensiv.refuse_login = True

    with pytest.raises(ValueError, match="Extensiv sign-in failed: HTTP 401") as failed:
        _ = load(EXTENSIV, environment(tmp_path), (START, END))

    assert EXTENSIV_SECRET not in str(failed.value)
    assert extensiv.requests == []


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("2026-01-15T12:00:00", datetime(2026, 1, 15, 17, tzinfo=UTC)),
        (
            "2026-07-15T12:00:00.1234567",
            datetime(2026, 7, 15, 16, 0, 0, 123456, tzinfo=UTC),
        ),
        # Fall back repeats 01:00-02:00; the first (daylight) one is taken.
        ("2026-11-01T01:30:00", datetime(2026, 11, 1, 5, 30, tzinfo=UTC)),
        ("2026-11-01T02:30:00", datetime(2026, 11, 1, 7, 30, tzinfo=UTC)),
        ("2026-03-08T03:30:00", datetime(2026, 3, 8, 7, 30, tzinfo=UTC)),
        # Spring forward skips 02:00-03:00; a skipped time takes standard time.
        ("2026-03-08T02:30:00", datetime(2026, 3, 8, 7, 30, tzinfo=UTC)),
        ("2026-01-15T12:00:00Z", datetime(2026, 1, 15, 12, tzinfo=UTC)),
    ],
)
def test_bare_facility_times_become_utc(text: str, expected: datetime) -> None:
    assert utc(text, ZoneInfo(ZONE)) == expected
    assert utc(None, ZoneInfo(ZONE)) is None
