"""Extensiv reads one window through dlt's REST source, against an offline fake."""

import traceback
from collections.abc import Callable
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import cast
from zoneinfo import ZoneInfo

import pytest
from analytics_client_config import ExtensivConnection
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.extensiv import source as extensiv_source
from analytics_ingestion.extensiv.source import source, utc
from analytics_ingestion.kit.windowed import load
from tests.conftest import ThrottledAdapter
from tests.extensiv_fakes import (
    CUSTOMER,
    END,
    EXACT,
    FACILITY,
    START,
    TOKEN,
    TOO_PRECISE,
    ZONE,
    FakeExtensiv,
    Record,
    basic,
    customer,
    environment,
    local,
    order,
    rows,
    stock,
)
from tests.source_environment import EXTENSIV_CONNECTION, EXTENSIV_SECRET

CONNECTION = ExtensivConnection(
    str(CUSTOMER), str(FACILITY), ZONE, date(2026, 1, 1), None
)
EXTENSIV = source(EXTENSIV_CONNECTION, CONNECTION)
TABLES = (
    "orders",
    "orders__items",
    "orders__packages",
    "receivers",
    "receivers__items",
    "stock",
)


def counts(root: Path) -> dict[str, object]:
    return {
        table: rows(
            root, f"select count(*) from raw_extensiv_{EXTENSIV_CONNECTION}.{table}"
        )[0][0]
        for table in TABLES
    }


def columns(root: Path, table: str) -> set[str]:
    return {
        str(name)
        for (name,) in rows(
            root,
            "select column_name from information_schema.columns "
            f"where table_name = '{table}'",
        )
    }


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
        (basic(), {"grant_type": "client_credentials", "user_login_id": "7"})
    ]
    assert set(extensiv.headers) == {f"Bearer {TOKEN}"}
    # Whole facility days: 05:00 UTC is midnight in New York in January.
    [asked] = extensiv.asked("orders")
    assert asked["rql"] == (
        f"readOnly.customerIdentifier.id=={CUSTOMER};"
        f"readOnly.facilityIdentifier.id=={FACILITY};"
        "readOnly.lastModifiedDate=ge=2026-01-01T00:00:00;"
        "readOnly.lastModifiedDate=lt=2026-01-11T00:00:00"
    )
    assert (asked["sort"], asked["detail"], asked["itemdetail"]) == (
        "readOnly.orderId",
        "All",
        "None",
    )
    [receipts] = extensiv.asked("inventory/receivers")
    assert (receipts["receiverType"], receipts["itemDetail"]) == ("4", "None")
    [stock] = extensiv.asked("inventory/stocksummaries")
    assert stock["rql"] == f"facilityId=={FACILITY}"


@pytest.mark.parametrize(
    ("window", "low", "high"),
    [
        # The fall-back day is 25 hours long: 04:00 UTC to 05:00 UTC.
        (
            (
                datetime(2026, 11, 1, 4, tzinfo=UTC),
                datetime(2026, 11, 2, 5, tzinfo=UTC),
            ),
            "2026-11-01T00:00:00",
            "2026-11-02T00:00:00",
        ),
        # The spring-forward day is 23 hours long: 05:00 UTC to 04:00 UTC.
        (
            (datetime(2026, 3, 8, 5, tzinfo=UTC), datetime(2026, 3, 9, 4, tzinfo=UTC)),
            "2026-03-08T00:00:00",
            "2026-03-09T00:00:00",
        ),
        # An hour that straddles facility midnight asks for both days.
        (
            (
                datetime(2026, 1, 2, 4, 30, tzinfo=UTC),
                datetime(2026, 1, 2, 5, 30, tzinfo=UTC),
            ),
            "2026-01-01T00:00:00",
            "2026-01-03T00:00:00",
        ),
    ],
)
def test_a_window_asks_for_each_facility_day_it_touches_across_dst(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    window: tuple[datetime, datetime],
    low: str,
    high: str,
) -> None:
    extensiv = FakeExtensiv().install(throttled_adapter)

    _ = load(EXTENSIV, environment(tmp_path), window)

    for path in ("orders", "inventory/receivers"):
        [asked] = extensiv.asked(path)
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
    asked = extensiv.asked("orders")
    assert [ask["rql"].rsplit(";", 1)[1] for ask in asked[1:]] == [
        "readOnly.orderId=gt=2",
        "readOnly.orderId=gt=4",
    ]
    assert {(ask["pgnum"], ask["pgsiz"]) for ask in asked} == {("1", "2")}
    assert len(extensiv.asked("inventory/receivers")) == 1
    # Stock on more than one page is read twice, and both passes must agree.
    assert [ask["pgnum"] for ask in extensiv.asked("inventory/stocksummaries")] == [
        "1",
        "2",
        "1",
        "2",
    ]


def test_lines_and_packages_load_as_nested_tables_and_times_are_utc(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    extensiv = FakeExtensiv().install(throttled_adapter)
    # A shipped order that Extensiv sent without packages loads with none.
    extensiv.orders[0] = order(1, local(1), packages=False)

    _ = load(EXTENSIV, environment(tmp_path), (START, END))

    schema = f"raw_extensiv_{EXTENSIV_CONNECTION}"
    assert counts(tmp_path) == {
        "orders": 5,
        "orders__items": 5,
        "orders__packages": 4,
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
        order(9, local(3), customer=CUSTOMER + 1),
        order(9, local(3), facility=FACILITY + 1),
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


@pytest.mark.parametrize("table", ["orders", "stock"])
def test_a_list_short_of_its_total_fails_the_read(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, table: str
) -> None:
    extensiv = FakeExtensiv().install(throttled_adapter)
    extensiv.hidden = 1

    with pytest.raises(
        PipelineStepFailed, match="said a page holds [35] records but sent [24]"
    ):
        _ = load(EXTENSIV, environment(tmp_path), (START, END), [table])


@pytest.mark.parametrize(
    "shift",
    [
        # Order 1 leaves the window.
        lambda orders: orders.pop(0),
        # Order 5 leaves and order 0 joins.
        lambda orders: orders.__setitem__(4, order(0, local(1))),
        # Order 1 leaves and order 6 joins.
        lambda orders: orders.__setitem__(0, order(6, local(1))),
    ],
)
def test_a_record_moving_mid_read_skips_no_other(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    monkeypatch: pytest.MonkeyPatch,
    shift: Callable[[list[Record]], object],
) -> None:
    """Each page asks for IDs past the last one read, so a record that
    leaves or joins the list mid-read moves no other across pages."""
    monkeypatch.setattr(extensiv_source, "PAGE_SIZE", 2)
    extensiv = FakeExtensiv().install(throttled_adapter)
    before = {cast(Record, row["readOnly"])["orderId"] for row in extensiv.orders}
    extensiv.between_pages.append(lambda: shift(extensiv.orders))

    _ = load(EXTENSIV, environment(tmp_path), (START, END), ["orders"])

    after = {cast(Record, row["readOnly"])["orderId"] for row in extensiv.orders}
    loaded = rows(
        tmp_path,
        f"select read_only__order_id from raw_extensiv_{EXTENSIV_CONNECTION}.orders",
    )
    assert before & after <= {key for (key,) in loaded}


def test_a_page_that_ignores_the_id_bound_fails_rather_than_repeating(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(extensiv_source, "PAGE_SIZE", 2)
    extensiv = FakeExtensiv().install(throttled_adapter)
    extensiv.ignores_after = True

    with pytest.raises(PipelineStepFailed, match="sent a page out of readOnly.orderId"):
        _ = load(EXTENSIV, environment(tmp_path), (START, END), ["orders"])

    assert len(extensiv.asked("orders")) == 2


def test_stock_that_shifts_between_pages_fails_the_read(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stock pages by number. An item removed and another added after the
    first page keep the total but skip item 43, so the two passes differ."""
    monkeypatch.setattr(extensiv_source, "PAGE_SIZE", 2)
    extensiv = FakeExtensiv().install(throttled_adapter)

    def shift() -> None:
        del extensiv.stock[0]
        extensiv.stock.append(stock(44))

    extensiv.between_pages.append(shift)

    with pytest.raises(PipelineStepFailed, match="stock changed while it was read"):
        _ = load(EXTENSIV, environment(tmp_path), (START, END), ["stock"])


def test_stock_that_shrinks_to_one_page_mid_read_fails(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Item 41 removed after the first page: the second page is empty, and
    loading [41, 42] would drop item 43."""
    monkeypatch.setattr(extensiv_source, "PAGE_SIZE", 2)
    extensiv = FakeExtensiv().install(throttled_adapter)
    extensiv.empty_past_end = True
    extensiv.between_pages.append(lambda: extensiv.stock.pop(0))

    with pytest.raises(PipelineStepFailed, match="stock changed while it was read"):
        _ = load(EXTENSIV, environment(tmp_path), (START, END), ["stock"])


def test_stock_checked_by_a_pass_that_repeats_an_item_fails(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The check reads [41, 42, 42, 43] after item 44 is added: the same
    items as the first pass, but it repeated one and missed another."""
    monkeypatch.setattr(extensiv_source, "PAGE_SIZE", 2)
    extensiv = FakeExtensiv().install(throttled_adapter)

    def reorder() -> None:
        extensiv.stock[:] = [extensiv.stock[3], *extensiv.stock[:3]]

    extensiv.between_pages.extend(
        [lambda: None, lambda: extensiv.stock.append(stock(44)), reorder]
    )

    with pytest.raises(PipelineStepFailed, match="stock changed while it was read"):
        _ = load(EXTENSIV, environment(tmp_path), (START, END), ["stock"])


def test_stock_read_twice_in_another_order_loads(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Extensiv doesn't promise a stock order, so the passes compare items,
    and an ID sent as text matches the same ID sent as a number."""
    monkeypatch.setattr(extensiv_source, "PAGE_SIZE", 2)
    extensiv = FakeExtensiv().install(throttled_adapter)

    def reorder() -> None:
        extensiv.stock.reverse()
        item = cast(Record, extensiv.stock[0]["itemIdentifier"])
        item["id"] = str(item["id"])

    extensiv.between_pages.extend([lambda: None, reorder])

    report = load(EXTENSIV, environment(tmp_path), (START, END), ["stock"])

    assert report["stock_rows"] == 3


def test_a_page_out_of_id_order_fails_before_paging_past_it(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Paging past the last ID of [1, 3, 2, 5] would skip order 4."""
    monkeypatch.setattr(extensiv_source, "PAGE_SIZE", 4)
    extensiv = FakeExtensiv().install(throttled_adapter)
    extensiv.unsorted = True
    extensiv.orders = [extensiv.orders[i] for i in (0, 2, 1, 4, 3)]

    with pytest.raises(PipelineStepFailed, match="sent a page out of readOnly.orderId"):
        _ = load(EXTENSIV, environment(tmp_path), (START, END), ["orders"])

    assert len(extensiv.asked("orders")) == 1


def test_ids_sent_as_text_page_and_scope_as_numbers(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(extensiv_source, "PAGE_SIZE", 2)
    extensiv = FakeExtensiv().install(throttled_adapter)
    for record in extensiv.orders:
        read_only = cast(Record, record["readOnly"])
        read_only["orderId"] = str(read_only["orderId"])
    found = cast(Record, extensiv.customers[0]["readOnly"])
    found["customerId"] = str(found["customerId"])

    report = load(EXTENSIV, environment(tmp_path), (START, END), ["orders", "stock"])

    assert (report["orders_rows"], report["stock_rows"]) == (5, 3)


@pytest.mark.parametrize("value", [2**63, -(2**63) - 1, "9223372036854775808"])
def test_an_id_too_large_for_bigint_fails_without_repeating_it(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, value: object
) -> None:
    """DuckDB would refuse it at load, leaving a package every later run
    retries before reading Extensiv again."""
    extensiv = FakeExtensiv().install(throttled_adapter)
    cast(Record, extensiv.stock[0]["itemIdentifier"])["id"] = value

    with pytest.raises(
        PipelineStepFailed, match="item_identifier__id that is out of range"
    ) as failed:
        _ = load(EXTENSIV, environment(tmp_path), (START, END), ["stock"])

    assert "922337203685477580" not in "".join(traceback.format_exception(failed.value))


def test_stock_sent_twice_fails_without_repeating_its_key(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    """An ID as text and as a number is the same key once loaded."""
    extensiv = FakeExtensiv().install(throttled_adapter)
    extensiv.stock[0]["qualifier"] = extensiv.stock[1]["qualifier"] = "Ada"
    item = cast(Record, extensiv.stock[1]["itemIdentifier"])
    item["id"] = str(cast(Record, extensiv.stock[0]["itemIdentifier"])["id"])

    with pytest.raises(
        PipelineStepFailed,
        match="stock sent one item_identifier__id, qualifier twice",
    ) as failed:
        _ = load(EXTENSIV, environment(tmp_path), (START, END), ["stock"])

    assert "Ada" not in "".join(traceback.format_exception(failed.value))


def test_a_line_sent_twice_in_one_order_fails_the_read(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    extensiv = FakeExtensiv().install(throttled_adapter)
    embedded = cast(Record, extensiv.orders[0]["_embedded"])
    lines = cast(list[Record], next(iter(embedded.values())))
    lines.append(lines[0])

    with pytest.raises(
        PipelineStepFailed,
        match="orders items sent one read_only__order_item_id twice",
    ):
        _ = load(EXTENSIV, environment(tmp_path), (START, END), ["orders"])


@pytest.mark.parametrize(
    ("value", "reason"),
    [
        ("twelve", "is not a number"),
        (True, "is not a number"),
        (TOO_PRECISE, "has more than 9 decimal places"),
    ],
)
def test_an_amount_that_would_change_fails_the_read(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, value: object, reason: str
) -> None:
    """Amounts load as decimal(38, 9); one that would round, or that is not
    a number, fails rather than loading changed."""
    extensiv = FakeExtensiv().install(throttled_adapter)
    embedded = cast(Record, extensiv.orders[0]["_embedded"])
    cast(list[Record], next(iter(embedded.values())))[0]["fulfillInvSalePrice"] = value

    with pytest.raises(
        PipelineStepFailed, match=f"sent a fulfill_inv_sale_price that {reason}"
    ):
        _ = load(EXTENSIV, environment(tmp_path), (START, END), ["orders"])


def test_the_token_is_renewed_before_it_expires(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Extensiv's token lasts an hour, so a long read signs in again rather
    than failing partway."""
    monkeypatch.setattr(extensiv_source, "PAGE_SIZE", 2)
    extensiv = FakeExtensiv().install(throttled_adapter)
    extensiv.expires_in = 60

    report = load(EXTENSIV, environment(tmp_path), (START, END))

    assert report["orders_rows"] == 5
    assert len(extensiv.logins) > 1
    assert len(set(extensiv.headers)) == len(extensiv.headers)


@pytest.mark.parametrize(
    ("table", "child", "field"),
    [
        ("orders", "items", "orderItemId"),
        ("orders", "packages", "packageId"),
        ("receivers", "items", "receiveItemId"),
    ],
)
def test_a_line_or_package_without_its_id_fails_the_read(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    table: str,
    child: str,
    field: str,
) -> None:
    """A reread replaces a record's lines and packages, so one without its
    ID fails rather than replacing the loaded one."""
    extensiv = FakeExtensiv().install(throttled_adapter)
    record = (extensiv.orders if table == "orders" else extensiv.receivers)[0]
    read_only = cast(Record, record["readOnly"])
    if child == "packages":
        del cast(list[Record], read_only["packages"])[0][field]
    else:
        embedded = cast(Record, record["_embedded"])
        line = cast(list[Record], next(iter(embedded.values())))[0]
        del cast(Record, line["readOnly"])[field]

    with pytest.raises(PipelineStepFailed, match=f"{child} row without"):
        _ = load(EXTENSIV, environment(tmp_path), (START, END), [table])


def test_a_list_or_object_in_a_plain_field_fails_without_repeating_it(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    """dlt would load the list as an undeclared table."""
    extensiv = FakeExtensiv().install(throttled_adapter)
    embedded = cast(Record, extensiv.orders[0]["_embedded"])
    line = cast(list[Record], next(iter(embedded.values())))[0]
    line["externalId"] = [{"contactName": "Ada"}]

    with pytest.raises(
        PipelineStepFailed,
        match="orders items sent a external_id that is a list or object",
    ) as failed:
        _ = load(EXTENSIV, environment(tmp_path), (START, END), ["orders"])

    assert "Ada" not in "".join(traceback.format_exception(failed.value))


@pytest.mark.parametrize("path", ["orders", "inventory/stocksummaries"])
def test_an_error_answer_fails_the_read(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, path: str
) -> None:
    extensiv = FakeExtensiv().install(throttled_adapter)
    extensiv.refused.add(path)

    with pytest.raises(PipelineStepFailed, match="403"):
        _ = load(EXTENSIV, environment(tmp_path), (START, END))


@pytest.mark.parametrize("value", ["Call Ada at 555-0100", {"name": "Ada"}])
def test_a_time_that_is_not_a_time_fails_without_repeating_it(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, value: object
) -> None:
    extensiv = FakeExtensiv().install(throttled_adapter)
    cast(Record, extensiv.orders[0]["readOnly"])["creationDate"] = value

    with pytest.raises(PipelineStepFailed, match="read_only__creation_date") as failed:
        _ = load(EXTENSIV, environment(tmp_path), (START, END), ["orders"])

    assert "Ada" not in "".join(traceback.format_exception(failed.value))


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

    nested = ("orders__items", "orders__packages", "receivers__items")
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
        ("2026-01-15T12:00:00Z", datetime(2026, 1, 15, 12, tzinfo=UTC)),
    ],
)
def test_bare_facility_times_become_utc(text: str, expected: datetime) -> None:
    assert utc(text, ZoneInfo(ZONE)) == expected
    assert utc(None, ZoneInfo(ZONE)) is None
