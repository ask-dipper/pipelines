"""Extensiv fails a read whose pages, keys or values would load wrongly,
against an offline fake."""

import traceback
from collections.abc import Callable
from pathlib import Path
from typing import cast

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.extensiv import source as extensiv_source
from analytics_ingestion.kit.windowed import load
from tests.conftest import ThrottledAdapter
from tests.extensiv_fakes import (
    END,
    EXTENSIV,
    START,
    TOO_PRECISE,
    FakeExtensiv,
    Record,
    environment,
    local,
    order,
    rows,
    stock,
)
from tests.source_environment import EXTENSIV_CONNECTION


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


SHIFTS: list[Callable[[list[Record]], object]] = [
    # Order 1 leaves the window.
    lambda orders: orders.pop(0),
    # Order 5 leaves and order 0 joins.
    lambda orders: orders.__setitem__(4, order(0, local(1))),
    # Order 1 leaves and order 6 joins.
    lambda orders: orders.__setitem__(0, order(6, local(1))),
]


@pytest.mark.parametrize("shift", SHIFTS)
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
    "case",
    [
        ("orders", "items", "orderItemId"),
        ("orders", "packages", "packageId"),
        ("receivers", "items", "receiveItemId"),
    ],
)
def test_a_line_or_package_without_its_id_fails_the_read(
    tmp_path: Path,
    throttled_adapter: ThrottledAdapter,
    case: tuple[str, str, str],
) -> None:
    """A reread replaces a record's lines and packages, so one without its
    ID fails rather than replacing the loaded one."""
    table, child, field = case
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
