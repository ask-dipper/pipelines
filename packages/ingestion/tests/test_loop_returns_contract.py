"""Loop Returns header contract: exact values, absent amounts and required
fields, each read back from raw after one window's load."""

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from dlt.pipeline.exceptions import PipelineStepFailed

from analytics_ingestion.kit.windowed import load
from analytics_ingestion.loop_returns.source import windowed
from tests.conftest import ThrottledAdapter
from tests.duckdb_reads import source_rows
from tests.loop_returns_fakes import SHOP_ID, FakeLoop, api_return
from tests.source_environment import write_settings

START = datetime(2026, 7, 22, tzinfo=UTC)
END = datetime(2026, 7, 23, tzinfo=UTC)
CREATED = datetime(2026, 7, 22, 17, 34, 36, tzinfo=UTC)


def loaded(
    root: Path, adapter: ThrottledAdapter, record: dict[str, object], columns: str
) -> list[tuple[object, ...]]:
    """``columns`` of raw returns once a window holding ``record`` loads."""
    _ = FakeLoop([record]).install(adapter)
    _ = load(windowed(SHOP_ID), write_settings(root), (START, END))
    return source_rows(
        root, "loop_returns", f"select {columns} from raw_loop_returns.returns"
    )


@pytest.mark.parametrize(
    ("field", "key"), [("line_items", "line_item_id"), ("exchanges", "exchange_id")]
)
def test_ambiguous_line_ids_fail_before_merge(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, field: str, key: str
) -> None:
    record = api_return("42", "2026-07-22T17:34:36+00:00")
    record[field] = [{key: "1"}, {key: 1}]
    with pytest.raises(PipelineStepFailed, match=key):
        _ = loaded(tmp_path, throttled_adapter, record, "return_id")


def test_header_keeps_natural_key_provider_order_and_exact_money(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    record = api_return("119036512", "2026-07-22T17:34:36+00:00")

    assert loaded(
        tmp_path,
        throttled_adapter,
        record,
        "shop_id, return_id, shopify_order_id, return_state, created_at, "
        "updated_at, currency, return_total, refund, handling_fee, gift_card, "
        "exchange_total, upsell",
    ) == [
        (SHOP_ID, "119036512", "12600441897332", "closed", CREATED, CREATED, "USD")
        + (Decimal("189.48"), Decimal("174.48"), Decimal("15"), Decimal("0"))
        + (None, Decimal("0.00"))
    ]


def test_integer_identifier_becomes_its_exact_text(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    record = api_return(119036512, "2026-07-22T17:34:36+00:00")

    assert loaded(tmp_path, throttled_adapter, record, "return_id") == [("119036512",)]


@pytest.mark.parametrize("absent", ["N/A", "", None])
def test_absent_money_is_unknown_not_zero(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, absent: str | None
) -> None:
    record = api_return("1", "2026-07-22T17:34:36+00:00", refund=absent)

    assert loaded(tmp_path, throttled_adapter, record, "refund") == [(None,)]


def test_instants_convert_to_utc_from_any_explicit_offset(
    tmp_path: Path, throttled_adapter: ThrottledAdapter
) -> None:
    record = api_return(
        "1",
        "2026-07-22T10:34:36-07:00",
        updated_at="2026-07-22T17:34:36Z",
    )

    assert loaded(tmp_path, throttled_adapter, record, "created_at, updated_at") == [
        (CREATED, CREATED)
    ]


@pytest.mark.parametrize(
    ("field", "value"), [("refund", "lots"), ("created_at", "yesterday")]
)
def test_a_value_of_another_type_fails_the_load_by_name(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, field: str, value: str
) -> None:
    record = api_return("1", "2026-07-22T17:34:36+00:00", **{field: value})

    with pytest.raises(PipelineStepFailed, match=field):
        _ = loaded(tmp_path, throttled_adapter, record, "*")


@pytest.mark.parametrize(
    ("missing", "column"),
    [
        ("id", "return_id"),
        ("provider_order_id", "shopify_order_id"),
        ("created_at", "created_at"),
        ("currency", "currency"),
    ],
)
def test_required_fields_must_be_present(
    tmp_path: Path, throttled_adapter: ThrottledAdapter, missing: str, column: str
) -> None:
    record = api_return("1", "2026-07-22T17:34:36+00:00")
    del record[missing]

    with pytest.raises(PipelineStepFailed, match=f"record without {column}"):
        _ = loaded(tmp_path, throttled_adapter, record, "*")
