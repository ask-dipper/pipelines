"""A REST list's table: the row it keeps and the dlt resource it builds."""

import pytest
from dlt.sources.rest_api.typing import EndpointResource, IncrementalConfig

from analytics_ingestion.kit.rest import TableSpec, resource
from analytics_ingestion.kit.schema import DECLARED_ONLY
from analytics_ingestion.kit.windowed import Table

ORDERS = TableSpec(
    name="orders",
    path="v1/orders",
    fields={
        "id": ("bigint", "Order identity."),
        "customer__email": ("text", "The customer's email address."),
        "placed_at": ("timestamp", "When the order was placed."),
        "note": ("text", "The order's note."),
    },
    key=("id",),
    description="Orders by the time they were placed.",
    window="placed_at",
    required=("placed_at",),
)
ORDER_IDS = TableSpec(
    name="order_ids",
    path="v1/orders",
    fields={"id": ("bigint", "Order identity.")},
    key=("id",),
    description="Every order there is now.",
    selector="orders",
    prunes="orders",
)


def test_a_row_keeps_the_declared_columns_named_as_dlt_names_them() -> None:
    record: dict[str, object] = {
        "id": 1,
        "customer": {"email": "ada@example.com", "name": "Ada"},
        "placedAt": "2026-01-01T00:00:00Z",
        "secret": "dropped",
    }

    assert ORDERS.row(record) == {
        "id": 1,
        "customer__email": "ada@example.com",
        "placed_at": "2026-01-01T00:00:00Z",
        "note": None,
    }


@pytest.mark.parametrize("missing", ["id", "placed_at"])
def test_a_record_without_its_key_or_a_required_column_fails(missing: str) -> None:
    record: dict[str, object] = {"id": 1, "placed_at": "2026-01-01T00:00:00Z"}
    del record[missing]

    with pytest.raises(
        ValueError, match=f"v1/orders returned a record without {missing}"
    ):
        _ = ORDERS.row(record)


def test_a_record_that_is_not_an_object_fails() -> None:
    with pytest.raises(ValueError, match="v1/orders returned a record that is not"):
        _ = ORDERS.row(["id", 1])


def test_only_the_key_and_required_columns_are_not_null() -> None:
    assert {name: hint.get("nullable") for name, hint in ORDERS.columns().items()} == {
        "id": False,
        "customer__email": True,
        "placed_at": False,
        "note": True,
    }


def test_the_manifest_names_the_key_and_window_or_the_table_a_snapshot_prunes() -> None:
    assert ORDERS.manifest == Table(
        "orders", ("id",), "placed_at", "Orders by the time they were placed."
    )
    assert ORDER_IDS.manifest == Table(
        "order_ids", ("id",), None, "Every order there is now.", prunes="orders"
    )


def test_a_windowed_list_merges_on_its_key_with_only_its_declared_columns() -> None:
    def shape(item: object) -> dict[str, object]:
        return ORDERS.row(item)

    bounds: IncrementalConfig = {
        "cursor_path": "placed_at",
        "initial_value": "a",
        "end_value": "b",
    }
    expected: EndpointResource = {
        "name": "orders",
        "primary_key": ["id"],
        "write_disposition": "merge",
        "columns": ORDERS.columns(),
        "schema_contract": DECLARED_ONLY,
        "endpoint": {
            "path": "v1/orders",
            "data_selector": "data",
            "params": {"limit": 100, "from": "a"},
            "incremental": bounds,
        },
        "processing_steps": [{"map": shape}],
    }

    assert resource(ORDERS, {"limit": 100, "from": "a"}, shape, bounds) == expected


def test_a_snapshot_is_replaced_and_its_rows_are_cut_by_default() -> None:
    expected: EndpointResource = {
        "name": "order_ids",
        "primary_key": ["id"],
        "write_disposition": "replace",
        "columns": ORDER_IDS.columns(),
        "schema_contract": DECLARED_ONLY,
        "endpoint": {"path": "v1/orders", "data_selector": "orders", "params": {}},
        "processing_steps": [{"map": ORDER_IDS.row}],
    }

    assert resource(ORDER_IDS, {}) == expected
