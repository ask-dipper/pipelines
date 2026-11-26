"""VeraCore comes through staging renamed, typed and keyed. The loader keeps
VeraCore's times and flags as text; staging types them, marks the warehouse
orders of fully canceled orders and leaves out voided packages."""

from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from tests.model_build import build_sources, rows

# Real dbt project nodes these tests execute (ADR 0026).
pytestmark = pytest.mark.dbt(
    "+stg_veracore__warehouse_orders",
    "+stg_veracore__warehouse_order_items",
    "+stg_veracore__packages",
    "+stg_veracore__package_items",
    "+stg_veracore__canceled_orders",
    "+stg_veracore__canceled_order_items",
    "+stg_veracore__offers",
    "+stg_veracore__inventory",
)

NULL = "cast(null as varchar)"


def _order(prefix: str, key: str, complete: str = NULL) -> str:
    return (
        f"'{key}' as {prefix}order_id, {NULL} as {prefix}purchase_order, "
        f"'#{key}' as {prefix}reference_number, "
        f"'Unfulfilled' as {prefix}current_order_status, "
        f"'2026-01-01T08:00:00.25Z' as {prefix}order_dates__utc_order_date, "
        f"'2026-01-01T08:01:00' as {prefix}order_dates__utc_upload_date, "
        f"{NULL} as {prefix}order_dates__utc_release_date, "
        f"{complete} as {prefix}order_dates__utc_complete_date, "
        f"'Default' as {prefix}order_classification__order_processing_stream, "
        f"'Shopify' as {prefix}order_classification__source, "
        f"'Web' as {prefix}order_classification__source_type, "
        f"'0' as {prefix}order_classification__rush_order"
    )


RAW = f"""
create schema raw_veracore;
create table raw_veracore.warehouse_orders as
select key as warehouse_order_id, '90' || key as pick_slip_id,
    '2026-01-02T10:00:00.5Z' as warehouse_order_utc_created_date,
    'LOLAPA' as facility__id, 'Pennsylvania' as facility__name,
    '0' as drop_ship__indicator, {_order("order__", "1")}, 'w' || key as _dlt_id
from (values ('501'), ('502')) as keys(key);
update raw_veracore.warehouse_orders set order__order_id = '2'
where warehouse_order_id = '502';

-- VeraCore often leaves an item's line number empty; its place in the
-- list keys it.
create table raw_veracore.warehouse_orders__items as
select id, 'Blanket' as title, cast(null as bigint) as order_line_number,
    cast(2 as bigint) as order_quantity, cast(2 as bigint) as quantity_to_ship,
    'w501' as _dlt_parent_id, index as _dlt_list_idx
from (values ('BLANKET-1', cast(0 as bigint)), ('THROW-2', 1)) as items(id, index);

create table raw_veracore.packages as
select '90501' as pick_slip_id, {NULL} as store_id,
    void as void_indicator, {NULL} as utc_void_date,
    '2026-01-03T15:00:00Z' as shipping__utc_recorded_as_shipped,
    '2026-01-03T00:00:00' as shipping__utc_shipped_date_time,
    'UPS' as shipping__freight_carrier, 'Ground' as shipping__freight_service,
    'U11' as shipping__freight_code, '1Z' || key as shipping__tracking_number,
    'Provo' as shipping__ship_to__city, 'UT' as shipping__ship_to__state,
    '84601' as shipping__ship_to__postal_code, 'US' as shipping__ship_to__country,
    'LOLAPA' as shipping__ship_from__warehouse_system_id,
    cast(7.25 as decimal(38, 9)) as shipping__freight__actual_freight,
    cast(7.95 as decimal(38, 9)) as shipping__freight__published_freight,
    cast(7.95 as decimal(38, 9)) as shipping__freight__marked_up_freight,
    'Large Box' as packing__package_type,
    cast(4.5 as decimal(38, 9)) as packing__package_weight,
    'LBS' as packing__weight_type, {_order("order__", "1")}, 'p' || key as _dlt_id
from (values ('701', '0'), ('702', '1')) as keys(key, void);

create table raw_veracore.packages__items as
select 'BLANKET-1' as id, 'Blanket' as title, cast(1 as bigint) as order_line_number,
    cast(2 as bigint) as order_quantity, cast(1 as bigint) as shipping_unit_quantity,
    'p' || key as _dlt_parent_id, cast(0 as bigint) as _dlt_list_idx
from (values ('701'), ('702')) as keys(key);

create table raw_veracore.canceled_orders as
select {_order("", "2", "'2026-01-04T09:30:00Z'")}, 'c2' as _dlt_id;

create table raw_veracore.canceled_orders__items as
select 'THROW-2' as id, 'Throw' as title, cast(1 as bigint) as order_line_number,
    cast(1 as bigint) as order_quantity, cast(1 as bigint) as canceled_quantity,
    cast(0 as bigint) as shipped_quantity, 'c2' as _dlt_parent_id,
    cast(0 as bigint) as _dlt_list_idx;

create table raw_veracore.offers as
select 'BLANKET-1' as id, 'Blanket' as title,
    '2016-06-20T14:09:55.67' as offer_created_server_date_time,
    'Each' as unit_of_measure, 'Product List' as bill_of_materials_type,
    '2016-06-20T00:00:00' as status__start_date, {NULL} as status__end_date,
    '1' as status__inactive__indicator,
    cast('[{{"Branch": 1}}]' as json) as category_paths,
    cast('[]' as json) as custom_categories;

create table raw_veracore.inventory as
select 'BLANKET-1' as id, 'Blanket' as title, 'Each' as unit_of_measure,
    'i1' as _dlt_id;

create table raw_veracore.inventory__warehouse_balances as
select house as warehouse_system_id, house || ' warehouse' as warehouse_name,
    available, available + 3 as available_with_reserved,
    'i1' as _dlt_parent_id, index as _dlt_list_idx
from (values ('LOLAPA', cast(21 as bigint), cast(0 as bigint)),
    ('LOLATX', 0, 1)) as balances(house, available, index);
"""


def build(raw: Path, monkeypatch: pytest.MonkeyPatch, extra: str = "") -> None:
    with duckdb.connect(str(raw)) as db:
        _ = db.execute(RAW + extra)
    _ = build_sources(monkeypatch, raw, "veracore", namespace="veracore")


def test_text_becomes_typed_and_keyed(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "veracore.duckdb"
    build(raw, monkeypatch)

    assert rows(
        raw,
        "select warehouse_order_id, order_id, is_drop_ship, is_rush_order, "
        "cast(created_at as varchar), cast(ordered_at as varchar), "
        "cast(uploaded_at as varchar), is_canceled, cast(canceled_at as varchar) "
        "from veracore_staging.stg_veracore__warehouse_orders order by 1",
    ) == [
        ("501", "1", False, False, "2026-01-02 10:00:00.5")
        + ("2026-01-01 08:00:00.25", "2026-01-01 08:01:00", False, None),
        ("502", "2", False, False, "2026-01-02 10:00:00.5")
        + ("2026-01-01 08:00:00.25", "2026-01-01 08:01:00", True)
        + ("2026-01-04 09:30:00",),
    ]
    assert rows(
        raw,
        "select warehouse_order_id, item_index, order_line_number, offer_id, "
        "quantity_to_ship from veracore_staging.stg_veracore__warehouse_order_items "
        "order by 2",
    ) == [("501", 0, None, "BLANKET-1", 2), ("501", 1, None, "THROW-2", 2)]
    assert rows(
        raw,
        "select is_inactive, offer_id, cast(created_at_server_time as varchar) "
        "from veracore_staging.stg_veracore__offers",
    ) == [(True, "BLANKET-1", "2016-06-20 14:09:55.67")]
    assert rows(
        raw,
        "select warehouse_system_id, available_quantity, "
        "available_with_reserved_quantity "
        "from veracore_staging.stg_veracore__inventory order by 1",
    ) == [("LOLAPA", 21, 24), ("LOLATX", 0, 3)]
    assert rows(
        raw,
        "select order_id, offer_id, quantity_canceled "
        "from veracore_staging.stg_veracore__canceled_order_items",
    ) == [("2", "THROW-2", 1)]


def test_a_voided_package_is_left_out(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "veracore.duckdb"
    build(raw, monkeypatch)

    assert rows(
        raw,
        "select package_id, actual_freight_amount, cast(recorded_as_shipped_at "
        "as varchar) from veracore_staging.stg_veracore__packages",
    ) == [("p701", Decimal("7.25"), "2026-01-03 15:00:00")]
    assert rows(
        raw,
        "select package_id, item_index, quantity_in_package "
        "from veracore_staging.stg_veracore__package_items",
    ) == [("p701", 0, 1)]
    # Raw keeps the voided package.
    assert rows(raw, "select count(*) from raw_veracore.packages") == [(2,)]


def test_a_repeated_key_fails_the_build(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    raw = tmp_path / "veracore.duckdb"
    with pytest.raises(RuntimeError, match="stg_veracore__offers_offer_id"):
        build(
            raw,
            monkeypatch,
            "insert into raw_veracore.offers select * from raw_veracore.offers;",
        )
