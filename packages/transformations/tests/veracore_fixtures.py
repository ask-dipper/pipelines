"""Raw VeraCore tables shaped like the loader's output: its times and flags
as text, nested lists as child tables. Each connection loads its own dataset,
raw_<name> (ADR 0067)."""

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
create schema RAW_SCHEMA;
create table RAW_SCHEMA.warehouse_orders as
select key as warehouse_order_id, '90' || key as pick_slip_id,
    -- VeraCore writes some times with an offset, some without.
    '2026-01-02T05:00:00.5-05:00' as warehouse_order_utc_created_date,
    'WHEAST' as facility__id, 'Pennsylvania' as facility__name,
    '0' as drop_ship__indicator, {_order("order__", "1")}, 'w' || key as _dlt_id
from (values ('501'), ('502')) as keys(key);
update RAW_SCHEMA.warehouse_orders set order__order_id = '2'
where warehouse_order_id = '502';

-- VeraCore often leaves an item's line number empty; its place in the
-- list keys it.
create table RAW_SCHEMA.warehouse_orders__items as
select id, 'Blanket' as title, cast(null as bigint) as order_line_number,
    cast(2 as bigint) as order_quantity, cast(2 as bigint) as quantity_to_ship,
    'w501' as _dlt_parent_id, index as _dlt_list_idx
from (values ('BLANKET-1', cast(0 as bigint)), ('THROW-2', 1)) as items(id, index);

create table RAW_SCHEMA.packages as
select '90501' as pick_slip_id, {NULL} as store_id,
    void as void_indicator, {NULL} as utc_void_date,
    '2026-01-03T15:00:00Z' as shipping__utc_recorded_as_shipped,
    '2026-01-03T00:00:00' as shipping__utc_shipped_date_time,
    'UPS' as shipping__freight_carrier, 'Ground' as shipping__freight_service,
    'U11' as shipping__freight_code, '1Z' || key as shipping__tracking_number,
    'Provo' as shipping__ship_to__city, 'UT' as shipping__ship_to__state,
    '84601' as shipping__ship_to__postal_code, 'US' as shipping__ship_to__country,
    'WHEAST' as shipping__ship_from__warehouse_system_id,
    cast(7.25 as decimal(38, 9)) as shipping__freight__actual_freight,
    cast(7.95 as decimal(38, 9)) as shipping__freight__published_freight,
    cast(7.95 as decimal(38, 9)) as shipping__freight__marked_up_freight,
    'Large Box' as packing__package_type,
    cast(4.5 as decimal(38, 9)) as packing__package_weight,
    'LBS' as packing__weight_type, {_order("order__", "1")}, 'p' || key as _dlt_id
from (values ('701', '0'), ('702', '1')) as keys(key, void);

create table RAW_SCHEMA.packages__items as
select 'BLANKET-1' as id, 'Blanket' as title, cast(1 as bigint) as order_line_number,
    cast(2 as bigint) as order_quantity, cast(1 as bigint) as shipping_unit_quantity,
    'p' || key as _dlt_parent_id, cast(0 as bigint) as _dlt_list_idx
from (values ('701'), ('702')) as keys(key);

create table RAW_SCHEMA.canceled_orders as
select {_order("", "2", "'2026-01-04T09:30:00Z'")}, 'c2' as _dlt_id;

create table RAW_SCHEMA.canceled_orders__items as
select 'THROW-2' as id, 'Throw' as title, cast(1 as bigint) as order_line_number,
    cast(1 as bigint) as order_quantity, cast(1 as bigint) as canceled_quantity,
    cast(0 as bigint) as shipped_quantity, 'c2' as _dlt_parent_id,
    cast(0 as bigint) as _dlt_list_idx;

create table RAW_SCHEMA.offers as
select 'BLANKET-1' as id, 'Blanket' as title,
    '2016-06-20T14:09:55.67' as offer_created_server_date_time,
    'Each' as unit_of_measure, 'Product List' as bill_of_materials_type,
    '2016-06-20T00:00:00' as status__start_date, {NULL} as status__end_date,
    '1' as status__inactive__indicator,
    cast('[{{"Branch": 1}}]' as json) as category_paths,
    cast('[]' as json) as custom_categories;

create table RAW_SCHEMA.inventory as
select 'BLANKET-1' as id, 'Blanket' as title, 'Each' as unit_of_measure,
    'i1' as _dlt_id;

create table RAW_SCHEMA.inventory__warehouse_balances as
select house as warehouse_system_id, house || ' warehouse' as warehouse_name,
    available, available + 3 as available_with_reserved,
    'i1' as _dlt_parent_id, index as _dlt_list_idx
from (values ('WHEAST', cast(21 as bigint), cast(0 as bigint)),
    ('WHWEST', 0, 1)) as balances(house, available, index);
"""


def raw_tables(schema: str) -> str:
    """The raw tables one VeraCore connection loads into ``schema``."""
    return RAW.replace("RAW_SCHEMA", schema)
