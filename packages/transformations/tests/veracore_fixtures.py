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

-- Order 9 is still unprocessed: no stream yet. Order 2 is a kit of two
-- products; order 9's offer lists none, so the loader made it its own.
create table RAW_SCHEMA.orders as
select key as id, {NULL} as purchase_order, '#' || key as reference_number,
    status as current_order_status,
    '2026-01-01T08:00:00.25' as order_dates__utc_order_date,
    '2026-01-01T03:00:01' as order_dates__server_date_captured,
    {NULL} as order_dates__needed_by_date,
    {NULL} as order_classification__customer_code,
    'Online' as order_classification__store,
    'Default' as order_classification__order_entry_view,
    stream as order_classification__order_processing_stream,
    'BFCM' as order_classification__campaign_id,
    'false' as order_classification__rush_order,
    'Web' as order_classification__source_type,
    'Shopify' as order_classification__source,
    {NULL} as order_classification__source_detail, 'o' || key as _dlt_id
from (values ('2', 'Complete', 'Default'), ('9', 'Unprocessed', null))
    as keys(key, status, stream);

create table RAW_SCHEMA.orders__products as
select cast(1 as bigint) as shipment_number,
    cast(1 as bigint) as shipping_unit_number, cast(1 as bigint) as line_number,
    offer as offer_id, offer as offer_title,
    cast(1 as bigint) as offer_quantity_ordered,
    cast(99.5 as decimal(38, 9)) as price, 'Each' as price_type,
    product as product_id, product as product_description, pieces as quantity_ordered,
    cast(null as decimal(38, 9)) as weight, 'oz' as weight_type,
    'UPS Ground' as requested_shipping_option, 'UPS' as requested_freight_carrier,
    'STANDARD' as requested_freight_service, 'U11' as requested_freight_code,
    'Provo' as ship_to_city, 'UT' as ship_to_state, '84601' as ship_to_postal_code,
    'US' as ship_to_country, parent as _dlt_parent_id, index as _dlt_list_idx
from (values ('BUNDLE-9', 'BLANKET-1', cast(1 as bigint), 'o2', cast(0 as bigint)),
    ('BUNDLE-9', 'PILLOW-3', 2, 'o2', 1), ('THROW-2', 'THROW-2', 1, 'o9', 0))
    as products(offer, product, pieces, parent, index);

-- A Dynamic Reporting report sends every value as text.
create table RAW_SCHEMA.inventory_balances as
select 'BLANKET-1' as product_id, 'Blanket' as product_description,
    'OWNER1' as product_owner_id, 'Owner One' as product_owner_description,
    house as product_warehouse_id, house || ' warehouse' as warehouse_description,
    'LOT-7' as product_version_id, '01/02/2026' as product_version_date,
    {NULL} as product_version_start_date, {NULL} as product_version_end_date,
    'Active' as product_version_status, '4' as product_reserved_quantity,
    on_hand as product_version_on_hand_quantity,
    '6' as product_version_marked_quantity,
    '3' as product_version_unavailable_quantity,
    '21' as product_version_available_quantity,
    {NULL} as warehouse_reorder_point, {NULL} as warehouse_reorder_amount,
    'b' || house || day as _dlt_id, cast(day as date) as _snapshot_date
from (values ('WHEAST', '1,030', '2026-01-02'), ('WHWEST', '30.00', '2026-01-02'),
    ('WHEAST', '1,100', '2026-01-01')) as balances(house, on_hand, day);

create table RAW_SCHEMA.backorders_detail as
select 'THROW-2' as product_id, 'Throw' as product_description, '9' as order_id,
    {NULL} as purchase_order, '#9' as reference_number,
    'WHEAST' as current_warehouse_id, 'WHEAST' as initial_warehouse_id,
    'Yes' as backordered_order_flag, '01/01/2026' as order_date,
    'Default' as stream, '2' as quantity_ordered, '0' as quantity_reserved,
    '0' as quantity_marked, '0' as quantity_shipped, '0' as quantity_canceled,
    '2' as quantity_backordered, 'Ground' as requested_service,
    'Provo' as ship_to_city, 'UT' as ship_to_state, '84601' as ship_to_postal_code,
    'US' as ship_to_country, 'k1' as _dlt_id;

create table RAW_SCHEMA.receipts as
select 'BLANKET-1' as product_id, 'Blanket' as product_description,
    {NULL} as product_owner_id, {NULL} as product_version_id,
    {NULL} as transaction_warehouse_description,
    '01/02/2026 09:15:00 AM' as transaction_date_time,
    'Receipt' as transaction_type_description, 'PO 77' as transaction_details,
    '40' as transaction_quantity, 'r1' as _dlt_id;
"""


def raw_tables(schema: str) -> str:
    """The raw tables one VeraCore connection loads into ``schema``."""
    return RAW.replace("RAW_SCHEMA", schema)
