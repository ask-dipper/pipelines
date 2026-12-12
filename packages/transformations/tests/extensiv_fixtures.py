"""Raw Extensiv tables shaped like the loader's output: typed columns, times
already UTC, and lines and packages as nested tables. Each connection loads
its own dataset, raw_extensiv_<name> (ADR 0067)."""

TS = "timestamp with time zone"
DEC = "decimal(38, 9)"

RAW = f"""
set TimeZone = 'UTC';
create schema RAW_SCHEMA;
create table RAW_SCHEMA.orders as
select cast(key as bigint) as read_only__order_id, '#' || key as reference_num,
    'INV1' as invoice_number,
    key as external_id, cast(null as varchar) as po_num,
    cast(null as varchar) as billing_code,
    cast(12 as bigint) as read_only__customer_identifier__id,
    cast(3 as bigint) as read_only__facility_identifier__id,
    'East' as read_only__facility_identifier__name,
    status as read_only__status, status = 1 as read_only__is_closed,
    true as read_only__fully_allocated,
    cast('2026-01-01 14:00:00+00' as {TS}) as read_only__creation_date,
    cast('2026-01-02 17:30:00.123456+00' as {TS}) as read_only__last_modified_date,
    cast(null as {TS}) as read_only__pick_done_date,
    cast(null as {TS}) as read_only__pack_done_date,
    cast('2026-01-02 17:00:00+00' as {TS}) as read_only__process_date,
    cast(null as {TS}) as earliest_ship_date, cast(null as {TS}) as ship_cancel_date,
    'UPS' as routing_info__carrier, 'Ground' as routing_info__mode,
    'UPSN' as routing_info__scac_code, '1Z' || key as routing_info__tracking_number,
    'Philadelphia' as ship_to__city, 'PA' as ship_to__state,
    '19103' as ship_to__zip, 'US' as ship_to__country,
    cast(2 as {DEC}) as num_units1, cast(1.5 as {DEC}) as total_weight,
    cast(null as {DEC}) as total_volume,
    cast(4.95 as {DEC}) as fulfill_inv_info__fulfill_inv_shipping_and_handling,
    cast(0 as {DEC}) as fulfill_inv_info__fulfill_inv_tax,
    cast(0 as {DEC}) as fulfill_inv_info__fulfill_inv_discount_amount,
    'o' || key as _dlt_id
from (values ('101', cast(1 as bigint)), ('102', 2)) as keys(key, status);

create table RAW_SCHEMA.orders__items as
select cast(800 + idx as bigint) as read_only__order_item_id,
    cast(null as varchar) as external_id, cast(41 as bigint) as item_identifier__id,
    'BLANKET-1' as item_identifier__sku, cast(null as varchar) as qualifier,
    'Each' as read_only__unit_identifier__name, cast(2 as {DEC}) as qty,
    cast(1 as bigint) as allocated_primary_qty,
    cast(2 as {DEC}) as read_only__original_primary_qty,
    cast(null as {DEC}) as secondary_qty, true as read_only__fully_allocated,
    false as is_insert, cast(null as {DEC}) as fulfill_inv_sale_price,
    cast(1.5 as {DEC}) as weight_imperial, cast(0.68 as {DEC}) as weight_metric,
    parent as _dlt_parent_id, cast(idx as bigint) as _dlt_list_idx
from (values ('o101', 0), ('o101', 1), ('o102', 2)) as lines(parent, idx);

create table RAW_SCHEMA.order_billing as select * from RAW_SCHEMA.orders;
create table RAW_SCHEMA.order_billing__charges as
select 'o101' as _dlt_parent_id, charge::bigint as charge_index,
    detail::bigint as detail_index, 2::bigint as charge_type,
    amount::{DEC} as subtotal, 'Pick' as charge_label, 'BLANKET-1' as sku,
    'Each' as unit_description, rate::{DEC} as charge_per_unit,
    units::{DEC} as num_units
from (values (0, 0, 8, 2.5, 2), (0, 1, 8, 3, null), (1, 0, 7, null, null),
    (2, 0, 4, null, null), (2, 1, 4, null, null))
    as c(charge, detail, amount, rate, units);

-- Order 102 was canceled and never shipped, so it has no package.
create table RAW_SCHEMA.orders__packages as
select cast(701 as bigint) as package_id, cast(1 as bigint) as package_type_id,
    'Box' as package_def_identifier__name,
    'Parcel-701' as tracking_number, 'FedEx' as carrier,
    cast('2026-01-02 17:00:00+00' as {TS}) as ship_date,
    'C101' as carton_id, cast(555 as bigint) as ucc128,
    cast(10 as {DEC}) as length, cast(8 as {DEC}) as width,
    cast(4 as {DEC}) as height, cast(1.5 as {DEC}) as weight, false as cod,
    cast('2026-01-02 16:45:00+00' as {TS}) as create_date,
    'o101' as _dlt_parent_id, cast(0 as bigint) as _dlt_list_idx;

create table RAW_SCHEMA.receivers as
select cast(5 as bigint) as read_only__receiver_id, 'R5' as reference_num,
    'PO-5' as po_num, cast(12 as bigint) as read_only__customer_identifier__id,
    cast(3 as bigint) as read_only__facility_identifier__id,
    'East' as read_only__facility_identifier__name,
    cast(1 as bigint) as read_only__status,
    cast(1 as bigint) as read_only__receiver_type, 'FedEx Freight' as carrier,
    'BOL5' as bill_of_lading, 'T5' as trailer_number, 'S5' as seal_number,
    cast('2026-01-01 13:00:00+00' as {TS}) as read_only__creation_date,
    cast('2026-01-02 15:00:00+00' as {TS}) as read_only__last_modified_date,
    cast(null as {TS}) as expected_date,
    cast('2026-01-02 05:00:00+00' as {TS}) as arrival_date, 'r5' as _dlt_id;

create table RAW_SCHEMA.receivers__items as
select cast(905 as bigint) as read_only__receive_item_id,
    cast(41 as bigint) as item_identifier__id, 'BLANKET-1' as item_identifier__sku,
    '' as qualifier, 'Each' as read_only__unit_identifier__name,
    cast(24 as {DEC}) as qty, cast(null as {DEC}) as secondary_qty,
    'A-01' as location_info__display, false as on_hold,
    cast(null as {DEC}) as weight_imperial, cast(null as {DEC}) as weight_metric,
    cast(null as {TS}) as read_only__fully_shipped_date,
    'r5' as _dlt_parent_id, cast(0 as bigint) as _dlt_list_idx;

create table RAW_SCHEMA.stock as
select cast(3 as bigint) as facility_id, cast(item as bigint) as item_identifier__id,
    'SKU-' || item as item_identifier__sku, cast(null as varchar) as qualifier,
    cast(30 as {DEC}) as total_received, cast(23 as {DEC}) as on_hand,
    cast(2 as {DEC}) as allocated, cast(1 as {DEC}) as on_hold,
    cast(20 as {DEC}) as available
from (values (41), (42)) as items(item);
"""


def raw_tables(schema: str) -> str:
    """The raw tables one Extensiv connection loads into ``schema``."""
    return RAW.replace("RAW_SCHEMA", schema)
