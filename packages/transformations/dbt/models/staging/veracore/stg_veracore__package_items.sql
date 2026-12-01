-- Every enabled VeraCore system (ADR 0067); keys are unique per connection.
with items as (
    {{ union_connections('veracore', 'packages__items') }}
),

packages as (
    {{ union_connections('veracore', 'packages') }}
)

select
    packages.connection,
    packages._dlt_id as package_id,
    items._dlt_list_idx as item_index,
    items.order_line_number,
    packages.order__order_id as order_id,
    items.id as offer_id,
    items.title as offer_title,
    items.order_quantity as quantity_ordered,
    items.shipping_unit_quantity as quantity_in_package
from items
inner join packages
    on
        items.connection = packages.connection
        and items._dlt_parent_id = packages._dlt_id
-- A voided package never shipped; raw keeps it.
where coalesce(lower(packages.void_indicator), '0') not in ('1', 'true')
