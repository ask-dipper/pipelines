with items as (
    select * from {{ source('veracore', 'packages__items') }}
),

packages as (
    select * from {{ source('veracore', 'packages') }}
)

select
    packages.shipping_unit_id as package_id,
    items.order_line_number,
    packages.order__order_id as order_id,
    items.id as offer_id,
    items.title as offer_title,
    items.order_quantity as quantity_ordered,
    items.shipping_unit_quantity as quantity_in_package
from items
inner join packages on items._dlt_parent_id = packages._dlt_id
-- A voided package never shipped; raw keeps it.
where coalesce(lower(packages.void_indicator), '0') not in ('1', 'true')
