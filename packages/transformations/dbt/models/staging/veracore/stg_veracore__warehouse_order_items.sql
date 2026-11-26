with items as (
    select * from {{ source('veracore', 'warehouse_orders__items') }}
),

orders as (
    select * from {{ source('veracore', 'warehouse_orders') }}
)

select
    orders.warehouse_order_id,
    items._dlt_list_idx as item_index,
    items.order_line_number,
    orders.order__order_id as order_id,
    items.id as offer_id,
    items.title as offer_title,
    items.order_quantity as quantity_ordered,
    items.quantity_to_ship
from items
inner join orders on items._dlt_parent_id = orders._dlt_id
