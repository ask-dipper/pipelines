with items as (
    select * from {{ source('veracore', 'canceled_orders__items') }}
),

orders as (
    select * from {{ source('veracore', 'canceled_orders') }}
)

select
    orders.order_id,
    items._dlt_list_idx as item_index,
    items.order_line_number,
    items.id as offer_id,
    items.title as offer_title,
    items.order_quantity as quantity_ordered,
    items.canceled_quantity as quantity_canceled,
    items.shipped_quantity as quantity_shipped
from items
inner join orders on items._dlt_parent_id = orders._dlt_id
