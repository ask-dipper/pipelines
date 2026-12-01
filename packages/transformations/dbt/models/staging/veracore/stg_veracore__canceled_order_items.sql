-- Every enabled VeraCore system (ADR 0067); keys are unique per connection.
with items as (
    {{ union_connections('veracore', 'canceled_orders__items') }}
),

orders as (
    {{ union_connections('veracore', 'canceled_orders') }}
)

select
    orders.connection,
    orders.order_id,
    items._dlt_list_idx as item_index,
    items.order_line_number,
    items.id as offer_id,
    items.title as offer_title,
    items.order_quantity as quantity_ordered,
    items.canceled_quantity as quantity_canceled,
    items.shipped_quantity as quantity_shipped
from items
inner join orders
    on
        items.connection = orders.connection
        and items._dlt_parent_id = orders._dlt_id
