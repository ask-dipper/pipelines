with children as (
    select *
    from {{ source('shopify_inventory', 'inventory_shipments__line_items') }}
)

select
    children.shop_id,
    children.inventory_shipment_id,
    children.line_item_id,
    children.inventory_item_id,
    cast(children.quantity as bigint) as quantity,
    cast(children.accepted_quantity as bigint) as accepted_quantity,
    cast(children.rejected_quantity as bigint) as rejected_quantity,
    cast(children.canceled_quantity as bigint) as canceled_quantity,
    cast(children.unreceived_quantity as bigint) as unreceived_quantity,
    {{ utc_timestamp('children.created_at') }} as created_at
from children
