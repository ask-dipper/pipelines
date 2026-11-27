with children as (
    select *
    from {{ source('shopify_inventory', 'inventory_transfers__line_items') }}
)

select
    children.shop_id,
    children.inventory_transfer_id,
    children.line_item_id,
    children.title,
    children.inventory_item_id,
    cast(children.total_quantity as bigint) as total_quantity,
    cast(children.shipped_quantity as bigint) as shipped_quantity,
    cast(
        children.picked_for_shipment_quantity as bigint
    ) as picked_for_shipment_quantity,
    cast(children.processable_quantity as bigint) as processable_quantity,
    cast(children.shippable_quantity as bigint) as shippable_quantity
from children
