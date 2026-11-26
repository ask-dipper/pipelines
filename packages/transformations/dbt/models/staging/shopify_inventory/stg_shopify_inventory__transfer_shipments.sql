with children as (
    select *
    from {{ source('shopify_inventory', 'inventory_transfers__shipments') }}
)

select
    children.shop_id,
    children.inventory_transfer_id,
    cast(children.position as bigint) as shipment_position,
    children.inventory_shipment_id
from children
