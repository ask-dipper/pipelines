with children as (
    select * from {{ source('shopify_inventory', 'inventory_transfers__tags') }}
)

select
    children.shop_id,
    children.inventory_transfer_id,
    cast(children.position as bigint) as tag_position,
    children.tag
from children
