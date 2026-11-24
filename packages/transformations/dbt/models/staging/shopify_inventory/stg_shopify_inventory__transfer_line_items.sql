with children as (
    select *
    from {{ source('shopify_inventory', 'inventory_transfers__line_items') }}
),

parents as (
    select * from {{ ref('stg_shopify_inventory__transfers') }}
)

select
    children.shop_id,
    children.inventory_transfer_id,
    {{ utc_timestamp('children.inventory_transfer_updated_at') }}
        as inventory_transfer_updated_at,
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
-- Only the children of the current version of a record Shopify still has.
inner join parents
    on
        children.shop_id = parents.shop_id
        and children.inventory_transfer_id = parents.inventory_transfer_id
        and
        {{ utc_timestamp('children.inventory_transfer_updated_at') }}
        = parents.updated_at
