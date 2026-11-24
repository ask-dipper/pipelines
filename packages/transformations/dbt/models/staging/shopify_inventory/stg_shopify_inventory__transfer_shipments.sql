with children as (
    select *
    from {{ source('shopify_inventory', 'inventory_transfers__shipments') }}
),

parents as (
    select * from {{ ref('stg_shopify_inventory__transfers') }}
)

select
    children.shop_id,
    children.inventory_transfer_id,
    {{ utc_timestamp('children.inventory_transfer_updated_at') }}
        as inventory_transfer_updated_at,
    cast(children.position as bigint) as shipment_position,
    children.inventory_shipment_id
from children
-- Only the children of the current version of a record Shopify still has.
inner join parents
    on
        children.shop_id = parents.shop_id
        and children.inventory_transfer_id = parents.inventory_transfer_id
        and
        {{ utc_timestamp('children.inventory_transfer_updated_at') }}
        = parents.updated_at
