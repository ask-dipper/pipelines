with children as (
    select *
    from {{ source('shopify_inventory', 'inventory_shipments__line_items') }}
),

parents as (
    select * from {{ ref('stg_shopify_inventory__shipments') }}
)

select
    children.shop_id,
    children.inventory_shipment_id,
    {{ utc_timestamp('children.inventory_shipment_updated_at') }}
        as inventory_shipment_updated_at,
    children.line_item_id,
    children.inventory_item_id,
    cast(children.quantity as bigint) as quantity,
    cast(children.accepted_quantity as bigint) as accepted_quantity,
    cast(children.rejected_quantity as bigint) as rejected_quantity,
    cast(children.canceled_quantity as bigint) as canceled_quantity,
    cast(children.unreceived_quantity as bigint) as unreceived_quantity,
    {{ utc_timestamp('children.created_at') }} as created_at
from children
-- Only the children of the current version of a record Shopify still has.
inner join parents
    on
        children.shop_id = parents.shop_id
        and children.inventory_shipment_id = parents.inventory_shipment_id
        and
        {{ utc_timestamp('children.inventory_shipment_updated_at') }}
        = parents.updated_at
