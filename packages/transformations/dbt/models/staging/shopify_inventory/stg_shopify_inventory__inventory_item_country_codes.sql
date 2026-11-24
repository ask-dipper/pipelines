with children as (
    select *
    from {{ source(
        'shopify_inventory',
        'inventory_items__country_harmonized_system_codes'
    ) }}
),

parents as (
    select * from {{ ref('stg_shopify_inventory__inventory_items') }}
)

select
    children.shop_id,
    children.inventory_item_id,
    {{ utc_timestamp('children.inventory_item_updated_at') }}
        as inventory_item_updated_at,
    cast(children.position as bigint) as code_position,
    children.country_code,
    children.harmonized_system_code
from children
-- Only the children of the current version of a record Shopify still has.
inner join parents
    on
        children.shop_id = parents.shop_id
        and children.inventory_item_id = parents.inventory_item_id
        and
        {{ utc_timestamp('children.inventory_item_updated_at') }}
        = parents.updated_at
