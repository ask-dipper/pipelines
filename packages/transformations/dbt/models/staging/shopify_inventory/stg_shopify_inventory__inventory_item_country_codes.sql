with children as (
    select *
    from {{ source(
        'shopify_inventory',
        'inventory_items__country_harmonized_system_codes'
    ) }}
)

select
    children.shop_id,
    children.inventory_item_id,
    cast(children.position as bigint) as code_position,
    children.country_code,
    children.harmonized_system_code
from children
