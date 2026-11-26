with children as (
    select * from {{ source('shopify_products', 'products__option_values') }}
)

select
    children.shop_id,
    children.product_id,
    children.option_id,
    children.option_name,
    cast(children.option_position as bigint) as option_position,
    children.option_value_id,
    children.option_value,
    cast(children.position as bigint) as option_value_position,
    children.has_variants
from children
