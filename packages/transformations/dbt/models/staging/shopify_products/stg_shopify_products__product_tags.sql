with children as (
    select * from {{ source('shopify_products', 'products__tags') }}
)

select
    children.shop_id,
    children.product_id,
    cast(children.position as bigint) as tag_position,
    children.tag
from children
