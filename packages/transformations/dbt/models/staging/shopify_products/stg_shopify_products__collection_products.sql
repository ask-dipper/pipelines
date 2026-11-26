with children as (
    select * from {{ source('shopify_products', 'collections__products') }}
)

select
    children.shop_id,
    children.collection_id,
    children.product_id,
    cast(children.position as bigint) as product_position
from children
