with children as (
    select * from {{ source('shopify_products', 'collections__publications') }}
)

select
    children.shop_id,
    children.collection_id,
    children.publication_id,
    children.is_published,
    {{ utc_timestamp('children.published_at') }} as published_at
from children
