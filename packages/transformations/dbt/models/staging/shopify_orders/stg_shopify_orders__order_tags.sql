-- Source order tags. An order with no rows here has no tags.
with source as (
    select * from {{ source('shopify_orders', 'orders__tags') }}
)

select
    shop_id,
    order_id,
    tag,
    lower(trim(tag)) as normalized_tag
from source
