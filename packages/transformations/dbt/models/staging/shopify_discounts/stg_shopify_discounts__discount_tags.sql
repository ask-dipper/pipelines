with records as (
    select * from {{ source('shopify_discounts', 'discounts__tags') }}
)

select
    records.shop_id,
    records.discount_id,
    cast(records.position as bigint) as tag_position,
    records.tag
from records
