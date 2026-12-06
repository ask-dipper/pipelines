with records as (
    select * from {{ source('shopify_discounts', 'discounts__buyers') }}
)

select
    records.shop_id,
    records.discount_id,
    cast(records.position as bigint) as buyer_position,
    records.buyer_id
from records
