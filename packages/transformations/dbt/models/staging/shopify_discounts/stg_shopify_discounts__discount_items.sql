with records as (
    select * from {{ source('shopify_discounts', 'discounts__items') }}
)

select
    records.shop_id,
    records.discount_id,
    records.side,
    cast(records.position as bigint) as item_position,
    records.item_id
from records
