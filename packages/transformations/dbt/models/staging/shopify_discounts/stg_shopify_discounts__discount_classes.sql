with records as (
    select * from {{ source('shopify_discounts', 'discounts__classes') }}
)

select
    records.shop_id,
    records.discount_id,
    cast(records.position as bigint) as class_position,
    records.discount_class
from records
