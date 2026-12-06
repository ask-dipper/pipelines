with records as (
    select * from {{ source('shopify_discounts', 'discounts__countries') }}
)

select
    records.shop_id,
    records.discount_id,
    cast(records.position as bigint) as country_position,
    records.country_code
from records
