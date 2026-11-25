with records as (
    select * from {{ source('shopify_discounts', 'discounts__items') }}
),

-- Discounts Shopify still has: the snapshot each load replaces.
current_discounts as (
    select
        shop_id,
        discount_id
    from {{ source('shopify_discounts', 'discount_ids') }}
)

select
    records.shop_id,
    records.discount_id,
    records.side,
    cast(records.position as bigint) as item_position,
    records.item_id
from records
where exists (
    select 1
    from current_discounts
    where
        current_discounts.shop_id = records.shop_id
        and current_discounts.discount_id = records.discount_id
)
