with records as (
    select * from {{ source('shopify_discounts', 'discount_codes') }}
),

-- Discounts Shopify has: raw discounts, which each load of discount_ids
-- prunes, and that snapshot, which lists live discounts no discounts window
-- has read. A code is no child of its discount, so pruning leaves it in raw.
current_discounts as (
    select
        shop_id,
        discount_id
    from {{ source('shopify_discounts', 'discounts') }}
    union
    select
        shop_id,
        discount_id
    from {{ source('shopify_discounts', 'discount_ids') }}
)

select
    records.shop_id,
    records.code_id,
    records.discount_id,
    records.code,
    {{ utc_timestamp('records.created_at') }} as created_at,
    records.created_by_app_id
from records
where exists (
    select 1
    from current_discounts
    where
        current_discounts.shop_id = records.shop_id
        and current_discounts.discount_id = records.discount_id
)
