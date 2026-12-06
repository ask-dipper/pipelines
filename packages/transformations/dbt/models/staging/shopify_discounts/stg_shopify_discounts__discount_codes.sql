with records as (
    select * from {{ source('shopify_discounts', 'discount_codes') }}
),

-- Discounts raw still has: each load of discount_ids deletes the others
-- from it, but a code is no child of its discount and stays.
current_discounts as (
    select
        shop_id,
        discount_id
    from {{ source('shopify_discounts', 'discounts') }}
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
