with records as (
    select * from {{ source('shopify_discounts', 'discounts__metafields') }}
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
    records.metafield_id,
    records.namespace as metafield_namespace,
    records.key as metafield_key,
    records.type as metafield_type,
    records.value as metafield_value,
    {{ utc_timestamp('records.created_at') }} as created_at,
    {{ utc_timestamp('records.updated_at') }} as updated_at
from records
where exists (
    select 1
    from current_discounts
    where
        current_discounts.shop_id = records.shop_id
        and current_discounts.discount_id = records.discount_id
)
