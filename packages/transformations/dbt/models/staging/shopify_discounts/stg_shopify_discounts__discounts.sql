with records as (
    select * from {{ source('shopify_discounts', 'discounts') }}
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
    {{ utc_timestamp('records.updated_at') }} as updated_at,
    records.method,
    records.discount_type,
    records.title,
    {{ utc_timestamp('records.created_at') }} as created_at,
    {{ utc_timestamp('records.starts_at') }} as starts_at,
    {{ utc_timestamp('records.ends_at') }} as ends_at,
    records.combines_with_order_discounts,
    records.combines_with_product_discounts,
    records.combines_with_shipping_discounts,
    records.buyer_selection,
    records.applies_once_per_customer,
    cast(records.usage_limit as bigint) as usage_limit,
    cast(records.recurring_cycle_limit as bigint) as recurring_cycle_limit,
    cast(records.uses_per_order_limit as bigint) as uses_per_order_limit,
    records.applies_on_one_time_purchase,
    records.applies_on_subscription,
    records.gets_value_type,
    records.gets_percentage,
    records.gets_amount,
    records.gets_currency_code,
    records.gets_applies_on_each_item,
    records.gets_effect_type,
    cast(records.gets_quantity as bigint) as gets_quantity,
    records.gets_items_type,
    records.buys_value_type,
    cast(records.buys_quantity as bigint) as buys_quantity,
    records.buys_amount,
    records.buys_is_one_time_purchase,
    records.buys_is_subscription,
    records.buys_items_type,
    records.minimum_type,
    cast(records.minimum_quantity as bigint) as minimum_quantity,
    records.minimum_subtotal_amount,
    records.minimum_subtotal_currency_code,
    records.max_shipping_price_amount,
    records.max_shipping_price_currency_code,
    records.destination_type,
    records.destination_includes_rest_of_world,
    records.destination_all_countries,
    records.app_id,
    records.app_title,
    records.app_key,
    records.app_function_id,
    records.app_discount_title,
    records.app_discount_description
from records
where exists (
    select 1
    from current_discounts
    where
        current_discounts.shop_id = records.shop_id
        and current_discounts.discount_id = records.discount_id
)
