with source as (
    select * from {{ source('shopify_orders', 'orders__lines') }}
),

renamed as (
    select
        shop_id,
        order_id,
        line_item_id,
        sku,
        name as line_name,
        title,
        variant_title,
        product_id,
        variant_id,
        is_gift_card,
        cast(quantity as bigint) as order_line_quantity,
        cast(current_quantity as bigint) as current_quantity,
        original_unit_price_shop_amount,
        original_unit_price_presentment_amount,
        discounted_total_shop_amount,
        discounted_total_presentment_amount,
        cast(unfulfilled_quantity as bigint) as unfulfilled_quantity,
        cast(non_fulfillable_quantity as bigint) as non_fulfillable_quantity,
        requires_shipping as is_shipping_required
    from source
)

select * from renamed
