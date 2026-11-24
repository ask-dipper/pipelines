with source as (
    select *
    from {{ source('shopify_orders', 'orders__fulfillment_orders__lines') }}
),

renamed as (
    select
        shop_id,
        order_id,
        fulfillment_order_id,
        fulfillment_order_line_item_id,
        line_item_id,
        cast(total_quantity as bigint) as total_quantity,
        cast(remaining_quantity as bigint) as remaining_quantity
    from source
)

select * from renamed
