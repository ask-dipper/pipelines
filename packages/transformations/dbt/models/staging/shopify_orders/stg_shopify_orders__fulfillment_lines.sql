with source as (
    select * from {{ source('shopify_orders', 'orders__fulfillments__lines') }}
),

renamed as (
    select
        shop_id,
        order_id,
        fulfillment_id,
        fulfillment_line_item_id,
        line_item_id,
        cast(quantity as bigint) as quantity
    from source
)

select * from renamed
