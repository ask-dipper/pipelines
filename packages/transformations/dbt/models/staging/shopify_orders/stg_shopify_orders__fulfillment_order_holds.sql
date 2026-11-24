with source as (
    select *
    from {{ source('shopify_orders', 'orders__fulfillment_orders__holds') }}
),

renamed as (
    select
        shop_id,
        order_id,
        fulfillment_order_id,
        cast(position as bigint) as hold_position,
        reason as hold_reason,
        reason_notes as hold_reason_notes
    from source
)

select * from renamed
