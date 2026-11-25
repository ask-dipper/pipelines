with source as (
    select * from {{ source('shopify_orders', 'orders__fulfillments') }}
),

renamed as (
    select
        shop_id,
        order_id,
        fulfillment_id,
        name as fulfillment_name,
        status as fulfillment_status,
        display_status,
        {{ utc_timestamp('created_at') }} as created_at,
        {{ utc_timestamp('updated_at') }} as updated_at,
        {{ utc_timestamp('delivered_at') }} as delivered_at,
        {{ utc_timestamp('estimated_delivery_at') }} as estimated_delivery_at,
        {{ utc_timestamp('in_transit_at') }} as in_transit_at,
        cast(total_quantity as bigint) as total_quantity,
        location_id,
        service_handle,
        service_name
    from source
)

select * from renamed
