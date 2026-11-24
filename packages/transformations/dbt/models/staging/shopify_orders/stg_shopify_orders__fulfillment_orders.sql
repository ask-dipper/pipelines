with source as (
    select * from {{ source('shopify_orders', 'orders__fulfillment_orders') }}
),

renamed as (
    select
        shop_id,
        order_id,
        fulfillment_order_id,
        status as fulfillment_order_status,
        request_status,
        {{ utc_timestamp('created_at') }} as created_at,
        {{ utc_timestamp('updated_at') }} as updated_at,
        {{ utc_timestamp('fulfill_at') }} as fulfill_at,
        {{ utc_timestamp('fulfill_by') }} as fulfill_by,
        assigned_location_id,
        assigned_location_name,
        delivery_method_type,
        delivery_service_code,
        delivery_presented_name
    from source
)

select * from renamed
