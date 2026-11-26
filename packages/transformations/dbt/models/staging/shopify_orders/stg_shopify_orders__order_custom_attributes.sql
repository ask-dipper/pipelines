with source as (
    select * from {{ source('shopify_orders', 'orders__custom_attributes') }}
),

renamed as (
    select
        shop_id,
        order_id,
        cast(position as bigint) as attribute_position,
        key as attribute_key,
        value as attribute_value
    from source
)

select * from renamed
