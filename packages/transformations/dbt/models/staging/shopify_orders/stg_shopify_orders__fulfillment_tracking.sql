with source as (
    select *
    from {{ source('shopify_orders', 'orders__fulfillments__tracking') }}
),

renamed as (
    select
        shop_id,
        order_id,
        fulfillment_id,
        cast(position as bigint) as tracking_position,
        company as tracking_company,
        number as tracking_number,
        url as tracking_url
    from source
)

select * from renamed
