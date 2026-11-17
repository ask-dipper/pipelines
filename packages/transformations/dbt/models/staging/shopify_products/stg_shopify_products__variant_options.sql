with options as (
    select *
    from
        {{ source('shopify_products', 'products__variants__selected_options') }}
),

observations as (
    select * from {{ source('shopify_products', 'product_observations') }}
)

select
    options.shop_id,
    options.product_id,
    {{ utc_timestamp('options.product_updated_at') }} as product_updated_at,
    options.variant_id,
    cast(options.position as bigint) as option_position,
    options.option_name,
    options.option_value,
    options.option_value_id
from options
inner join observations
    on
        options.shop_id = observations.shop_id
        and options.product_id = observations.product_id
        and options.product_updated_at = observations.updated_at
