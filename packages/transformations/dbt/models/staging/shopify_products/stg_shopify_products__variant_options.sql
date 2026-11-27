with options as (
    select *
    from
        {{ source('shopify_products', 'products__variants__selected_options') }}
)

select
    options.shop_id,
    options.product_id,
    options.variant_id,
    cast(options.position as bigint) as option_position,
    options.option_name,
    options.option_value,
    options.option_value_id
from options
