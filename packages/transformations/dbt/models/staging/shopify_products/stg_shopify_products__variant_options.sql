with options as (
    select *
    from
        {{ source('shopify_products', 'products__variants__selected_options') }}
),

observations as (
    select * from {{ source('shopify_products', 'product_observations') }}
),

sweeps as (
    select
        shop_id,
        max(observed_started_at) as swept_at
    from {{ source('shopify_products', 'product_batch_evidence') }}
    where
        entity = 'products'
        and is_full_sweep
        and completeness = 'complete'
    group by shop_id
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
left join sweeps
    on options.shop_id = sweeps.shop_id
-- A product the latest complete full sweep did not read is one Shopify no
-- longer has.
where
    sweeps.swept_at is null
    or observations._observed_at >= sweeps.swept_at
