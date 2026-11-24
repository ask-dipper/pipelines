with children as (
    select * from {{ source('shopify_products', 'products__publications') }}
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
    children.shop_id,
    children.product_id,
    {{ utc_timestamp('children.product_updated_at') }} as product_updated_at,
    children.publication_id,
    children.is_published,
    {{ utc_timestamp('children.published_at') }} as published_at
from children
inner join observations
    on
        children.shop_id = observations.shop_id
        and children.product_id = observations.product_id
        and children.product_updated_at = observations.updated_at
left join sweeps
    on children.shop_id = sweeps.shop_id
-- A product the latest complete full sweep did not read is one Shopify no
-- longer has.
where
    sweeps.swept_at is null
    or observations._observed_at >= sweeps.swept_at
