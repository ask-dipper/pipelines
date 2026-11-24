with children as (
    select * from {{ source('shopify_products', 'collections__metafields') }}
),

observations as (
    select * from {{ source('shopify_products', 'collection_observations') }}
),

sweeps as (
    select
        shop_id,
        max(observed_started_at) as swept_at
    from {{ source('shopify_products', 'product_batch_evidence') }}
    where
        entity = 'collections'
        and is_full_sweep
        and completeness = 'complete'
    group by shop_id
)

select
    children.shop_id,
    children.collection_id,
    {{ utc_timestamp('children.collection_updated_at') }}
        as collection_updated_at,
    children.metafield_id,
    children.namespace as metafield_namespace,
    children.key as metafield_key,
    children.type as metafield_type,
    children.value as metafield_value,
    {{ utc_timestamp('children.created_at') }} as created_at,
    {{ utc_timestamp('children.updated_at') }} as updated_at
from children
inner join observations
    on
        children.shop_id = observations.shop_id
        and children.collection_id = observations.collection_id
        and children.collection_updated_at = observations.updated_at
left join sweeps
    on children.shop_id = sweeps.shop_id
-- A collection the latest complete full sweep did not read is one Shopify no
-- longer has.
where
    sweeps.swept_at is null
    or observations._observed_at >= sweeps.swept_at
