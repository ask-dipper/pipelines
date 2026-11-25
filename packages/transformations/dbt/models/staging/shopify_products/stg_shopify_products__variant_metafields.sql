with children as (
    select *
    from
        {{ source('shopify_products', 'products__variants__metafields') }}
)

select
    children.shop_id,
    children.product_id,
    children.variant_id,
    children.metafield_id,
    children.namespace as metafield_namespace,
    children.key as metafield_key,
    children.type as metafield_type,
    children.value as metafield_value,
    {{ utc_timestamp('children.created_at') }} as created_at,
    {{ utc_timestamp('children.updated_at') }} as updated_at
from children
