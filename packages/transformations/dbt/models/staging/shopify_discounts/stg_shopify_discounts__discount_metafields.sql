with records as (
    select * from {{ source('shopify_discounts', 'discounts__metafields') }}
)

select
    records.shop_id,
    records.discount_id,
    records.metafield_id,
    records.namespace as metafield_namespace,
    records.key as metafield_key,
    records.type as metafield_type,
    records.value as metafield_value,
    {{ utc_timestamp('records.created_at') }} as created_at,
    {{ utc_timestamp('records.updated_at') }} as updated_at
from records
