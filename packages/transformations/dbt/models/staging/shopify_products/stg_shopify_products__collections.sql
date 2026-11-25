with records as (
    select * from {{ source('shopify_products', 'collections') }}
)

select
    records.shop_id,
    records.collection_id,
    {{ utc_timestamp('records.updated_at') }} as updated_at,
    records.legacy_id,
    records.title,
    records.handle,
    records.description_html,
    records.sort_order,
    records.template_suffix,
    records.seo_title,
    records.seo_description,
    records.image_url,
    records.image_alt_text,
    records.is_smart,
    records.are_rules_disjunctive,
    cast(records.product_count as bigint) as product_count,
    {{ utc_timestamp('records.created_at') }} as created_at
from records
