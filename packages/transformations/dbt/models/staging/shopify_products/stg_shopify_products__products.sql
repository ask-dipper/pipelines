with records as (
    select * from {{ source('shopify_products', 'products') }}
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
    records.shop_id,
    records.product_id,
    {{ utc_timestamp('records.updated_at') }} as updated_at,
    records.legacy_id,
    records.title,
    records.handle,
    records.description_html,
    records.vendor,
    records.product_type,
    records.status,
    {{ utc_timestamp('records.created_at') }} as created_at,
    {{ utc_timestamp('records.published_at') }} as published_at,
    records.template_suffix,
    records.gift_card_template_suffix,
    records.is_gift_card,
    records.has_only_default_variant,
    records.has_out_of_stock_variants,
    records.has_variants_requiring_components,
    records.requires_selling_plan,
    records.tracks_inventory,
    cast(records.variant_count as bigint) as variant_count,
    cast(records.media_count as bigint) as media_count,
    records.online_store_url,
    records.online_store_preview_url,
    records.seo_title,
    records.seo_description,
    records.category_id,
    records.category_name,
    records.category_full_name,
    records.min_variant_price_amount,
    records.max_variant_price_amount,
    records.price_currency_code,
    records.min_variant_compare_at_price_amount,
    records.max_variant_compare_at_price_amount,
    records.compare_at_price_currency_code,
    records.combined_listing_role,
    records.featured_media_id,
    records._batch_id as source_batch_id,
    {{ utc_timestamp('records._observed_at') }} as source_observed_at,
    records._extraction_kind as source_extraction_kind,
    records.content_hash,
    records._query_version as source_query_version,
    cast(records._extraction_revision as bigint) as source_extraction_revision,
    records._api_version as source_api_version,
    {{ utc_timestamp('observations._observed_at') }}
        as source_last_observed_at
from records
inner join observations
    on
        records.shop_id = observations.shop_id
        and records.product_id = observations.product_id
        and records.updated_at = observations.updated_at
left join sweeps
    on records.shop_id = sweeps.shop_id
-- A record the latest complete full sweep did not read is one Shopify no
-- longer has.
where
    sweeps.swept_at is null
    or observations._observed_at >= sweeps.swept_at
