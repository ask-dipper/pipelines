with records as (
    select * from {{ source('shopify_products', 'collections') }}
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
    {{ utc_timestamp('records.created_at') }} as created_at,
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
        and records.collection_id = observations.collection_id
        and records.updated_at = observations.updated_at
left join sweeps
    on records.shop_id = sweeps.shop_id
-- A record the latest complete full sweep did not read is one Shopify no
-- longer has.
where
    sweeps.swept_at is null
    or observations._observed_at >= sweeps.swept_at
